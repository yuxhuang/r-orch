use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use orch_core::RunUsage;
use orch_core::store::attention::{
    Attention, AttentionCursor, AttentionFacts, AttentionFilter, AttentionPage, AttentionWrite,
    DiagnosticClass, ResolutionReason,
};
use orch_core::store::events::{AppendResult, EventWrite, PruneResult, SequencedEvent};
use orch_core::store::expiry::ExpiryWrite;
use orch_core::store::finish::{FinishOutcome, FinishWrite, ProjectTotals, RunFinish, RunResult};
use orch_core::store::intents::{self, Intent, IntentPayload, IntentWrite};
use orch_core::store::leases::{ClaimOutcome, ClaimedRunOutcome, Lease, LeaseWrite, NewLease};
use orch_core::store::request_keys::{KeyCheck, RequestKeyWrite, RequestScope};
use orch_core::store::retries::{Retry, RetryCursor, RetryPage, RetryWrite};
use orch_core::store::{
    self, Caller, ConfigEntry, Entity, EntityKind, Filter, Lane, Page, PageRequest, Principal,
    Record, Revision as StoreRevision, Storage, StorageExt, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::{
    Agent, AgentConfig, AgentStats, AgentStatus, GoalStatus, PartialTeamConfig, Team, TeamMember,
    TeamMemberRole, TeamStatus,
};
use orch_engine::NativeReadError;
use orch_engine::container::OperationBoundary;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, WriteAttempt, open_connection,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::results::Deployment;
use orch_proto::path::WirePath;
use orch_proto::v3::request::{RequestError, RequestFrame3};
use serde_json::{Value, json};

use super::super::tests::{
    Refusing, change_error, decoded, frame, lost_receipt, owner_of, run_frame,
};
use super::super::{
    AdmittedChange, Authenticated, Connection, Observations, Reply, Served, admit_route,
};
use super::{DeployPlan, run_plan};
use crate::hub::Hub;
use crate::ops::authorization::tests::session;

fn write_template(dir: &Path, org_name: &str) {
    std::fs::create_dir_all(dir.join("agents")).expect("create agents directory");
    std::fs::create_dir_all(dir.join("rules")).expect("create rules directory");
    std::fs::write(
        dir.join("org.yml"),
        format!(
            "schema_version: 1\nname: {org_name}\ndescription: Synthetic team for P4 tests\nlead: lead\n"
        ),
    )
    .expect("write org.yml");
    std::fs::write(
        dir.join("agents/lead.yml"),
        "name: lead\nrole: Coordinate synthetic work.\n",
    )
    .expect("write lead.yml");
    std::fs::write(
        dir.join("agents/builder.yml"),
        "name: builder\nrole: Build synthetic components.\n",
    )
    .expect("write builder.yml");
}

fn deploy_args(template_dir: &Path, extra: Value) -> String {
    let wire = WirePath::new(template_dir.to_path_buf()).expect("absolute fixture template_dir");
    let mut map = extra
        .as_object()
        .cloned()
        .expect("extra deploy args must be a JSON object");
    map.insert("selector".into(), json!({ "template_dir": wire }));
    Value::Object(map).to_string()
}

fn lock_storage_dir(root: &Path) -> Arc<DataDir> {
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    Arc::new(DataDir::acquire(&root.join("data"), &holder).expect("acquire invented data dir"))
}

fn open_storage(root: &Path) -> Arc<SqliteStorage> {
    Arc::new(
        SqliteStorage::open(lock_storage_dir(root), StorageOptions::default())
            .expect("open invented SQLite storage"),
    )
}

async fn run_deploy_on_storage(
    project: &str,
    storage: &Arc<SqliteStorage>,
    request: RequestFrame3,
    cancelled: bool,
) -> Result<Reply, ErrorBody> {
    let runtime = StorageRuntime::new(storage);
    run_deploy(project, &runtime, request, cancelled).await
}

async fn run_deploy(
    project: &str,
    runtime: &StorageRuntime,
    request: RequestFrame3,
    cancelled: bool,
) -> Result<Reply, ErrorBody> {
    let mut base = session(CallerKind::Cli, SessionMode::Normal);
    base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
        tokio::sync::Semaphore::new(1),
    )));
    let auth = Authenticated {
        session_id: base.session_id,
        caller: owner_of(project),
        lease: None,
    };
    let hub = Hub::default();
    let observations = std::sync::Mutex::new(Observations::new());
    let next = AtomicU64::new(1);
    let connection = Connection::bind(&base, auth, &hub, &observations, &next, "invented")
        .expect("bind owner connection");
    let boundary = Arc::new(OperationBoundary::new());
    let facts = Served {
        project,
        lease: None,
        now_ms: 1_700_000_000_000,
    };
    let call = connection.call(facts, &boundary, request, None);
    if cancelled {
        call.context().cancelled.store(true, Ordering::SeqCst);
    }
    let host = Refusing::default();
    call.run(runtime, &host).await
}

struct StorageRuntime {
    storage: Arc<SqliteStorage>,
    writes: AtomicUsize,
    rows: Arc<AtomicU64>,
    /// Store a switch to eco inside each write unit, before its work runs.
    eco_in_unit: AtomicBool,
}

impl StorageRuntime {
    fn new(storage: &Arc<SqliteStorage>) -> Self {
        Self {
            storage: Arc::clone(storage),
            writes: AtomicUsize::new(0),
            rows: Arc::new(AtomicU64::new(u64::MAX)),
            eco_in_unit: AtomicBool::new(false),
        }
    }
}

impl super::super::Runtime for StorageRuntime {
    type LogStream = orch_engine::events::EventSubscription;

    fn follow_events(&self, _caller: &Caller) -> Result<Self::LogStream, NativeReadError> {
        panic!("org.deploy must not follow logs");
    }

    fn read<T, W>(
        &self,
        _caller: Caller,
        _work: W,
    ) -> impl std::future::Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(
                &'s dyn orch_core::store::ReadSnapshot,
            ) -> orch_engine::SnapshotWork<'s, T>
            + Send
            + 'static,
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn read_retired<T, W>(
        &self,
        _caller: Caller,
        _work: W,
    ) -> impl std::future::Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(
                &'s dyn orch_core::store::ReadSnapshot,
            ) -> orch_engine::SnapshotWork<'s, T>
            + Send
            + 'static,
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
        W: for<'s> FnOnce(
                &'s dyn orch_core::store::ReadSnapshot,
                Vec<orch_infra::sqlite::ActiveClaim>,
            ) -> orch_engine::SnapshotWork<'s, T>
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
    ) -> impl std::future::Future<
        Output = Result<(T, tokio::sync::OwnedSemaphorePermit), NativeReadError>,
    > + Send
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
        Output = Result<
            (
                orch_infra::sqlite::AttachmentRead,
                Option<tokio::sync::OwnedSemaphorePermit>,
            ),
            NativeReadError,
        >,
    > + Send
    + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn dispatch_sample(&self) -> orch_engine::joined_controls::Sample {
        panic!("org.deploy must not sample dispatch");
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
        caller: Caller,
        work: WriteWork,
    ) -> impl std::future::Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static
    {
        self.writes.fetch_add(1, Ordering::SeqCst);
        let storage = Arc::clone(&self.storage);
        let rows = Arc::clone(&self.rows);
        let work: WriteWork = if self.eco_in_unit.load(Ordering::SeqCst) {
            Box::new(move |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: "defaults.agent.prompt_mode".into(),
                    value: r#""eco""#.into(),
                }))?;
                work(unit)
            })
        } else {
            work
        };
        async move {
            let attempt = storage
                .retained_write(caller, Lane::Entities, None)
                .attempt(work)
                .await
                .map_err(NativeReadError::Store)?;
            rows.store(attempt.accounting.rows, Ordering::SeqCst);
            Ok(attempt)
        }
    }

    fn cancel_task(
        &self,
        _caller: Caller,
        _request: orch_engine::CancelTask,
    ) -> impl std::future::Future<Output = Result<orch_engine::TaskCancelled, NativeReadError>>
    + Send
    + 'static {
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
        _work: orch_infra::sqlite::AttachedWork,
    ) -> impl std::future::Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn publish_attachments(
        &self,
        _caller: Caller,
        _files: Vec<(String, Vec<u8>)>,
    ) -> impl std::future::Future<
        Output = Result<orch_infra::sqlite::PublishedAttachments, NativeReadError>,
    > + Send
    + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn publish_sources<T, P>(
        &self,
        _caller: Caller,
        _publish: P,
    ) -> impl std::future::Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnOnce(&SqliteStorage, Caller, &orch_infra::sqlite::DeletionExclusion) -> T
            + Send
            + 'static,
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn write_attached(
        &self,
        _caller: Caller,
        _files: orch_infra::sqlite::PublishedAttachments,
        _work: orch_infra::sqlite::AttachedWork,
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

fn decode_ok_frame(reply: Reply) -> Value {
    let Reply::Change(line) = reply else {
        panic!("expected a change reply envelope");
    };
    let parsed: Value = serde_json::from_slice(&line).expect("change reply decodes as JSON");
    assert!(parsed.get("ok").is_some(), "expected ok frame: {parsed}");
    parsed
}

async fn count_entities(storage: &SqliteStorage, project: &str, filter: &Filter) -> usize {
    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("open snapshot for entity count");
    let mut page = PageRequest::default();
    let mut count = 0;
    loop {
        let next = snapshot
            .list(filter, &page)
            .await
            .expect("list entities for count");
        count += next.items.len();
        let Some(cursor) = next.next_cursor else {
            return count;
        };
        page.cursor = Some(cursor);
    }
}

/// Wraps a real `UnitOfWork` and fails on the `fail_at`-th mutation (`create` or `update`).
struct FailOnWriteUnit<'a> {
    inner: &'a mut dyn UnitOfWork,
    writes: usize,
    fail_at: usize,
}

impl<'a> FailOnWriteUnit<'a> {
    fn next_write(&mut self) -> store::Result<()> {
        self.writes += 1;
        if self.writes == self.fail_at {
            return Err(StoreError::Backend(orch_core::Error::other(
                "injected synthetic write failure",
            )));
        }
        Ok(())
    }
}

impl UnitOfWork for FailOnWriteUnit<'_> {
    fn caller(&self) -> &Caller {
        self.inner.caller()
    }

    fn get(&self, kind: EntityKind, id: &str) -> store::Result<Option<Record>> {
        self.inner.get(kind, id)
    }

    fn list(&self, filter: &Filter, page: &PageRequest) -> store::Result<Page<Record>> {
        self.inner.list(filter, page)
    }

    fn create(&mut self, entity: Entity) -> store::Result<Record> {
        self.next_write()?;
        self.inner.create(entity)
    }

    fn update(&mut self, entity: Entity, expected: StoreRevision) -> store::Result<Record> {
        self.next_write()?;
        self.inner.update(entity, expected)
    }

    fn delete(&mut self, kind: EntityKind, id: &str, expected: StoreRevision) -> store::Result<()> {
        self.inner.delete(kind, id, expected)
    }

    fn move_to_end(
        &mut self,
        kind: EntityKind,
        id: &str,
        expected: StoreRevision,
    ) -> store::Result<Record> {
        self.inner.move_to_end(kind, id, expected)
    }
}

impl FinishWrite for FailOnWriteUnit<'_> {
    fn finish_run(&mut self, finish: &RunFinish, now_ms: i64) -> store::Result<FinishOutcome> {
        self.inner.finish_run(finish, now_ms)
    }

    fn get_run_usage(&self, run: &str) -> store::Result<Option<RunUsage>> {
        self.inner.get_run_usage(run)
    }

    fn get_run_result(&self, run: &str) -> store::Result<Option<RunResult>> {
        self.inner.get_run_result(run)
    }

    fn get_totals(&self) -> store::Result<ProjectTotals> {
        self.inner.get_totals()
    }
}

impl AttentionWrite for FailOnWriteUnit<'_> {
    fn get_attention(&self, id: u64) -> store::Result<Option<Attention>> {
        self.inner.get_attention(id)
    }

    fn attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> store::Result<AttentionPage> {
        self.inner.attention_page(filter, after, limit)
    }

    fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> store::Result<Attention> {
        self.inner.open_attention(facts, at)
    }

    fn ack_attention(
        &mut self,
        id: u64,
        expected: StoreRevision,
        at: i64,
    ) -> store::Result<Attention> {
        self.inner.ack_attention(id, expected, at)
    }

    fn resolve_attention(
        &mut self,
        id: u64,
        expected: StoreRevision,
        reason: ResolutionReason,
        at: i64,
    ) -> store::Result<Attention> {
        self.inner.resolve_attention(id, expected, reason, at)
    }

    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> store::Result<usize> {
        self.inner.expire_attention(cutoff, limit)
    }
}

impl EventWrite for FailOnWriteUnit<'_> {
    fn append_events(
        &mut self,
        run: &str,
        lineage: &str,
        epoch: u64,
        batch: &[SequencedEvent],
    ) -> store::Result<AppendResult> {
        self.inner.append_events(run, lineage, epoch, batch)
    }

    fn record_event_gap(&mut self, run: &str, after_seq: u64, dropped: u64) -> store::Result<()> {
        self.inner.record_event_gap(run, after_seq, dropped)
    }

    fn prune_events(&mut self, run: &str, max_rows: usize) -> store::Result<PruneResult> {
        self.inner.prune_events(run, max_rows)
    }
}

impl ExpiryWrite for FailOnWriteUnit<'_> {}

impl IntentWrite for FailOnWriteUnit<'_> {
    fn add_intent(&mut self, payload: &IntentPayload, now_ms: i64) -> store::Result<Intent> {
        self.inner.add_intent(payload, now_ms)
    }

    fn finish_intent(&mut self, id: u64, now_ms: i64) -> store::Result<intents::FinishOutcome> {
        self.inner.finish_intent(id, now_ms)
    }

    fn delete_finished_intents(&mut self, now_ms: i64, max_rows: usize) -> store::Result<usize> {
        self.inner.delete_finished_intents(now_ms, max_rows)
    }

    fn get_intent(&self, id: u64) -> store::Result<Option<Intent>> {
        self.inner.get_intent(id)
    }

    fn list_pending_intents(&self, after: u64, limit: usize) -> store::Result<Vec<Intent>> {
        self.inner.list_pending_intents(after, limit)
    }
}

impl LeaseWrite for FailOnWriteUnit<'_> {
    fn allocate_claimed_run(
        &mut self,
        run: orch_domain::Run,
        now_ms: i64,
    ) -> store::Result<ClaimedRunOutcome> {
        self.inner.allocate_claimed_run(run, now_ms)
    }

    fn claim_lease(&mut self, new: &NewLease, now_ms: i64) -> store::Result<ClaimOutcome> {
        self.inner.claim_lease(new, now_ms)
    }

    fn renew_lease(
        &mut self,
        task: &str,
        lineage: &str,
        epoch: u64,
        now_ms: i64,
    ) -> store::Result<Lease> {
        self.inner.renew_lease(task, lineage, epoch, now_ms)
    }

    fn release_lease(&mut self, task: &str, lineage: &str, epoch: u64) -> store::Result<Lease> {
        self.inner.release_lease(task, lineage, epoch)
    }

    fn get_lease(&self, task: &str) -> store::Result<Option<Lease>> {
        self.inner.get_lease(task)
    }

    fn get_agent_lease(&self, agent: &str) -> store::Result<Option<Lease>> {
        self.inner.get_agent_lease(agent)
    }

    fn list_leases(&self) -> store::Result<Vec<Lease>> {
        self.inner.list_leases()
    }
}

impl RequestKeyWrite for FailOnWriteUnit<'_> {
    fn check_request_key(
        &self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        now_ms: i64,
    ) -> store::Result<KeyCheck> {
        self.inner.check_request_key(scope, op, req_sha256, now_ms)
    }

    fn store_request_key(
        &mut self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        result: &str,
        now_ms: i64,
    ) -> store::Result<()> {
        self.inner
            .store_request_key(scope, op, req_sha256, result, now_ms)
    }

    fn delete_expired_request_keys(
        &mut self,
        now_ms: i64,
        max_rows: usize,
    ) -> store::Result<usize> {
        self.inner.delete_expired_request_keys(now_ms, max_rows)
    }
}

impl RetryWrite for FailOnWriteUnit<'_> {
    fn put_retry(&mut self, retry: &Retry) -> store::Result<()> {
        self.inner.put_retry(retry)
    }

    fn delete_retry(&mut self, task: &str) -> store::Result<bool> {
        self.inner.delete_retry(task)
    }

    fn get_retry(&self, task: &str) -> store::Result<Option<Retry>> {
        self.inner.get_retry(task)
    }

    fn retry_point(&self, task: &str) -> store::Result<Option<(i64, Option<DiagnosticClass>)>> {
        self.inner.retry_point(task)
    }

    fn due_retries(&self, now_ms: i64, limit: usize) -> store::Result<Vec<Retry>> {
        self.inner.due_retries(now_ms, limit)
    }

    fn list_retries(&self, after: Option<&RetryCursor>, limit: usize) -> store::Result<RetryPage> {
        self.inner.list_retries(after, limit)
    }
}

#[tokio::test]
async fn org_deploy_creates_agents_team_and_optional_goal_in_one_unit() {
    let root = tempfile::tempdir().expect("create invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template_dir = root.path().join("tpl-alpha");
    write_template(&template_dir, "alpha");
    let storage = open_storage(root.path());

    // Seed stored project defaults (and verify a 1.0 decoy config.yml is ignored).
    std::fs::create_dir_all(root.path().join(".orchestry")).expect("create decoy .orchestry");
    std::fs::write(
        root.path().join(".orchestry/config.yml"),
        "defaults:\n  agent:\n    adapter: codex\n    max_turns: 99\n",
    )
    .expect("write decoy config.yml");
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "defaults.agent.adapter".into(),
                value: r#""claude""#.into(),
            }))?;
            unit.create(Entity::Config(ConfigEntry {
                key: "defaults.agent.max_turns".into(),
                value: "17".into(),
            }))?;
            Ok(())
        })
        .await
        .expect("seed stored settings");

    let mut base = session(CallerKind::Cli, SessionMode::Normal);
    base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
        tokio::sync::Semaphore::new(1),
    )));
    let auth = Authenticated {
        session_id: base.session_id,
        caller: owner_of(project),
        lease: None,
    };
    let hub = Hub::default();
    let observations = std::sync::Mutex::new(Observations::new());
    let next = AtomicU64::new(1);
    let connection = Connection::bind(&base, auth, &hub, &observations, &next, "invented")
        .expect("bind owner connection");
    let boundary = Arc::new(OperationBoundary::new());
    let facts = Served {
        project,
        lease: None,
        now_ms: 1_700_000_000_000,
    };
    let args = deploy_args(&template_dir, json!({ "goal_id": "Ship 1.1" }));
    let call = connection.call(facts, &boundary, frame("org.deploy", &args), None);
    let runtime = StorageRuntime::new(&storage);
    let host = Refusing::default();

    let reply = call
        .run(&runtime, &host)
        .await
        .expect("org.deploy succeeds in one unit");
    assert_eq!(runtime.writes.load(Ordering::SeqCst), 1);

    let ok_frame = decode_ok_frame(reply);
    assert!(
        ok_frame["commit_seq"].as_u64().expect("commit_seq u64") >= 1,
        "commit_seq must advance: {ok_frame}"
    );
    let deployed: Deployment =
        serde_json::from_value(ok_frame["ok"].clone()).expect("decode Deployment result");
    assert_eq!(deployed.agent_ids.len(), 2);
    assert_eq!(deployed.team.name, "alpha");
    assert_eq!(
        deployed.team.description.as_deref(),
        Some("Synthetic team for P4 tests")
    );
    let lead_id = deployed.team.lead_agent_id.clone();
    assert!(deployed.agent_ids.contains(&lead_id));
    let builder_id = deployed
        .agent_ids
        .iter()
        .find(|id| **id != lead_id)
        .expect("non-lead builder id")
        .clone();
    assert_eq!(deployed.team.members.len(), 2);
    assert_eq!(deployed.team.members[0].role, TeamMemberRole::Lead);
    assert_eq!(deployed.team.members[0].agent_id, lead_id);
    assert_eq!(deployed.team.members[1].role, TeamMemberRole::Member);
    assert_eq!(deployed.team.members[1].agent_id, builder_id);
    assert_eq!(deployed.agent_ids, [builder_id.clone(), lead_id.clone()]);
    let goal_id = deployed
        .goal_id
        .as_deref()
        .expect("goal_id returned when goal title given");

    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("open snapshot after deploy");
    let lead_row = snapshot
        .get(EntityKind::Agent, &lead_id)
        .await
        .expect("read lead agent")
        .expect("lead agent persisted");
    let Entity::Agent(lead_agent) = lead_row.entity else {
        panic!("expected Agent entity");
    };
    assert_eq!(lead_agent.name, "lead");
    assert_eq!(lead_agent.adapter, "claude");
    assert_eq!(lead_agent.config.max_turns, Some(17));
    assert_eq!(lead_agent.autonomous, Some(true));

    let builder_row = snapshot
        .get(EntityKind::Agent, &builder_id)
        .await
        .expect("read builder agent")
        .expect("builder agent persisted");
    let Entity::Agent(builder_agent) = builder_row.entity else {
        panic!("expected Agent entity");
    };
    assert_eq!(builder_agent.name, "builder");
    assert_eq!(builder_agent.adapter, "claude");
    assert_eq!(builder_agent.config.max_turns, Some(17));
    assert_eq!(builder_agent.autonomous, None);

    let team_row = snapshot
        .get(EntityKind::Team, &deployed.team.id)
        .await
        .expect("read team")
        .expect("team persisted");
    assert!(matches!(team_row.entity, Entity::Team(_)));

    let goal_row = snapshot
        .get(EntityKind::Goal, goal_id)
        .await
        .expect("read goal")
        .expect("goal persisted");
    let Entity::Goal(goal) = goal_row.entity else {
        panic!("expected Goal entity");
    };
    assert_eq!(goal.title, "Ship 1.1");
    assert_eq!(goal.status, GoalStatus::Active);
    assert_eq!(goal.assignee.as_deref(), Some(lead_id.as_str()));

    // Not work-giving: zero tasks, runs, leases, or intents created.
    assert!(
        snapshot
            .read_leases()
            .await
            .expect("list leases")
            .is_empty()
    );
    assert!(
        snapshot
            .read_pending_intents(0, 100)
            .await
            .expect("list intents")
            .is_empty()
    );
    drop(snapshot);
    assert_eq!(
        count_entities(
            &storage,
            project,
            &Filter::Tasks {
                status: None,
                goal: None,
            }
        )
        .await,
        0
    );
    assert_eq!(
        count_entities(
            &storage,
            project,
            &Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            }
        )
        .await,
        0
    );

    // Deploy a second template without a goal: goalId omitted, lead not autonomous.
    let template_b = root.path().join("tpl-beta");
    std::fs::create_dir_all(template_b.join("agents")).expect("create beta agents");
    std::fs::create_dir_all(template_b.join("rules")).expect("create beta rules");
    std::fs::write(
        template_b.join("org.yml"),
        "schema_version: 1\nname: beta\ndescription: Second team\nlead: solo\n",
    )
    .expect("write beta org.yml");
    std::fs::write(
        template_b.join("agents/solo.yml"),
        "name: solo\nrole: Solo synthetic engineer.\n",
    )
    .expect("write solo.yml");

    let args_b = deploy_args(&template_b, json!({ "adapter": "codex", "model": "o3" }));
    let reply_b = run_deploy_on_storage(project, &storage, frame("org.deploy", &args_b), false)
        .await
        .expect("second deploy without goal succeeds");
    let ok_b = decode_ok_frame(reply_b);
    assert!(ok_b["ok"].get("goalId").is_none(), "goalId absent: {ok_b}");
    let deployed_b: Deployment =
        serde_json::from_value(ok_b["ok"].clone()).expect("decode beta Deployment");
    assert_eq!(deployed_b.goal_id, None);
    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("read solo agent");
    let solo_row = snapshot
        .get(EntityKind::Agent, &deployed_b.agent_ids[0])
        .await
        .expect("get solo agent")
        .expect("solo agent exists");
    let Entity::Agent(solo) = solo_row.entity else {
        panic!("expected Agent entity");
    };
    assert_eq!(solo.adapter, "codex");
    assert_eq!(solo.config.model.as_deref(), Some("o3"));
    assert_eq!(solo.autonomous, None);
    drop(snapshot);

    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_refuses_unauthorized_and_cancelled_callers_without_side_effects() {
    let root = tempfile::tempdir().expect("create invented root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template_dir = root.path().join("tpl");
    write_template(&template_dir, "alpha");
    let args = deploy_args(&template_dir, json!({}));
    let request = frame("org.deploy", &args);

    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "invented".into(),
        epoch: 1,
        expires_at: 100,
    };
    let facts_no_lease = Served {
        project,
        lease: None,
        now_ms: 50,
    };
    let facts_with_lease = Served {
        project,
        lease: Some(&lease),
        now_ms: 50,
    };

    // Unauthenticated, ReadOnly owner, MCP owner, wrong project, Task, and Worker are all refused.
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let readonly = session(CallerKind::Cli, SessionMode::ReadOnly);
    let mcp = session(CallerKind::Mcp, SessionMode::Normal);

    let cases: Vec<(Served<'_>, _, Option<Authenticated>, &str)> = vec![
        (facts_no_lease, cli.clone(), None, "unauthenticated"),
        (
            facts_no_lease,
            readonly.clone(),
            Some(Authenticated {
                session_id: readonly.session_id,
                caller: owner_of(project),
                lease: None,
            }),
            "readonly owner",
        ),
        (
            facts_no_lease,
            mcp.clone(),
            Some(Authenticated {
                session_id: mcp.session_id,
                caller: owner_of(project),
                lease: None,
            }),
            "mcp caller",
        ),
        (
            facts_no_lease,
            cli.clone(),
            Some(Authenticated {
                session_id: cli.session_id,
                caller: owner_of("other-project"),
                lease: None,
            }),
            "wrong project",
        ),
        (
            facts_with_lease,
            cli.clone(),
            Some(Authenticated {
                session_id: cli.session_id,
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
                lease: Some(lease.clone()),
            }),
            "task principal",
        ),
        (
            facts_with_lease,
            cli.clone(),
            Some(Authenticated {
                session_id: cli.session_id,
                caller: Caller {
                    project: project.into(),
                    principal: Principal::Worker {
                        identity: "worker".into(),
                    },
                },
                lease: Some(lease.clone()),
            }),
            "worker principal",
        ),
    ];

    for (facts, conn, auth, label) in cases {
        let error = admit_route(&facts, &conn, auth.as_ref(), &request)
            .expect_err("non-owner or disallowed session must be refused");
        assert_eq!(error.code, ErrorCode::NotPermitted, "{label}");
        assert_eq!(error.execution, Execution::NotExecuted, "{label}");
    }

    // Cancelled request before execution opens no writer and writes nothing.
    let storage = open_storage(root.path());
    let runtime = StorageRuntime::new(&storage);
    let invalid_selector = frame("org.deploy", r#"{"selector":{}}"#);
    let reply = run_deploy(project, &runtime, invalid_selector, true)
        .await
        .expect("cancelled org.deploy returns change error frame");
    let err = change_error(reply);
    assert_eq!(err.code, ErrorCode::Conflict);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert_eq!(err.message.as_str(), "request cancelled before execution");
    assert_eq!(runtime.writes.load(Ordering::SeqCst), 0);
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 0);
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 0);
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_validates_selector_and_inputs_before_and_inside_unit() {
    let root = tempfile::tempdir().expect("create invented root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template_dir = root.path().join("tpl");
    write_template(&template_dir, "alpha");

    // 1. Pre-unit selector refusals never touch the writer.
    for (args, label) in [
        (r#"{"selector":{}}"#.to_owned(), "empty selector"),
        (
            r#"{"selector":{"template_dir":{"utf8":"relative/template"}}}"#.to_owned(),
            "relative template_dir",
        ),
    ] {
        let refusing = Refusing::default();
        let reply = run_frame(project, &refusing, frame("org.deploy", &args))
            .await
            .expect("selector refusal encoded as change reply");
        let err = change_error(reply);
        assert_eq!(err.code, ErrorCode::InvalidArguments, "{label}");
        assert_eq!(err.execution, Execution::NotExecuted, "{label}");
        assert!(refusing.calls().is_empty(), "{label} touched runtime");
    }

    // 2. In-unit validations against real SQLite storage leave zero partial rows.
    let storage = open_storage(root.path());

    // Unsupported adapter override.
    let bad_adapter = deploy_args(&template_dir, json!({ "adapter": "bogus" }));
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &bad_adapter), false)
            .await
            .expect("bad adapter returns change error"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(err.message.as_str().contains("unsupported adapter"));
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 0);

    // Shell adapter override without a command is refused before creating anything.
    let shell_no_cmd = deploy_args(&template_dir, json!({ "adapter": "shell" }));
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &shell_no_cmd), false)
            .await
            .expect("shell without command returns change error"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(err.message.as_str().contains("shell requires command"));
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 0);

    // Blank goal title.
    let blank_goal = deploy_args(&template_dir, json!({ "goal_id": "   " }));
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &blank_goal), false)
            .await
            .expect("blank goal returns change error"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert_eq!(
        err.message.as_str(),
        "Goal title must not be blank; no agents created"
    );
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 0);
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 0);

    // Eco mode with custom prompt template.
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "defaults.agent.prompt_mode".into(),
                value: r#""eco""#.into(),
            }))?;
            unit.create(Entity::Config(ConfigEntry {
                key: "prompt.template".into(),
                value: r#""custom {{title}}""#.into(),
            }))?;
            Ok(())
        })
        .await
        .expect("seed eco + custom prompt template");
    let normal_args = deploy_args(&template_dir, json!({}));
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &normal_args), false)
            .await
            .expect("eco conflict returns change error"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(
        err.message.as_str().contains("inherits project eco"),
        "unexpected eco refusal: {}",
        err.message.as_str()
    );
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 0);
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 0);

    // Clear eco mode to test duplicate agent name, duplicate team name, and damaged config.
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Config, "defaults.agent.prompt_mode")?
                .expect("prompt_mode row");
            unit.delete(
                EntityKind::Config,
                "defaults.agent.prompt_mode",
                row.revision,
            )?;
            Ok(())
        })
        .await
        .expect("clear eco mode");

    // Pre-seed an existing agent with name "builder" -> refused before any creation.
    let seeded_agent = Agent {
        id: "agt_seeded".into(),
        name: "builder".into(),
        adapter: "claude".into(),
        role: Some("Existing".into()),
        config: AgentConfig::default(),
        status: AgentStatus::Idle,
        current_task: None,
        autonomous: None,
        stats: AgentStats::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    };
    storage
        .transaction(owner_of(project), Lane::Entities, move |unit| {
            unit.create(Entity::Agent(Box::new(seeded_agent)))?;
            Ok(())
        })
        .await
        .expect("seed duplicate agent");
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &normal_args), false)
            .await
            .expect("duplicate agent returns change error"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert_eq!(
        err.message.as_str(),
        r#"Agent "builder" already exists; no agents created"#
    );
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 1);
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 0);

    // Rename seeded agent out of the way and pre-seed a duplicate team "alpha".
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Agent, "agt_seeded")?
                .expect("seeded agent");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("expected agent");
            };
            agent.name = "other".into();
            unit.update(Entity::Agent(agent), row.revision)?;
            unit.create(Entity::Team(Box::new(Team {
                id: "team_seeded".into(),
                name: "alpha".into(),
                description: None,
                status: TeamStatus::Active,
                members: vec![TeamMember {
                    agent_id: "agt_seeded".into(),
                    role: TeamMemberRole::Lead,
                    joined_at: "2026-01-01T00:00:00.000Z".into(),
                }],
                task_pool: Vec::new(),
                lead_agent_id: "agt_seeded".into(),
                created_at: "2026-01-01T00:00:00.000Z".into(),
                updated_at: "2026-01-01T00:00:00.000Z".into(),
                config: PartialTeamConfig::default().resolve(),
            })))?;
            Ok(())
        })
        .await
        .expect("seed duplicate team");
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &normal_args), false)
            .await
            .expect("duplicate team returns change error"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(
        err.message
            .as_str()
            .contains(r#"Team "alpha" already exists"#)
            && err.message.as_str().contains("no organization created"),
        "{err:?}"
    );
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 1);
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 1);

    // Once agent authoring is invalid again, it takes precedence over the team conflict.
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "defaults.agent.prompt_mode".into(),
                value: r#""eco""#.into(),
            }))?;
            Ok(())
        })
        .await
        .expect("restore eco mode alongside duplicate team");
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &normal_args), false)
            .await
            .expect("mixed failure returns change error"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(
        err.message.as_str().contains("inherits project eco"),
        "{err:?}"
    );
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 1);
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 1);

    // Damaged stored setting fails closed.
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "defaults.agent.max_turns".into(),
                value: r#""not-a-number""#.into(),
            }))?;
            Ok(())
        })
        .await
        .expect("seed damaged config");
    let err = change_error(
        run_deploy_on_storage(project, &storage, frame("org.deploy", &normal_args), false)
            .await
            .expect("damaged config returns change error"),
    );
    assert_eq!(err.code, ErrorCode::General);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert_eq!(count_entities(&storage, project, &Filter::Agents).await, 1);
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 1);

    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_rolls_back_completely_on_failure_at_each_written_row() {
    let root = tempfile::tempdir().expect("create invented root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template_dir = root.path().join("tpl");
    write_template(&template_dir, "alpha");
    let storage = open_storage(root.path());

    let args_json = deploy_args(&template_dir, json!({ "goal_id": "Atomic Goal" }));
    let request = frame("org.deploy", &args_json);
    let orch_proto::ops::Request::OrgDeploy(ref args) = request.req else {
        panic!("expected OrgDeploy");
    };
    let loaded = crate::ops::peripheral::load_template(&args.selector)
        .await
        .expect("load synthetic template");

    // 5 write operations in this deploy:
    // 1: create builder agent (directory loader order)
    // 2: create lead agent
    // 3: create team
    // 4: create goal
    // 5: update lead agent autonomy
    for fail_at in 1..=5 {
        let conn = session(CallerKind::Cli, SessionMode::Normal);
        let auth = Authenticated {
            session_id: conn.session_id,
            caller: owner_of(project),
            lease: None,
        };
        let facts = Served {
            project,
            lease: None,
            now_ms: 1_700_000_000_000,
        };
        let admitted = AdmittedChange::admit(&facts, &conn, Some(&auth), &request)
            .expect("admit owner org.deploy");
        let plan = DeployPlan::from_args(loaded.bundle.clone(), args, facts.now_ms);
        let storage_for_write = Arc::clone(&storage);
        let error = run_plan(admitted, plan, move |caller, work| async move {
            storage_for_write
                .retained_write(caller, Lane::Entities, None)
                .attempt(Box::new(move |unit| {
                    let mut failing = FailOnWriteUnit {
                        inner: unit,
                        writes: 0,
                        fail_at,
                    };
                    work(&mut failing)
                }))
                .await
                .map_err(NativeReadError::Store)
        })
        .await
        .expect_err("injected write failure must abort deployment");

        assert_eq!(error.code, ErrorCode::General, "fail_at={fail_at}");
        assert_eq!(error.execution, Execution::NotExecuted, "fail_at={fail_at}");
        assert!(
            error
                .message
                .as_str()
                .contains("deployment rolled back; no organization created"),
            "fail_at={fail_at} missing rollback note: {}",
            error.message.as_str()
        );
        assert!(
            !error.message.as_str().contains("injected synthetic"),
            "fail_at={fail_at} leaked raw backend detail: {}",
            error.message.as_str()
        );

        assert_eq!(
            count_entities(&storage, project, &Filter::Agents).await,
            0,
            "fail_at={fail_at} left agents"
        );
        assert_eq!(
            count_entities(&storage, project, &Filter::Teams).await,
            0,
            "fail_at={fail_at} left teams"
        );
        assert_eq!(
            count_entities(&storage, project, &Filter::Goals { status: None }).await,
            0,
            "fail_at={fail_at} left goals"
        );
    }

    // A stopping runtime also returns ShuttingDown / NotExecuted with zero rows.
    let stopping = Refusing::default();
    let err = change_error(
        run_frame(project, &stopping, request)
            .await
            .expect("stopping runtime returns change error frame"),
    );
    assert_eq!(err.code, ErrorCode::ShuttingDown);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert_eq!(stopping.calls(), ["write"]);

    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_preserves_key_replay_parity_and_unknown_receipt_certainty() {
    let root = tempfile::tempdir().expect("create invented root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template_dir = root.path().join("tpl");
    write_template(&template_dir, "alpha");
    let storage = open_storage(root.path());

    // expected_revision is refused by the protocol-3 frame decoder for org.deploy.
    let args_val: Value =
        serde_json::from_str(&deploy_args(&template_dir, json!({}))).expect("valid args JSON");
    let mut with_rev = args_val.clone();
    with_rev["expected_revision"] = json!(1);
    let rev_line = json!({
        "id": 1,
        "req": { "op": "org.deploy", "args": with_rev }
    })
    .to_string();
    assert_eq!(
        RequestFrame3::decode(rev_line.as_bytes()),
        Err(RequestError::ExpectedRevisionNotAccepted)
    );

    // Contract 5D: org.deploy stays NoKey(Series). A wire-valid 16..=128 char key is ignored.
    let keyed_line = json!({
        "id": 1,
        "key": "org-deploy-invented-key-01",
        "req": { "op": "org.deploy", "args": args_val }
    })
    .to_string();
    let keyed_request = decoded(&keyed_line);
    assert!(
        keyed_request.effective_key().is_none(),
        "org.deploy must remain unkeyed (NoKey(Series))"
    );

    let first = decode_ok_frame(
        run_deploy_on_storage(project, &storage, keyed_request.clone(), false)
            .await
            .expect("first keyed org.deploy succeeds"),
    );
    assert_ne!(first["replayed"], true, "{first}");

    // Repeating the exact same key does NOT replay: it runs fresh and hits duplicate agent refusal.
    let repeat_err = change_error(
        run_deploy_on_storage(project, &storage, keyed_request, false)
            .await
            .expect("repeat org.deploy returns change error"),
    );
    assert_eq!(repeat_err.code, ErrorCode::InvalidArguments);
    assert_eq!(repeat_err.execution, Execution::NotExecuted);
    assert!(
        repeat_err.message.as_str().contains("already exists"),
        "{repeat_err:?}"
    );
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 1);

    // Lost receipt after a real commit reports Execution::Unknown (never lies about rollback).
    let template_b = root.path().join("tpl-lost");
    std::fs::create_dir_all(template_b.join("agents")).expect("create lost agents dir");
    std::fs::create_dir_all(template_b.join("rules")).expect("create lost rules dir");
    std::fs::write(
        template_b.join("org.yml"),
        "schema_version: 1\nname: gamma\ndescription: Lost receipt team\nlead: gamma-lead\n",
    )
    .expect("write gamma org.yml");
    std::fs::write(
        template_b.join("agents/gamma-lead.yml"),
        "name: gamma-lead\nrole: Lead gamma.\n",
    )
    .expect("write gamma-lead.yml");
    let lost_args_str = deploy_args(&template_b, json!({}));
    let lost_req = frame("org.deploy", &lost_args_str);
    let orch_proto::ops::Request::OrgDeploy(ref lost_args) = lost_req.req else {
        panic!("expected OrgDeploy");
    };
    let loaded_b = crate::ops::peripheral::load_template(&lost_args.selector)
        .await
        .expect("load gamma template");

    let conn = session(CallerKind::Cli, SessionMode::Normal);
    let auth = Authenticated {
        session_id: conn.session_id,
        caller: owner_of(project),
        lease: None,
    };
    let facts = Served {
        project,
        lease: None,
        now_ms: 1_700_000_000_000,
    };
    let admitted =
        AdmittedChange::admit(&facts, &conn, Some(&auth), &lost_req).expect("admit gamma deploy");
    let plan = DeployPlan::from_args(loaded_b.bundle, lost_args, facts.now_ms);
    let storage_for_lost = Arc::clone(&storage);
    let lost_err = run_plan(admitted, plan, move |caller, work| async move {
        storage_for_lost
            .retained_write(caller, Lane::Entities, None)
            .attempt(work)
            .await
            .expect("commit gamma write")
            .result
            .expect("gamma write succeeded before receipt loss");
        Err(lost_receipt())
    })
    .await
    .expect_err("lost receipt must return error");
    assert_eq!(lost_err.execution, Execution::Unknown);
    assert!(
        !lost_err
            .message
            .as_str()
            .contains("no organization created"),
        "unknown receipt must not claim rollback: {}",
        lost_err.message.as_str()
    );
    // Client lists teams and sees gamma committed.
    assert_eq!(count_entities(&storage, project, &Filter::Teams).await, 2);

    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_isolates_two_projects_with_same_names() {
    let root = tempfile::tempdir().expect("create invented root");
    let template_dir = root.path().join("tpl");
    write_template(&template_dir, "alpha");
    let storage = open_storage(root.path());

    let args = deploy_args(&template_dir, json!({ "goal_id": "Shared Goal Title" }));

    // Deploy into project A.
    let ok_a = decode_ok_frame(
        run_deploy_on_storage("proj_a", &storage, frame("org.deploy", &args), false)
            .await
            .expect("deploy into proj_a succeeds"),
    );
    let dep_a: Deployment =
        serde_json::from_value(ok_a["ok"].clone()).expect("decode proj_a Deployment");

    // Deploy the exact same template (same agent & team names) into project B.
    let ok_b = decode_ok_frame(
        run_deploy_on_storage("proj_b", &storage, frame("org.deploy", &args), false)
            .await
            .expect("deploy into proj_b succeeds independently"),
    );
    let dep_b: Deployment =
        serde_json::from_value(ok_b["ok"].clone()).expect("decode proj_b Deployment");

    assert_ne!(dep_a.team.id, dep_b.team.id);
    assert_ne!(dep_a.agent_ids, dep_b.agent_ids);
    assert_ne!(dep_a.goal_id, dep_b.goal_id);
    assert_eq!(count_entities(&storage, "proj_a", &Filter::Agents).await, 2);
    assert_eq!(count_entities(&storage, "proj_b", &Filter::Agents).await, 2);
    assert_eq!(count_entities(&storage, "proj_a", &Filter::Teams).await, 1);
    assert_eq!(count_entities(&storage, "proj_b", &Filter::Teams).await, 1);
    assert_eq!(
        count_entities(&storage, "proj_a", &Filter::Goals { status: None }).await,
        1
    );
    assert_eq!(
        count_entities(&storage, "proj_b", &Filter::Goals { status: None }).await,
        1
    );

    // Repeating in proj_a fails without touching proj_b.
    let dup_a = change_error(
        run_deploy_on_storage("proj_a", &storage, frame("org.deploy", &args), false)
            .await
            .expect("duplicate in proj_a returns change error"),
    );
    assert_eq!(dup_a.code, ErrorCode::InvalidArguments);
    assert_eq!(dup_a.execution, Execution::NotExecuted);
    assert_eq!(count_entities(&storage, "proj_a", &Filter::Agents).await, 2);
    assert_eq!(count_entities(&storage, "proj_b", &Filter::Agents).await, 2);

    storage.close().await.expect("close invented storage");
}

fn write_blob_heavy_template(dir: &Path, lead_has_root_blob: bool, other_chunks: usize) {
    use orch_infra::blob::INLINE_TEXT_MAX_BYTES;

    std::fs::create_dir_all(dir.join("agents")).expect("create agents directory");
    std::fs::create_dir_all(dir.join("rules")).expect("create rules directory");
    let long = "b".repeat(INLINE_TEXT_MAX_BYTES + 1);
    // Inheriting these identical bytes exercises an upsert even after the
    // first occurrence of a hash. JSON is also valid YAML for these fixtures.
    let definition = json!({
        "schema_version": 1, "name": "blob-heavy", "lead": "lead",
        "defaults": { "command": long, "system_prompt": long, "env": { "SYNTHETIC": long } }
    });
    std::fs::write(dir.join("org.yml"), definition.to_string()).expect("write org.yml");

    // Each slot is inline; their combined rendered JSON is not.
    let lead_text = if lead_has_root_blob {
        "a".repeat(INLINE_TEXT_MAX_BYTES / 2)
    } else {
        "short".into()
    };
    let lead = json!({
        "name": "lead", "role": "Synthetic lead", "command": lead_text,
        "system_prompt": lead_text, "env": {}
    });
    std::fs::write(dir.join("agents/lead.yml"), lead.to_string()).expect("write lead");
    for index in 0..99 {
        let name = format!("member-{index:02}");
        let mut agent = json!({"name": name, "role": "Synthetic member"});
        let inherited = other_chunks.saturating_sub(index * 3);
        if inherited < 3 {
            agent["env"] = json!({});
        }
        if inherited < 2 {
            agent["system_prompt"] = json!("short");
        }
        if inherited < 1 {
            agent["command"] = json!("short");
        }
        std::fs::write(dir.join(format!("agents/{name}.yml")), agent.to_string())
            .expect("write member");
    }
}

#[tokio::test]
async fn org_deploy_physical_row_boundary_and_one_over() {
    let root = tempfile::tempdir().expect("create invented root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let storage = open_storage(root.path());
    let template = root.path().join("tpl");
    let runtime = StorageRuntime::new(&storage);
    let goal = json!({"goal_id": "Synthetic goal"});
    let with_goal = deploy_args(&template, goal.clone());

    // 409 fixed changes + 294 * 2 registrations/references +
    // 3 more reference changes for the lead's indirect detail on update.
    write_blob_heavy_template(&template, true, 293);
    let reply = run_deploy(project, &runtime, frame("org.deploy", &with_goal), false)
        .await
        .expect("boundary reply");
    assert_eq!(
        decode_ok_frame(reply)["ok"]["agentIds"]
            .as_array()
            .expect("agent IDs")
            .len(),
        100
    );
    let at_limit = runtime.rows.load(Ordering::SeqCst);
    assert_eq!(at_limit, 1_000);

    let excess_project = format!("{project}/excess");
    // One more row overall: the lead stays inline, and the other agents
    // inherit 296 chunks. Test against a fresh project with no name conflicts.
    write_blob_heavy_template(&template, false, 296);
    let err = change_error(
        run_deploy(
            &excess_project,
            &runtime,
            frame("org.deploy", &with_goal),
            false,
        )
        .await
        .expect("one-over reply"),
    );
    assert_eq!(err.code, ErrorCode::InvalidArguments);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert_eq!(
        err.message.as_str(),
        "Organization deployment requires 1001 rows, exceeding the single-unit budget of 1000; no organization created"
    );
    let rejected_rows = runtime.rows.load(Ordering::SeqCst);
    assert_eq!(rejected_rows, 0);
    for filter in [
        Filter::Agents,
        Filter::Teams,
        Filter::Goals { status: None },
    ] {
        assert_eq!(count_entities(&storage, &excess_project, &filter).await, 0);
    }

    // Derive the above-cap footprint from two native measurements without
    // admitting an above-cap transaction. The exact same large template
    // without a goal supplies the base. An inline lead and the same goal
    // supply the goal/autonomy delta, independent of other agents.
    let without_goal = deploy_args(&template, json!({}));
    decode_ok_frame(
        run_deploy(
            &excess_project,
            &runtime,
            frame("org.deploy", &without_goal),
            false,
        )
        .await
        .expect("same template without goal fits"),
    );
    let base_rows = runtime.rows.load(Ordering::SeqCst);
    assert_eq!(base_rows, 995);
    let small = root.path().join("inline");
    write_template(&small, "inline");
    let mut measured = Vec::new();
    for (suffix, args) in [("without", json!({})), ("with", goal)] {
        decode_ok_frame(
            run_deploy(
                &format!("{project}/{suffix}"),
                &runtime,
                frame("org.deploy", &deploy_args(&small, args)),
                false,
            )
            .await
            .expect("inline calibration reply"),
        );
        measured.push(runtime.rows.load(Ordering::SeqCst));
    }
    assert_eq!(measured, [11, 17]);
    assert_eq!(base_rows + measured[1] - measured[0], 1_001);
    eprintln!(
        "native rows: boundary {at_limit}; above-cap footprint {base_rows} + ({} - {}); refused {rejected_rows}",
        measured[1], measured[0]
    );
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_builtin_catalogue_fits_physical_row_budget() {
    let root = tempfile::tempdir().expect("create invented root");
    let storage = open_storage(root.path());
    let runtime = StorageRuntime::new(&storage);
    let mut largest = ("", 0);
    for name in std::iter::once("a-team").chain(orch_domain::ORG_TEMPLATES.iter().map(|t| t.key)) {
        let args = json!({
            "selector": {"name": format!("builtin:{name}")},
            "goal_id": "Synthetic goal"
        });
        let reply = run_deploy(
            &format!("{}/{name}", root.path().display()),
            &runtime,
            frame("org.deploy", &args.to_string()),
            false,
        )
        .await
        .expect("built-in deployment reply");
        let ok = decode_ok_frame(reply);
        let rows = runtime.rows.load(Ordering::SeqCst);
        assert!(rows <= 1_000, "{name} changed {rows} rows");
        if rows > largest.1 {
            largest = (name, rows);
        }
        eprintln!(
            "builtin:{name}: {} agents, {rows} native rows",
            ok["ok"]["agentIds"].as_array().expect("agent IDs").len()
        );
    }
    assert_eq!(largest.0, "a-team");
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_confirmed_rollback_after_callback_success() {
    let root = tempfile::tempdir().expect("create invented root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let data = lock_storage_dir(root.path());
    let storage = Arc::new(
        SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("open invented SQLite storage"),
    );
    // Arm a deferred constraint in this fixture so the callback can finish
    // every write, and the real SQLite COMMIT then refuses and rolls back.
    {
        let fixture = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open fixture setup connection");
        fixture
            .execute_batch(
                "CREATE TABLE fixture_parent (id INTEGER PRIMARY KEY) STRICT;
                 CREATE TABLE fixture_child (
                     parent INTEGER REFERENCES fixture_parent(id) DEFERRABLE INITIALLY DEFERRED
                 ) STRICT;
                 CREATE TRIGGER fixture_reject_goal_commit AFTER INSERT ON goals BEGIN
                     INSERT INTO fixture_child (parent) VALUES (1);
                 END;",
            )
            .expect("arm deferred fixture constraint");
    }
    let template = root.path().join("tpl");
    write_template(&template, "alpha");
    let runtime = StorageRuntime::new(&storage);
    let args = deploy_args(&template, json!({"goal_id": "Synthetic goal"}));
    let err = change_error(
        run_deploy(project, &runtime, frame("org.deploy", &args), false)
            .await
            .expect("proven rollback reply"),
    );
    assert_eq!(runtime.rows.load(Ordering::SeqCst), 18);
    assert_eq!(err.code, ErrorCode::General);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(
        err.message
            .as_str()
            .ends_with("deployment rolled back; no organization created")
    );
    assert!(!err.message.as_str().contains("FOREIGN KEY"));
    assert!(!err.message.as_str().contains("fixture_child"));
    for filter in [
        Filter::Agents,
        Filter::Teams,
        Filter::Goals { status: None },
    ] {
        assert_eq!(count_entities(&storage, project, &filter).await, 0);
    }
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn org_deploy_detects_conflict_on_later_pages() {
    let root = tempfile::tempdir().expect("create invented root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let storage = open_storage(root.path());
    let template = root.path().join("tpl");
    write_template(&template, "alpha");
    let runtime = StorageRuntime::new(&storage);
    let limit = PageRequest::default().limit;
    storage
        .transaction(owner_of(project), Lane::Entities, move |unit| {
            for index in 0..=limit {
                let (agent_name, team_name) = if index == limit {
                    ("builder".into(), "alpha".into())
                } else {
                    (
                        format!("existing-agent-{index}"),
                        format!("existing-team-{index}"),
                    )
                };
                let agent_id = format!("agt_existing{index}");
                unit.create(Entity::Agent(Box::new(Agent {
                    id: agent_id.clone(),
                    name: agent_name,
                    adapter: "claude".into(),
                    role: None,
                    config: AgentConfig::default(),
                    status: AgentStatus::Idle,
                    current_task: None,
                    autonomous: None,
                    stats: AgentStats::default(),
                    last_error: None,
                    capabilities: Vec::new(),
                    remote: None,
                })))?;
                unit.create(Entity::Team(Box::new(Team {
                    id: format!("team_existing{index}"),
                    name: team_name,
                    description: None,
                    status: TeamStatus::Active,
                    members: vec![TeamMember {
                        agent_id: agent_id.clone(),
                        role: TeamMemberRole::Lead,
                        joined_at: "2026-01-01T00:00:00.000Z".into(),
                    }],
                    task_pool: Vec::new(),
                    lead_agent_id: agent_id,
                    created_at: "2026-01-01T00:00:00.000Z".into(),
                    updated_at: "2026-01-01T00:00:00.000Z".into(),
                    config: PartialTeamConfig::default().resolve(),
                })))?;
            }
            Ok(())
        })
        .await
        .expect("seed two pages of agents and teams");
    let args = deploy_args(&template, json!({}));
    let err = change_error(
        run_deploy(project, &runtime, frame("org.deploy", &args), false)
            .await
            .expect("later-page agent conflict reply"),
    );
    assert_eq!(
        err.message.as_str(),
        r#"Agent "builder" already exists; no agents created"#
    );
    assert_eq!(runtime.rows.load(Ordering::SeqCst), 0);

    std::fs::remove_file(template.join("agents/builder.yml")).expect("remove fixture conflict");
    let err = change_error(
        run_deploy(project, &runtime, frame("org.deploy", &args), false)
            .await
            .expect("later-page team conflict reply"),
    );
    assert_eq!(
        err.message.as_str(),
        r#"Team "alpha" already exists; no organization created"#
    );
    assert_eq!(runtime.rows.load(Ordering::SeqCst), 0);
    assert_eq!(
        count_entities(&storage, project, &Filter::Agents).await,
        limit + 1
    );
    assert_eq!(
        count_entities(&storage, project, &Filter::Teams).await,
        limit + 1
    );
    storage.close().await.expect("close invented storage");
}

// ── The eco check reads the config of its own write unit ───────────────────

/// Sends one creation or edit to a project that has a custom template and no
/// stored prompt mode, first with a switch to eco that exists only inside the
/// write unit, then without it. The first must be refused and the second
/// applied, so a check that read the config outside its unit would fail here.
async fn assert_eco_check_reads_its_write_unit(operation: &str, args: impl Fn(&Path) -> String) {
    let root = tempfile::tempdir().expect("create invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template_dir = root.path().join("tpl-unit");
    write_template(&template_dir, "unit");
    let storage = open_storage(root.path());
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            unit.create(Entity::Config(ConfigEntry {
                key: "prompt.template".into(),
                value: r#""custom {{title}}""#.into(),
            }))?;
            unit.create(Entity::Agent(Box::new(Agent {
                id: "agt_unit".into(),
                name: "inheriting".into(),
                adapter: "claude".into(),
                role: None,
                config: AgentConfig::default(),
                status: AgentStatus::Idle,
                current_task: None,
                autonomous: None,
                stats: AgentStats::default(),
                last_error: None,
                capabilities: Vec::new(),
                remote: None,
            })))?;
            Ok(())
        })
        .await
        .expect("seed a custom template and an inheriting agent");
    let request = args(&template_dir);
    let runtime = StorageRuntime::new(&storage);

    runtime.eco_in_unit.store(true, Ordering::SeqCst);
    let refused = change_error(
        run_deploy(project, &runtime, frame(operation, &request), false)
            .await
            .expect("an eco conflict returns a change error"),
    );
    assert!(
        refused.message.as_str().contains("inherits project eco"),
        "{refused:?}"
    );

    runtime.eco_in_unit.store(false, Ordering::SeqCst);
    let reply = run_deploy(project, &runtime, frame(operation, &request), false)
        .await
        .expect("the same request is answered");
    let Reply::Change(line) = reply else {
        panic!("expected the change reply envelope");
    };
    assert!(
        serde_json::from_slice::<orch_proto::v3::response::ErrFrame3>(&line).is_err(),
        "without the switch the request applies: {}",
        String::from_utf8_lossy(&line)
    );
    storage.close().await.expect("close storage");
}

#[tokio::test]
async fn org_deploy_checks_eco_against_the_config_of_its_write_unit() {
    assert_eco_check_reads_its_write_unit("org.deploy", |template_dir| {
        deploy_args(template_dir, json!({}))
    })
    .await;
}

#[tokio::test]
async fn agent_create_checks_eco_against_the_config_of_its_write_unit() {
    assert_eco_check_reads_its_write_unit("agent.create", |_| {
        json!({"name": "created", "adapter": "claude"}).to_string()
    })
    .await;
}

#[tokio::test]
async fn agent_update_checks_eco_against_the_config_of_its_write_unit() {
    assert_eco_check_reads_its_write_unit("agent.update_fields", |_| {
        json!({"id": "agt_unit", "name": "renamed", "expected_revision": 1}).to_string()
    })
    .await;
}
