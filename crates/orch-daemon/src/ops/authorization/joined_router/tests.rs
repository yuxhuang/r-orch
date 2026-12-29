use super::*;
use crate::ops::authorization::tests::session;
use orch_core::store::Principal;
use orch_proto::handshake::{CallerKind, SessionMode};

fn frame(operation: &str, args: &str) -> RequestFrame3 {
    RequestFrame3::decode(
        format!(r#"{{"id":1,"req":{{"op":"{operation}","args":{args}}}}}"#).as_bytes(),
    )
    .expect("literal fixture request decodes")
}

fn owner(connection: &OpContext, project: &str) -> Authenticated {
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
fn joined_router_returns_not_executed_for_each_unavailable_7_7_control() {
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
        let error = admit_route(&facts, &connection, Some(&record), &request)
            .expect_err("this launch is deferred");
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(
            error.message.as_str(),
            format!("{name} is not available: joined launch operations are deferred to 7.7"),
        );

        let error = admit_route(&facts, &read_only, Some(&readonly_owner), &request)
            .expect_err("authorization still applies to an unavailable operation");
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

/// A runtime and host that serve nothing: a refusal for every read, with each
/// call named, so that a test sees which seam the router reached and in what
/// order.
#[derive(Default)]
struct Refusing {
    calls: Mutex<Vec<&'static str>>,
    /// The failure a read answers with, when it is not a refusal to start: an
    /// answer lost after the runtime admitted the work.
    failure: Option<fn() -> NativeReadError>,
}

impl Refusing {
    fn failing(failure: fn() -> NativeReadError) -> Self {
        Self {
            failure: Some(failure),
            ..Self::default()
        }
    }

    fn note(&self, call: &'static str) {
        self.calls
            .lock()
            .expect("the fixture log is uncontended")
            .push(call);
    }

    fn calls(&self) -> Vec<&'static str> {
        self.calls
            .lock()
            .expect("the fixture log is uncontended")
            .clone()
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
}

fn never<T>(what: &str) -> T {
    unreachable!("{what} is not reached by a refused read")
}

impl Runtime for Refusing {
    fn read<T, W>(
        &self,
        _caller: Caller,
        _work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        self.refuse("read")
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
        self.refuse("read_retired")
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

    fn events(
        &self,
        _caller: Caller,
        _run: String,
        _last: Option<u32>,
        _max_bytes: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        self.refuse("events")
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
        self.refuse("saved_dispatch")
    }

    fn admit_health_read(&self, _caller: &Caller) -> Result<(), NativeReadError> {
        self.note("admit_health_read");
        Err(NativeReadError::Stopping)
    }

    fn health(
        &self,
        _caller: Caller,
    ) -> impl Future<Output = Result<Value, NativeReadError>> + Send + 'static {
        self.refuse("health")
    }

    fn write(
        &self,
        _caller: Caller,
        _work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        self.refuse("write")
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
    fn process(&self) -> DaemonProcess {
        never("process")
    }

    fn status(&self) -> DaemonStatus {
        never("status")
    }

    fn dispatch_live(&self) -> bool {
        never("dispatch_live")
    }

    fn global_config(
        &self,
    ) -> impl Future<Output = orch_core::Result<orch_domain::GlobalConfig>> + Send {
        self.note("global_config");
        std::future::ready(Err(orch_core::Error::other("no host preferences")))
    }

    async fn doctor(&self) -> DoctorReport {
        never("doctor")
    }

    async fn sample_disk(&self, _subject: DiskSubject) -> Result<FilesystemSpace, StoreError> {
        never("sample_disk")
    }

    fn task_ids(&self) -> Arc<dyn IdGenerator> {
        never("task_ids")
    }

    async fn set_dispatch(&self, _setting: &DispatchSetArgs) -> Result<DispatchState, ErrorBody> {
        never("set_dispatch")
    }

    async fn stop(&self) -> Result<StopOutcome, ErrorBody> {
        never("stop")
    }
}

/// Run one request of the invented owner through the router over `refusing`.
async fn run_refused(refusing: &Refusing, operation: &str, args: &str) -> Result<Reply, ErrorBody> {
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
    let call = connection.call(facts, &boundary, frame(operation, args), None);
    call.run(refusing, refusing).await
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

#[tokio::test]
async fn joined_router_answers_not_executed_for_each_read_a_stopping_runtime_refuses() {
    for (operation, seam) in [
        ("task.list", "read"),
        ("team.list", "team_page"),
        ("ui.bootstrap", "read_retired"),
    ] {
        let refusing = Refusing::default();
        let error = run_refused(&refusing, operation, "{}")
            .await
            .expect_err("a stopping runtime gives no read");
        assert_eq!(error.execution, Execution::NotExecuted, "{operation}");
        assert_eq!(refusing.calls(), [seam], "{operation}");
    }
}

/// What the engine answers when the retirement receipt of an admitted read is
/// lost: an uncategorised store failure, which no joined read handler maps to
/// `NotExecuted` by itself.
fn lost_receipt() -> NativeReadError {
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
        for (operation, seam) in [
            ("task.list", "read"),
            ("team.list", "team_page"),
            ("ui.bootstrap", "read_retired"),
        ] {
            let refusing = Refusing::failing(failure);
            let error = run_refused(&refusing, operation, "{}")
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
        Route::Stop,
        Route::Change(Change::Context),
    ] {
        let error = read_not_executed(route, Err(failed.clone()))
            .expect_err("a failed control stays failed");
        assert_eq!(error, failed, "{route:?}");
    }
}
