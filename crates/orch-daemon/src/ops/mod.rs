//! Operation handlers: one method per operation in the D7 catalogue, generated
//! from [`orch_proto::for_each_op!`] so the trait cannot drift from the wire.
//!
//! The concrete ServiceHandler runs each state handler body as one
//! [`ProjectCoordinator::run_op`](crate::coordinator::ProjectCoordinator::run_op)
//! and enforces the session's mode against [`OpClass`] before admission. The
//! concrete implementation is generated exhaustively from the catalogue;
//! phased execution releases the state permit for external work.

mod authored;
mod control;
mod core;
mod lifetime;
mod peripheral;
mod transport;
#[cfg(feature = "testing")]
pub use control::RunAllPassHook;
pub(crate) use peripheral::SnapshotCommandRunner;

use crate::coordinator::{Committed, Lane, ProjectCoordinator};
use orch_engine::container::FullEngine;
use orch_proto::frame::{Part, RequestId, Store};
use orch_proto::ops::Op;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::coordinator::OpResult;
use orch_proto::error::ErrorBody;
use orch_proto::handshake::Session;
use orch_proto::ops::{OpClass, Request};
use serde_json::value::RawValue;

/// Per-request context: the session's fixed identity and mode, and the
/// request's class. Identity is attribution, not authentication.
#[derive(Debug, Clone)]
pub struct OpContext {
    pub session: Session,
    pub class: OpClass,
    /// The kernel peer pid, when the platform reports one.
    pub peer_pid: Option<u32>,
    /// One id per authenticated connection, shared by every request on it.
    pub session_id: u64,
    /// The terminal observer owns no agent lifetime.
    pub request_id: Option<RequestId>,
    pub parts: Option<tokio::sync::mpsc::Sender<Part>>,
    pub cancelled: Arc<AtomicBool>,
    pub(crate) event_output: Option<Arc<crate::hub::EventOutput>>,
}

static NEXT_SESSION: AtomicU64 = AtomicU64::new(1);

impl OpContext {
    pub fn new(session: Session) -> Self {
        Self {
            session,
            class: OpClass::Read,
            peer_pid: None,
            session_id: NEXT_SESSION.fetch_add(1, Ordering::Relaxed),
            request_id: None,
            parts: None,
            cancelled: Arc::new(AtomicBool::new(false)),
            event_output: None,
        }
    }

    pub fn for_request(
        &self,
        request_id: RequestId,
        class: OpClass,
        parts: Option<tokio::sync::mpsc::Sender<Part>>,
    ) -> Self {
        Self {
            request_id: Some(request_id),
            class,
            parts,
            cancelled: Arc::new(AtomicBool::new(false)),
            ..self.clone()
        }
    }

    pub fn cancel_observation(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// The private native endpoint has its own result, without a commit ordinal.
pub(crate) async fn sandbox_request(
    owner: &orch_engine::container::NativeRuntime,
    request: Request,
    raw: &[u8],
) -> OpResult<Box<RawValue>> {
    use orch_core::store::{Entity, EntityKind, Filter, PageRequest};
    use orch_proto::error::{ErrorCode, Execution};

    let invalid = || {
        ErrorBody::new(
            ErrorCode::InvalidArguments,
            "unsupported fixture-profile operation or arguments",
            Execution::NotExecuted,
        )
    };
    let unknown = |_| {
        ErrorBody::new(
            ErrorCode::General,
            "native storage operation failed",
            Execution::Unknown,
        )
    };
    let wire: serde_json::Value = serde_json::from_slice(raw).map_err(|_| invalid())?;
    let args = wire["req"]["args"].as_object().ok_or_else(invalid)?;
    let only = |keys: &[&str]| args.keys().all(|key| keys.contains(&key.as_str()));

    let result = match request {
        Request::TaskCreate(a) if only(&["title", "description", "assignee"]) => {
            let title = a.title.into_inner();
            let assignee = a.assignee.map(|s| s.into_inner());
            if title.trim().is_empty()
                || assignee.as_deref().is_some_and(|id| {
                    !id.rsplit_once('@').is_some_and(|(agent, alias)| {
                        orch_core::ids::is_well_formed_id(agent, "agt")
                            && orch_infra::storage::remote::validate_alias(alias).is_ok()
                    })
                })
            {
                return Err(invalid());
            }
            let task = owner
                .sandbox_create(
                    title,
                    a.description.map(|s| s.into_inner()).unwrap_or_default(),
                    assignee,
                )
                .await
                .map_err(unknown)?;
            serde_json::value::to_raw_value(&task)
        }
        Request::TaskGet(a) if only(&["id"]) => {
            let view = owner.sandbox_snapshot().await.map_err(unknown)?;
            let row = view.get(EntityKind::Task, &a.id).await.map_err(unknown)?;
            let Some(Entity::Task(task)) = row.map(|row| row.entity) else {
                return Err(ErrorBody::new(
                    ErrorCode::NotFound,
                    "task not found",
                    Execution::NotExecuted,
                ));
            };
            serde_json::value::to_raw_value(&task)
        }
        Request::RunList(a) if only(&["task_id"]) => {
            let task = a.task_id.ok_or_else(invalid)?.into_inner();
            let view = owner.sandbox_snapshot().await.map_err(unknown)?;
            let mut page = PageRequest::default();
            let filter = Filter::Runs {
                task: Some(task),
                agent: None,
            };
            let mut runs = Vec::new();
            loop {
                let rows = view.list(&filter, &page).await.map_err(unknown)?;
                for row in rows.items {
                    let Entity::Run(run) = row.entity else {
                        return Err(unknown(orch_core::store::StoreError::Unrepresentable));
                    };
                    runs.push(run);
                }
                if runs.len() > page.limit {
                    return Err(ErrorBody::new(
                        ErrorCode::Overloaded,
                        "fixture run list is too large",
                        Execution::NotExecuted,
                    ));
                }
                let Some(cursor) = rows.next_cursor else {
                    break;
                };
                page.cursor = Some(cursor);
            }
            serde_json::value::to_raw_value(&runs)
        }
        _ => return Err(invalid()),
    };
    result.map_err(|_| {
        ErrorBody::new(
            ErrorCode::General,
            "native result could not be encoded",
            Execution::Unknown,
        )
    })
}

type Observations = HashMap<(u64, RequestId), Arc<AtomicBool>>;

/// The live project's operation adapter. All clones keep one engine, run
/// registry, admission boundary, dispatch mode and connection-local transfers.
#[derive(Clone)]
pub struct ServiceHandler {
    pub(crate) engine: Arc<FullEngine>,
    diagnostics: Arc<orch_infra::models::SnapshotDiscoveryRuntime>,
    pub(crate) coordinator: Arc<ProjectCoordinator>,
    control: Arc<control::ControlState>,
    transfers: Arc<Mutex<transport::Transfers>>,
    pub(crate) hub: Arc<crate::hub::Hub>,
    pub(crate) wake: Arc<crate::dispatch::Wake>,
    observations: Arc<Mutex<Observations>>,
    requests: Arc<lifetime::Requests>,
}

impl ServiceHandler {
    pub fn new(engine: Arc<FullEngine>, coordinator: Arc<ProjectCoordinator>) -> Self {
        let snapshot = crate::env::capture(std::env::vars_os());
        let diagnostics = Arc::new(orch_infra::models::SnapshotDiscoveryRuntime::new(
            orch_infra::process::EnvSnapshot {
                base: snapshot.base,
                forced: crate::env::forced(engine.paths.project_root(), None),
            },
        ));
        Self::with_diagnostics(engine, coordinator, diagnostics)
    }

    pub(crate) fn with_diagnostics(
        engine: Arc<FullEngine>,
        coordinator: Arc<ProjectCoordinator>,
        diagnostics: Arc<orch_infra::models::SnapshotDiscoveryRuntime>,
    ) -> Self {
        engine.orchestrator.enable_daemon_mode();
        let hub = Arc::new(crate::hub::Hub::default());
        let weak = Arc::downgrade(&hub);
        let wake = Arc::new(crate::dispatch::Wake::default());
        let wake_sink = Arc::clone(&wake);
        engine
            .operation_boundary()
            .set_publisher(Some(Arc::new(move |publication| {
                wake_sink.publish(publication);
                if let Some(hub) = weak.upgrade() {
                    hub.publish(publication);
                }
            })));
        Self {
            engine: Arc::clone(&engine),
            diagnostics,
            coordinator,
            control: Arc::new(control::ControlState::new(&engine)),
            transfers: Arc::new(Mutex::new(transport::Transfers::default())),
            hub,
            wake,
            observations: Arc::new(Mutex::new(HashMap::new())),
            requests: Arc::default(),
        }
    }

    #[cfg(feature = "testing")]
    pub fn observe_spawns(&self, observer: Arc<dyn orch_infra::process::gate::SpawnObserver>) {
        self.diagnostics.set_spawn_observer(observer);
    }

    pub fn coordinator(&self) -> &Arc<ProjectCoordinator> {
        &self.coordinator
    }

    /// Permanently reject new requests before releasing project ownership.
    pub(crate) fn seal_requests(&self) {
        self.requests.seal();
        self.diagnostics.spawn_work().seal();
    }

    /// Stop execution after synchronously closing new spawn admission.
    pub(crate) async fn stop_execution(&self) -> orch_core::error::Result<()> {
        self.engine
            .orchestrator
            .daemon_stop_with_spawn_seal(|| self.diagnostics.spawn_work().seal())
            .await
    }

    /// Includes detached operation tasks, not just their socket observers.
    pub(crate) async fn drain_requests(&self) {
        self.requests.wait_idle().await;
        self.diagnostics.spawn_work().wait_idle().await;
    }

    /// Run a probe under its deadline, and end it as soon as nobody waits
    /// for it: its request was cancelled, its session closed, or the daemon
    /// is stopping. A probe has no state effect, so it ends with its caller
    /// rather than holding the session drain and shutdown for its full
    /// deadline; dropping the probe future kills its child's process group.
    /// Callers box this: inlined in every generated arm it would grow each
    /// operation's future.
    async fn diagnostic<T>(
        &self,
        ctx: &OpContext,
        probe: impl Future<Output = OpResult<T>>,
    ) -> OpResult<T> {
        use orch_proto::error::{ErrorCode, Execution};
        let abandoned = async {
            while !ctx.is_cancelled() && !self.coordinator.is_stopping() {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        };
        let deadline = tokio::time::timeout(std::time::Duration::from_secs(120), probe);
        tokio::select! {
            output = deadline => output.map_err(|_| {
                ErrorBody::new(ErrorCode::General, "diagnostic deadline exceeded", Execution::Unknown)
            })?,
            () = abandoned => Err(ErrorBody::new(
                ErrorCode::Conflict,
                "diagnostic cancelled",
                Execution::Unknown,
            )),
        }
    }

    /// Session teardown discards transfers/observers; accepted state work is
    /// owned by the dispatcher task and is allowed to finish.
    pub async fn disconnect(&self, session_id: u64) -> OpResult<()> {
        self.hub.disconnect(session_id);
        self.observations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(sid, _), cancelled| {
                if *sid == session_id {
                    cancelled.store(true, Ordering::SeqCst);
                    false
                } else {
                    true
                }
            });
        let transfers = Arc::clone(&self.transfers);
        // Started writes retain their state permit through attachment copying.
        // Cleanup queues behind that work; pending observations are cancelled
        // immediately, and no socket owns the write's lifetime.
        self.coordinator
            .run_op(Lane::Control, move |_| {
                Box::pin(async move {
                    transfers
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove_session(session_id);
                    Ok(())
                })
            })
            .await
            .map(|_| ())
    }
}

fn service_error(error: orch_core::error::Error) -> ErrorBody {
    use orch_proto::error::{ErrorCode, Execution};
    match error {
        orch_core::error::Error::Domain(error) => {
            ErrorBody::from_domain(&error, Execution::Unknown)
        }
        error => ErrorBody::new(ErrorCode::General, &error.to_string(), Execution::Unknown),
    }
}

pub(super) fn invalid(message: &str) -> ErrorBody {
    ErrorBody::new(
        orch_proto::error::ErrorCode::InvalidArguments,
        message,
        orch_proto::error::Execution::NotExecuted,
    )
}

fn external_operation(name: &str) -> bool {
    matches!(
        name,
        "task.cancel"
            | "agent.stop"
            | "daemon.stop"
            | "doctor.run"
            | "models.catalog"
            | "dispatch.tick"
            | "dispatch.run_task"
            | "dispatch.run_all"
            | "dispatch.until_terminal"
            | "logs.follow"
            // Template edits write only the template directory, serialised by
            // its own `.template.lock`, which another project's daemon may
            // hold for up to its 5 s budget. Waiting for it under the project
            // permit would starve every other caller into `Overloaded`.
            | "org.template.definition.apply"
            | "org.template.agent.add"
            | "org.template.agent.definition.apply"
            | "org.template.agent.delete"
    )
}

fn invalidation_store(name: &str) -> Store {
    match name.split('.').next().unwrap_or("") {
        "task" | "attachment" => Store::Tasks,
        "agent" => Store::Agents,
        "goal" => Store::Goals,
        "message" => Store::Messages,
        "context" | "maintenance" => Store::Context,
        "team" => Store::Teams,
        "remote" => Store::Remote,
        "state" | "dispatch" => Store::State,
        _ => Store::Config,
    }
}

macro_rules! define_handler {
    ($( ($variant:ident, $method:ident, $name:literal, $args:ty, $out:ty, $class:ident) ),* $(,)?) => {
        /// Typed handler for every operation. Override each method; the
        /// default answers [`ErrorBody::unimplemented`] (PR 1 skeleton, owner
        /// S1b).
        #[async_trait::async_trait]
        pub trait Handler: Send + Sync {
            $(
                #[doc = concat!("`", $name, "`")]
                async fn $method(&self, ctx: &OpContext, args: $args) -> OpResult<$out> {
                    let _ = (ctx, args);
                    Err(ErrorBody::unimplemented($name))
                }
            )*
        }

        /// Route one decoded request to its typed handler method and encode
        /// the result as the `ok` payload.
        pub async fn dispatch<H: Handler + ?Sized>(
            handler: &H,
            ctx: &OpContext,
            request: Request,
        ) -> OpResult<Box<RawValue>> {
            match request {
                $( Request::$variant(args) => encode(handler.$method(ctx, args).await?), )*
            }
        }
    };
}

orch_proto::for_each_op!(define_handler);

macro_rules! implement_handler {
    ($( ($variant:ident, $method:ident, $name:literal, $args:ty, $out:ty, $class:ident) ),* $(,)?) => {
        impl ServiceHandler {
            /// Accepted operations are daemon-owned tasks. Dropping the socket
            /// observer detaches this JoinHandle; it cannot abort a partial write.
            pub fn execute_request(&self, ctx: &OpContext, request: Request) -> impl Future<Output = OpResult<Committed<Box<RawValue>>>> + Send + 'static + use<> {
                let handler = self.clone();
                let context = ctx.clone();
                // Register before returning the future: session teardown may run
                // before either the socket observer or the operation is polled.
                let observation = ObservationGuard::new(self, &context);
                let lease = self.requests.enter();
                async move {
                    let lease = lease.ok_or_else(|| ErrorBody::new(
                        orch_proto::error::ErrorCode::ShuttingDown, "daemon is stopping",
                        orch_proto::error::Execution::NotExecuted))?;
                    transport::authorize(&context, &request)?;
                    tokio::spawn(async move {
                        let _lease = lease;
                        let _observation = observation;
                        handler.engine.operation_boundary().with_source(
                            orch_engine::container::commit::CommitSource::Rpc,
                            Box::pin(handler.execute_inner(context, request)),
                        ).await
                    }).await
                        .map_err(|_| ErrorBody::new(orch_proto::error::ErrorCode::General,
                            "daemon operation task failed", orch_proto::error::Execution::Unknown))?
                }
            }

            async fn execute_inner(&self, ctx: OpContext, request: Request) -> OpResult<Committed<Box<RawValue>>> {
                if self.ownership_lost() && matches!(request,Request::DispatchTick(_) | Request::DispatchRunTask(_) | Request::DispatchRunAll(_) | Request::DispatchUntilTerminal(_)) {
                    return Err(ErrorBody::new(orch_proto::error::ErrorCode::Conflict,"daemon ownership was lost",orch_proto::error::Execution::NotExecuted));
                }
                let name = request.name();
                if external_operation(name) {
                    let bytes = serde_json::to_vec(&request).map_err(|_| invalid("invalid request"))?.len();
                    let lane = if matches!(name, "task.cancel" | "agent.stop" | "daemon.stop") { Lane::Control } else { Lane::Ordinary };
                    let _admission = self.coordinator.admit(lane, bytes)?;
                    let _probe = if matches!(name, "doctor.run" | "models.catalog") {
                        Some(self.control.probe_permit().await?)
                    } else { None };
                    let boundary = self.engine.events.operation_boundary();
                    let result = boundary.track(async {
                        match request {
                            $( Request::$variant(args) => {
                                let output = if matches!(name,"doctor.run" | "models.catalog") {
                                    Box::pin(self.diagnostic(&ctx, ServiceHandler::$method(self,&ctx,args))).await?
                                } else { ServiceHandler::$method(self,&ctx,args).await? };
                                encode(output)
                            }, )*
                        }
                    }).await;
                    return result.value.map(|value| Committed { value, commit_seq: result.commit_seq });
                }
                let bytes = serde_json::to_vec(&request).map_err(|_| invalid("invalid request"))?.len();
                let lane = if matches!(name, "dispatch.set" | "request.cancel") { Lane::Control } else { Lane::Ordinary };
                let class = request.class();
                let handler = self.clone();
                self.coordinator.run_op_sized(lane, bytes, move |permit| Box::pin(async move {
                    if ctx.is_cancelled() { return Err(ErrorBody::new(orch_proto::error::ErrorCode::Conflict,
                        "request cancelled before execution", orch_proto::error::Execution::NotExecuted)); }
                    if matches!(class, OpClass::Mutate | OpClass::Destructive) || name == "dispatch.set" {
                        permit.invalidate(invalidation_store(name));
                    }
                    match request {
                        $( Request::$variant(args) => encode(ServiceHandler::$method(&handler, &ctx, args).await?), )*
                    }
                })).await
            }
        }
        #[async_trait::async_trait]
        impl Handler for ServiceHandler {
            $( async fn $method(&self, ctx: &OpContext, args: $args) -> OpResult<$out> {
                let committed = self.execute_request(ctx, args.into_request()).await?;
                serde_json::from_str(committed.value.get()).map_err(|_| invalid("handler result has invalid shape"))
            } )*
        }
    };
}
orch_proto::for_each_op!(implement_handler);

struct ObservationGuard {
    handler: ServiceHandler,
    key: Option<(u64, RequestId)>,
}
impl ObservationGuard {
    fn new(handler: &ServiceHandler, ctx: &OpContext) -> Self {
        let key = ctx.request_id.map(|id| (ctx.session_id, id));
        if let Some(key) = key {
            handler
                .observations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, Arc::clone(&ctx.cancelled));
        }
        Self {
            handler: handler.clone(),
            key,
        }
    }
}
impl Drop for ObservationGuard {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            self.handler
                .observations
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&key);
        }
    }
}

fn encode<T: serde::Serialize>(value: T) -> OpResult<Box<RawValue>> {
    serde_json::value::to_raw_value(&value).map_err(|_| {
        ErrorBody::new(
            orch_proto::error::ErrorCode::General,
            "result could not be encoded",
            orch_proto::error::Execution::Unknown,
        )
    })
}

/// A handler with every default: answers `unimplemented` for every operation.
/// Lets S1a-impl wire sessions before S1b lands.
pub struct UnimplementedHandler;

impl Handler for UnimplementedHandler {}

#[cfg(test)]
mod stop_tests;
