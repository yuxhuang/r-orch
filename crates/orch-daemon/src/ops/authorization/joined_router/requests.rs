//! One authenticated connection's requests, from the joined request loop into
//! the router. Entry composition (plan T24) has to supply [`Daemon`]: the
//! record it made for the connection's caller, a runtime over the weak request
//! handle ([`super::runtime`]), its own [`Host`], and the hub, registry and
//! boundary that the daemon's connections share.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use orch_core::clock::Clock;
use orch_core::store::Caller;
use orch_engine::NativeReadError;
use orch_engine::container::OperationBoundary;
use orch_engine::scheduler::metrics::TickSample;
use orch_infra::sqlite::{QUERY_MAX_RUN, WalFigures};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, Part, RequestId};
use orch_proto::handshake::Session;
use orch_proto::ndjson::FrameReader;
use orch_proto::ndjson::encode;
use orch_proto::ops::{OpClass, Request};
use orch_proto::v3::db_backup::DbBackupResult;
use orch_proto::v3::db_export::DbExportRequest;
use orch_proto::v3::db_prune::DbPruneRequest;
use orch_proto::v3::db_query::{self, DbQueryRequest, RowLimit};
use orch_proto::v3::metrics_get::MetricsGetFrame;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::{ErrFrame3, OkFrame3};
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{mpsc, watch};

use super::super::db_backup::DbBackupBinding;
use super::super::db_export::DbExportBinding;
use super::super::db_prune::{DbPruneBinding, reply::prune_execution};
use super::super::db_query::reply::{DbQuery, Encoding, reply_with};
use super::super::db_status::DbStatusBinding;
#[cfg(target_os = "linux")]
use super::super::db_status::reply::report::{HostSpace, sample_space};
use super::super::db_verify::DbVerifyBinding;
use super::super::joined_changes::database::prune_events;
use super::super::joined_changes::staging::StagingChanges;
use super::super::joined_reads::metrics::last_tick_reply;
use super::super::joined_reads::native_error;
use super::super::session::{Authenticated, Served, enter};
use super::super::{DaemonOperation, Subject};
use super::{Call, Connection, Host, Reply, Route, Runtime, read_not_executed, route};
use crate::hub::Hub;
use crate::ops::read_reply::{QueryBytes, ReadReply};
use crate::ops::{Observations, OpContext};
use crate::session::joined::{self, Answer, Work, joined_db::DbFrame};
use crate::session::{Peer, request_context};

/// How often a running doctor looks whether it was called off.
const CALLED_OFF_POLL: Duration = Duration::from_millis(20);

type LastTick = Arc<dyn Fn(&Caller) -> Result<Option<TickSample>, NativeReadError> + Send + Sync>;
type ReadWalFigures = Arc<dyn Fn(&Caller) -> Result<WalFigures, NativeReadError> + Send + Sync>;

#[derive(Clone)]
pub(super) struct MetricsSources {
    pub(super) last_tick: LastTick,
    pub(super) wal_figures: ReadWalFigures,
}

/// The daemon's own side of one connection.
pub(in crate::ops::authorization) struct Daemon<R, H> {
    /// The project the runtime serves, never one a request names.
    pub(in crate::ops::authorization) project: String,
    /// Who the daemon authenticated. No request can change it.
    pub(in crate::ops::authorization) caller: Caller,
    pub(in crate::ops::authorization) runtime: Arc<R>,
    pub(super) metrics: Option<MetricsSources>,
    pub(in crate::ops::authorization) host: Arc<H>,
    pub(in crate::ops::authorization) hub: Arc<Hub>,
    pub(in crate::ops::authorization) observations: Arc<Mutex<Observations>>,
    pub(in crate::ops::authorization) next_subscription: Arc<AtomicU64>,
    pub(in crate::ops::authorization) instance: String,
    pub(in crate::ops::authorization) boundary: Arc<OperationBoundary>,
    pub(in crate::ops::authorization) clock: Arc<dyn Clock>,
}

/// Serve a connection that has passed the peer check and the handshake.
pub(in crate::ops::authorization) async fn serve<R, W>(
    reader: FrameReader<BufReader<R>>,
    write: W,
    session: Session,
    peer: Peer,
    drain: watch::Receiver<bool>,
    daemon: &Daemon<impl Runtime + Send + 'static, impl Host + Send + 'static>,
) -> Result<(), ErrorBody>
where
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    let (base, channel) = joined::open(session, peer);
    let mut requests = bind_with_drain(&base, daemon, Some(drain.clone()))?;
    let channel = match &daemon.metrics {
        Some(metrics) => {
            channel.with_metrics(requests.metrics_handler(metrics.clone(), drain.clone()))
        }
        None => channel,
    };
    channel.serve(reader, write, drain, &mut requests).await;
    Ok(())
}

/// Run one request over the daemon's runtime and host, apart from its
/// connection.
type Run<'a> = Box<dyn Fn(Authenticated, RequestFrame3, OpContext) -> Work + Send + Sync + 'a>;
type RunDb<'a> = Box<dyn Fn(Caller, DbFrame, OpContext) -> Work + Send + Sync + 'a>;

/// Not generic: the daemon's guard refuses an `impl` over a type parameter.
pub(super) struct Requests<'a> {
    base: &'a OpContext,
    connection: Connection<'a>,
    project: &'a str,
    boundary: &'a Arc<OperationBoundary>,
    clock: &'a Arc<dyn Clock>,
    observations: &'a Arc<Mutex<Observations>>,
    staging: Arc<StagingChanges>,
    run: Run<'a>,
    run_db: RunDb<'a>,
}

/// Bind the daemon's caller record, and with it the connection's controls, to
/// the session of `base`.
pub(super) fn bind<'a, R, H>(
    base: &'a OpContext,
    daemon: &'a Daemon<R, H>,
) -> Result<Requests<'a>, ErrorBody>
where
    R: Runtime + Send + 'static,
    H: Host + Send + 'static,
{
    bind_with_drain(base, daemon, None)
}

#[cfg(test)]
pub(super) fn bind_for_drain_test<'a>(
    base: &'a OpContext,
    daemon: &'a Daemon<impl Runtime + Send + 'static, impl Host + Send + 'static>,
    drain: watch::Receiver<bool>,
) -> Result<Requests<'a>, ErrorBody> {
    bind_with_drain(base, daemon, Some(drain))
}

fn bind_with_drain<'a, R, H>(
    base: &'a OpContext,
    daemon: &'a Daemon<R, H>,
    drain: Option<watch::Receiver<bool>>,
) -> Result<Requests<'a>, ErrorBody>
where
    R: Runtime + Send + 'static,
    H: Host + Send + 'static,
{
    let authenticated = Authenticated {
        session_id: base.session_id,
        caller: daemon.caller.clone(),
        lease: None,
    };
    let connection = Connection::bind(
        base,
        authenticated,
        &daemon.hub,
        &daemon.observations,
        &daemon.next_subscription,
        &daemon.instance,
    )?;
    let run = move |authenticated: Authenticated, frame, context| -> Work {
        let project = daemon.project.clone();
        let now_ms = daemon.clock.now_ms();
        let runtime = Arc::clone(&daemon.runtime);
        let host = Arc::clone(&daemon.host);
        let boundary = Arc::clone(&daemon.boundary);
        let stopping = drain.clone();
        Box::pin(async move {
            let served = Served {
                project: &project,
                lease: None,
                now_ms,
            };
            let call = Call::detached(&authenticated, served, &boundary, frame, context);
            let call = match stopping {
                Some(drain) => call.with_stopping(drain),
                None => call,
            };
            match call.run(&*runtime, &*host).await {
                Ok(Reply::Read(reply)) => Answer::Read(Ok(reply)),
                Ok(Reply::Change(line)) => Answer::Change(line),
                Err(error) => Answer::Read(Err(error)),
            }
        })
    };
    let query_bytes = QueryBytes::of_daemon();
    let run_db = move |caller, frame, context: OpContext| -> Work {
        let query_bytes = query_bytes.clone();
        let runtime = Arc::clone(&daemon.runtime);
        let host = Arc::clone(&daemon.host);
        let boundary = Arc::clone(&daemon.boundary);
        let cancelled = Arc::clone(&context.cancelled);
        Box::pin(async move {
            match run_database(
                (&*runtime, &*host),
                &query_bytes,
                caller,
                &context,
                frame,
                called_off(cancelled),
                || boundary.current_commit_seq(),
            )
            .await
            {
                Ok(Reply::Read(reply)) => Answer::Read(Ok(reply)),
                Ok(Reply::Change(line)) => Answer::Change(line),
                Err(error) => Answer::Read(Err(error)),
            }
        })
    };
    Ok(Requests {
        base,
        connection,
        project: &daemon.project,
        boundary: &daemon.boundary,
        clock: &daemon.clock,
        observations: &daemon.observations,
        staging: daemon.host.staging(),
        run: Box::new(run),
        run_db: Box::new(run_db),
    })
}

impl Requests<'_> {
    fn metrics_handler(
        &self,
        metrics: MetricsSources,
        drain: watch::Receiver<bool>,
    ) -> impl Fn(MetricsGetFrame) -> Work + Send + Sync + 'static {
        let base = self.base.clone();
        let authenticated = self.connection.authenticated.clone();
        let project = self.project.to_owned();
        let boundary = Arc::clone(self.boundary);
        let clock = Arc::clone(self.clock);
        let observations = Arc::clone(self.observations);
        move |frame| {
            let context = base.for_request(frame.id, OpClass::Read, None);
            let observed = Observed::register(
                Arc::clone(&observations),
                (context.session_id, frame.id),
                Arc::clone(&context.cancelled),
            );
            let authenticated = authenticated.clone();
            let project = project.clone();
            let now_ms = clock.now_ms();
            let commit_seq = boundary.current_commit_seq();
            let drain = drain.clone();
            let metrics = metrics.clone();
            Box::pin(async move {
                let _observed = observed;
                let served = Served {
                    project: &project,
                    lease: None,
                    now_ms,
                };
                let result = if *drain.borrow() {
                    Err(native_error(NativeReadError::Stopping))
                } else if context.is_cancelled() {
                    Err(ErrorBody::new(
                        ErrorCode::Conflict,
                        "request cancelled before admission",
                        Execution::NotExecuted,
                    ))
                } else {
                    last_tick_reply(
                        &served,
                        &context,
                        Some(&authenticated),
                        &frame,
                        commit_seq,
                        |caller| (metrics.last_tick)(caller),
                        |caller| (metrics.wal_figures)(caller),
                    )
                };
                Answer::Read(read_not_executed(Route::Read, result))
            })
        }
    }

    fn accept_request(&mut self, frame: RequestFrame3, parts: Option<mpsc::Sender<Part>>) -> Work {
        // A control takes effect here, in frame order, so that a cancel cannot
        // be passed by a later request.
        if route(&frame.req) == Ok(Route::SessionControl) {
            // An owner's connection is bound to no lease.
            let served = Served {
                project: self.project,
                lease: None,
                now_ms: self.clock.now_ms(),
            };
            let commit = self.boundary.current_commit_seq();
            let reply = self.connection.control(&served, &frame, commit);
            return Box::pin(std::future::ready(Answer::Read(reply)));
        }
        let context = request_context(self.base, frame.id, &frame.req, parts);
        // `doctor.run` observes for as long as its probes take. It changes
        // nothing, so calling it off drops the observation. Accepted writes are
        // never cut short this way.
        let abandon =
            matches!(frame.req, Request::DoctorRun(_)).then(|| Arc::clone(&context.cancelled));
        let observed = Observed::register(
            Arc::clone(self.observations),
            (context.session_id, frame.id),
            Arc::clone(&context.cancelled),
        );
        let work = (self.run)(self.connection.authenticated.clone(), frame, context);
        Box::pin(async move {
            let _observed = observed;
            match abandon {
                Some(cancelled) => {
                    let answer = tokio::select! {
                        biased;
                        answer = work => Some(answer),
                        () = called_off(Arc::clone(&cancelled)) => None,
                    };
                    // A flag already set wins over probes that finished before
                    // the next look at it.
                    match answer {
                        Some(answer) if !cancelled.load(Ordering::SeqCst) => answer,
                        _ => Answer::Read(Err(ErrorBody::new(
                            ErrorCode::Conflict,
                            "request cancelled during observation",
                            Execution::NotExecuted,
                        ))),
                    }
                }
                None => work.await,
            }
        })
    }
}

impl joined::Requests for Requests<'_> {
    fn accept_db(&mut self, frame: DbFrame) -> Work {
        let id = frame.id();
        let read = frame.is_read();
        let (operation, class) = match frame {
            DbFrame::Status(_) => (DaemonOperation::ReadDbStatus, OpClass::Read),
            DbFrame::Verify(_) => (DaemonOperation::ReadDbVerify, OpClass::Read),
            DbFrame::Query(_) => (DaemonOperation::ReadDbQuery, OpClass::Read),
            DbFrame::Prune(_) => (DaemonOperation::PruneEvents, OpClass::Destructive),
            DbFrame::Backup(_) => (DaemonOperation::BackupDatabase, OpClass::Mutate),
            DbFrame::Export(_) => (DaemonOperation::ExportDatabase, OpClass::Mutate),
        };
        let context = self.base.for_request(id, class, None);
        let served = Served {
            project: self.project,
            lease: None,
            now_ms: self.clock.now_ms(),
        };
        let caller = match enter(
            &served,
            &context,
            Some(&self.connection.authenticated),
            Subject::Daemon(operation),
            |authority| authority.caller.clone(),
        ) {
            Ok(caller) => caller,
            Err(error) => {
                let answer = if class == OpClass::Mutate {
                    Answer::Change(copy_error(id, error))
                } else {
                    Answer::Read(Err(db_reply_error(read, error)))
                };
                return Box::pin(std::future::ready(answer));
            }
        };
        let observed = Observed::register(
            Arc::clone(self.observations),
            (context.session_id, id),
            Arc::clone(&context.cancelled),
        );
        let work = (self.run_db)(caller, frame, context);
        Box::pin(async move {
            let _observed = observed;
            match work.await {
                Answer::Read(result) => {
                    Answer::Read(result.map_err(|error| db_reply_error(read, error)))
                }
                answer => answer,
            }
        })
    }

    fn accept(&mut self, frame: RequestFrame3) -> Work {
        self.accept_request(frame, None)
    }

    fn accept_with_parts(&mut self, frame: RequestFrame3, parts: mpsc::Sender<Part>) -> Work {
        self.accept_request(frame, Some(parts))
    }

    fn retire(&mut self) {
        // The controls mark every request of the session first, so that none
        // of them stages input after its entries are removed.
        self.connection.controls.retire();
        self.staging.remove_session(self.base.session_id);
    }
}

#[cfg(test)]
#[tokio::test]
async fn production_owner_front_binds_the_kernel_identity_without_a_lease() {
    use orch_core::store::{Principal, leases::Lease};

    use super::host::{owner_record, tests::front};
    use super::tests::{Refusing, frame, joined_session};

    let root = tempfile::tempdir().expect("an invented project");
    let (front, _stall) = front(root.path(), Refusing::default());
    let daemon = owner_record(&front, 1234);
    let (base, _channel) = joined_session();
    let mut requests = bind(&base, &daemon).expect("bind the kernel owner");
    let record = &requests.connection.authenticated;
    assert_eq!(record.session_id, base.session_id);
    assert_eq!(record.caller.project, front.project);
    assert_eq!(
        record.caller.principal,
        Principal::Owner {
            identity: "uid:1234".into()
        }
    );
    assert!(record.lease.is_none());

    let mut bound = record.clone();
    bound.lease = Some(Lease {
        task: "tsk_invented".into(),
        agent: "agt_invented".into(),
        run: "run_invented".into(),
        lineage: "invented".into(),
        epoch: 1,
        expires_at: i64::MAX,
    });
    let request = frame("task.list", "{}");
    let context = request_context(&base, request.id, &request.req, None);
    let refused = (requests.run)(bound, request, context).await;
    assert!(matches!(
        refused,
        Answer::Read(Err(error)) if error.code == ErrorCode::NotPermitted
            && error.execution == Execution::NotExecuted
    ));
    assert!(
        front.runtime.calls().is_empty(),
        "bound records cannot reach storage"
    );

    let accepted = joined::Requests::accept(&mut requests, frame("task.list", "{}")).await;
    assert!(matches!(accepted, Answer::Read(Err(_))));
    assert_eq!(
        front.runtime.calls(),
        ["read"],
        "the unleased owner reaches storage"
    );
}

/// The caller here was admitted from the connection's own record. The older
/// reply bindings still provide their closed codecs and limits. Their
/// synthetic caller is never passed to the joined runtime.
async fn run_database(
    services: (&impl Runtime, &impl Host),
    query_bytes: &QueryBytes,
    caller: Caller,
    connection: &OpContext,
    frame: DbFrame,
    cancelled: impl Future<Output = ()>,
    commit_seq: impl Fn() -> u64,
) -> Result<Reply, ErrorBody> {
    let (runtime, _host) = services;
    let project = caller.project.as_str();
    let read = frame.is_read();
    let name = frame.name();
    if read && connection.is_cancelled() {
        return Err(cancelled_read());
    }
    let ok = match frame {
        #[cfg(target_os = "linux")]
        DbFrame::Status(frame) => {
            DbStatusBinding::local_owner(connection, project)
                .report(
                    project,
                    connection,
                    frame,
                    |_| {
                        let sample = _host.disk_sampler();
                        let project = caller.project.clone();
                        let host: HostSpace = Box::new(move |deadline| {
                            Box::pin(sample_space(sample, project, deadline, Instant::now))
                        });
                        runtime.database_status(caller.clone(), host)
                    },
                    commit_seq,
                )
                .await?
        }
        #[cfg(not(target_os = "linux"))]
        DbFrame::Status(frame) => {
            DbStatusBinding::local_owner(connection, project)
                .reply(
                    project,
                    connection,
                    frame,
                    |_| {
                        let read = runtime.database_records(caller.clone());
                        async move { read.await.map_err(native_error) }
                    },
                    commit_seq,
                )
                .await?
        }
        DbFrame::Verify(frame) => {
            DbVerifyBinding::local_owner(connection, project)
                .reply(
                    project,
                    connection,
                    frame,
                    |_, options| {
                        let read = runtime.verify_database(caller.clone(), options);
                        async move { read.await.map_err(native_error) }
                    },
                    commit_seq,
                )
                .await?
        }
        DbFrame::Query(frame) => {
            let DbQueryRequest::Query(args) = frame.req;
            let query = DbQuery {
                id: frame.id,
                statement: args.statement.into_inner(),
                limit: args.limit.map(RowLimit::get),
            };
            return query_reply(
                query_bytes,
                connection,
                query,
                commit_seq,
                |statement, limit, deadline, sink| {
                    runtime.query_database(caller, statement, limit, deadline, sink)
                },
            )
            .await
            .map(Reply::Read);
        }
        DbFrame::Backup(frame) => {
            let result = DbBackupBinding::local_owner(connection, project)
                .run(project, connection, |_| runtime.back_up(caller.clone()))
                .await
                .map(|name| DbBackupResult { name });
            return Ok(copy_reply(frame.id, result, commit_seq));
        }
        DbFrame::Export(frame) => {
            let DbExportRequest::Export(args) = frame.req;
            let result = DbExportBinding::local_owner(connection, project)
                .run(project, connection, &args, |_, to| {
                    runtime.export_archive(caller.clone(), to)
                })
                .await;
            return Ok(copy_reply(frame.id, result, commit_seq));
        }
        DbFrame::Prune(frame) => {
            let DbPruneRequest::Prune(args) = frame.req;
            let before = commit_seq();
            let result = prune_events(
                &DbPruneBinding::local_owner(connection, project),
                project,
                connection,
                &frame,
                cancelled,
                |_| runtime.begin_event_prune(caller.clone()),
            )
            .await?;
            let body = serde_json::value::to_raw_value(&result).map_err(|_| {
                ErrorBody::new(
                    ErrorCode::General,
                    "could not encode event prune reply",
                    prune_execution(args.dry_run),
                )
            })?;
            let ordinal = if args.dry_run { before } else { commit_seq() };
            OkFrame3::applied(frame.id, body, ordinal)
        }
    };
    if read && connection.is_cancelled() {
        return Err(cancelled_read());
    }
    // A prune result fits one frame by construction. The other operations can
    // use the joined protocol's bounded result chunks.
    ReadReply::new(ok, || name.into()).map(Reply::Read)
}

/// A copy settles in one keyless change frame. Keep the binding's refusal
/// certainty even when it cannot establish whether the copy published.
fn copy_reply(
    id: RequestId,
    result: Result<impl serde::Serialize, ErrorBody>,
    commit_seq: impl FnOnce() -> u64,
) -> Reply {
    let err = match result {
        Ok(result) => {
            if let Ok(body) = serde_json::value::to_raw_value(&result)
                && let Ok(line) =
                    encode(&OkFrame3::applied(id, body, commit_seq()), MAX_FRAME_BYTES)
            {
                return Reply::Change(line);
            }
            ErrorBody::new(
                ErrorCode::General,
                "could not encode database copy reply",
                Execution::Unknown,
            )
        }
        Err(error) => error,
    };
    Reply::Change(copy_error(id, err))
}

fn copy_error(id: RequestId, err: ErrorBody) -> Vec<u8> {
    encode(&ErrFrame3 { id, err }, MAX_FRAME_BYTES).expect("bounded refusal fits one frame")
}

/// Run one admitted query within the daemon's byte budget. The room is taken
/// before anything is read; the reply keeps what its result uses until the last
/// of its lines is written or dropped.
async fn query_reply<F>(
    query_bytes: &QueryBytes,
    connection: &OpContext,
    query: DbQuery,
    commit_seq: impl FnOnce() -> u64,
    execute: impl FnOnce(String, Option<u32>, Instant, Encoding) -> F,
) -> Result<ReadReply, ErrorBody>
where
    F: Future<Output = Result<Encoding, ErrorBody>>,
{
    let charge = query_bytes.reserve()?;
    let deadline = Instant::now() + QUERY_MAX_RUN;
    let (ok, charge) = reply_with(query, Some(charge), deadline, commit_seq, execute).await?;
    if connection.is_cancelled() {
        // Drop the encoded body while `charge` is still held; otherwise Rust
        // drops the pattern bindings in reverse order (`charge` before `ok`),
        // returning the permits before the body is freed.
        drop(ok);
        return Err(cancelled_read());
    }
    Ok(ReadReply::new(ok, || db_query::OP.into())?.with_charge(charge))
}

/// Storage codecs can report an uncertain backend outcome. A DB read cannot
/// commit a change, so only its certainty needs to be corrected at this boundary.
fn db_reply_error(read: bool, mut error: ErrorBody) -> ErrorBody {
    if read {
        error.execution = Execution::NotExecuted;
    }
    error
}

fn cancelled_read() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::Conflict,
        "database read cancelled",
        Execution::NotExecuted,
    )
}

/// A connection that is dropped without being retired leaves no staged input.
impl Drop for Requests<'_> {
    fn drop(&mut self) {
        joined::Requests::retire(self);
    }
}

async fn called_off(cancelled: Arc<AtomicBool>) {
    while !cancelled.load(Ordering::SeqCst) {
        tokio::time::sleep(CALLED_OFF_POLL).await;
    }
}

/// A request's cancellation flag, registered for as long as the request runs.
struct Observed {
    observations: Arc<Mutex<Observations>>,
    key: (u64, RequestId),
}

impl Observed {
    fn register(
        observations: Arc<Mutex<Observations>>,
        key: (u64, RequestId),
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        observations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, cancelled);
        Self { observations, key }
    }
}

impl Drop for Observed {
    fn drop(&mut self) {
        self.observations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

#[cfg(test)]
mod size_tests;

#[cfg(test)]
mod copy_tests;

#[cfg(test)]
mod metrics_tests;

#[cfg(test)]
mod database_tests {
    use orch_engine::NativeReadError;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{
        ConnectionRole, QueryCell, QuerySink, SqliteStorage, StorageOptions, Synchronous,
        VerifyOptions, open_connection,
    };
    use orch_proto::handshake::{CallerKind, SessionMode};
    use orch_proto::v3::db_prune::DbPruneArgs;
    use orch_proto::v3::db_query::{MAX_RESULT_BYTES, QueryRefusal};
    use orch_proto::v3::response::ErrFrame3;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    use super::super::super::db_query::reply::{Encoding, query_error};
    use super::super::tests::{Refusing, daemon_over, frame, owner_of, terminal};
    use super::*;
    use crate::ops::authorization::tests::{session, task, worker};
    use crate::session::joined::Requests as _;

    const PROJECT: &str = "invented-db-router";
    const READS: [&[u8]; 4] = [
        br#"{"id":1,"req":{"op":"db.status","args":{}}}"#,
        br#"{"id":2,"req":{"op":"db.verify","args":{"quick":true,"blobs":false}}}"#,
        br#"{"id":3,"req":{"op":"db.query","args":{"statement":"SELECT 1"}}}"#,
        br#"{"id":4,"req":{"op":"db.prune","args":{"dry_run":true}}}"#,
    ];
    const PRUNE: &[u8] = br#"{"id":5,"req":{"op":"db.prune","args":{"dry_run":false}}}"#;

    fn typed(line: &[u8]) -> DbFrame {
        DbFrame::decode(line)
            .expect("fixture names a DB operation")
            .expect("typed DB frame")
    }

    fn connection(kind: CallerKind, mode: SessionMode) -> OpContext {
        joined::open(
            session(kind, mode).session,
            Peer {
                uid: None,
                pid: None,
            },
        )
        .0
    }

    #[tokio::test]
    async fn db_handoff_passes_the_connection_caller_and_observes_all_reads() {
        let refusing = Arc::new(Refusing::default());
        let caller = owner_of(PROJECT);
        let daemon = daemon_over(PROJECT, caller.clone(), &refusing);
        let base = connection(CallerKind::Cli, SessionMode::Normal);
        let mut requests = bind(&base, &daemon).expect("bind the fixture owner");
        requests.run_db = Box::new(move |actual, frame, context| {
            assert_eq!(actual, caller);
            assert_eq!(context.request_id, Some(frame.id()));
            assert_eq!(
                context.class,
                if matches!(frame, DbFrame::Prune(_)) {
                    OpClass::Destructive
                } else {
                    OpClass::Read
                }
            );
            Box::pin(std::future::ready(Answer::Read(Err(ErrorBody::new(
                ErrorCode::ShuttingDown,
                "test handoff",
                Execution::NotExecuted,
            )))))
        });
        for line in READS.into_iter().chain([PRUNE]) {
            let frame = typed(line);
            let id = frame.id();
            let work = requests.accept_db(frame);
            assert!(
                daemon
                    .observations
                    .lock()
                    .expect("observations")
                    .contains_key(&(base.session_id, id))
            );
            let Answer::Read(Err(error)) = work.await else {
                panic!("the fixture returns the supplied refusal");
            };
            assert_eq!(error.code, ErrorCode::ShuttingDown);
            assert!(daemon.observations.lock().expect("observations").is_empty());
        }
    }

    #[tokio::test]
    async fn both_db_prune_modes_reach_handoff_when_disk_floor_refuses_task_create() {
        const DRY_RUN: &[u8] =
            br#"{"id":4,"req":{"op":"db.prune","args":{"dry_run":true,"older_than":180}}}"#;
        const APPLY: &[u8] =
            br#"{"id":5,"req":{"op":"db.prune","args":{"dry_run":false,"older_than":400}}}"#;

        let root = tempfile::tempdir().expect("a new invented project");
        let project = root.path().to_str().expect("the fixture path is UTF-8");
        let host = Arc::new(Refusing::below_disk_floor(root.path()));
        let owner = owner_of(project);
        let daemon = daemon_over(project, owner.clone(), &host);
        let base = connection(CallerKind::Cli, SessionMode::Normal);
        let handoffs = Mutex::new(Vec::new());
        let mut requests = bind(&base, &daemon).expect("bind the fixture owner");

        let create = frame("task.create", r#"{"title":"invented work"}"#);
        let refused = terminal(requests.accept(create).await);
        assert_eq!(refused["err"]["code"], "quota_exceeded", "{refused}");
        assert_eq!(refused["err"]["execution"], "not_executed", "{refused}");

        // Record the typed handoff and keep the original route to the runtime.
        let run_db = std::mem::replace(
            &mut requests.run_db,
            Box::new(|_, _, _| unreachable!("the recorder replaces this handoff")),
        );
        requests.run_db = Box::new({
            let handoffs = &handoffs;
            move |caller, frame, context| {
                assert_eq!(caller, owner);
                assert_eq!(context.request_id, Some(frame.id()));
                assert_eq!(context.class, OpClass::Destructive);
                let DbFrame::Prune(prune) = &frame else {
                    panic!("expected a prune handoff");
                };
                let DbPruneRequest::Prune(args) = prune.req;
                handoffs.lock().expect("record prune arguments").push(args);
                run_db(caller, frame, context)
            }
        });

        let dry_run = requests.accept_db(typed(DRY_RUN)).await;
        let apply = requests.accept_db(typed(APPLY)).await;
        for (answer, dry_run) in [(dry_run, true), (apply, false)] {
            let Answer::Read(Err(error)) = answer else {
                panic!("the test runtime stops prune at the handoff");
            };
            assert_eq!(error.code, ErrorCode::ShuttingDown, "dry_run={dry_run}");
            assert_eq!(error.execution, Execution::NotExecuted, "dry_run={dry_run}");
        }
        drop(requests);
        assert_eq!(
            handoffs.into_inner().expect("recorded prune arguments"),
            [
                DbPruneArgs {
                    dry_run: true,
                    older_than: Some(180),
                },
                DbPruneArgs {
                    dry_run: false,
                    older_than: Some(400),
                },
            ]
        );
        assert_eq!(
            host.calls()
                .into_iter()
                .filter(|call| *call == "begin_event_prune")
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn db_handoff_refuses_foreign_principals_and_readonly_prune_before_work() {
        let runtime = Arc::new(Refusing::default());
        let normal = connection(CallerKind::Cli, SessionMode::Normal);
        let readonly = connection(CallerKind::Cli, SessionMode::ReadOnly);
        let other_kind = connection(CallerKind::Agent, SessionMode::Normal);
        let mut same_project_worker = worker();
        same_project_worker.project = PROJECT.into();
        let mut same_project_task = task();
        same_project_task.project = PROJECT.into();
        for (base, caller, lines) in [
            (&normal, owner_of("other-project"), READS.as_slice()),
            (&normal, same_project_worker, READS.as_slice()),
            (&normal, same_project_task, READS.as_slice()),
            (&other_kind, owner_of(PROJECT), READS.as_slice()),
            (&readonly, owner_of(PROJECT), &[READS[3], PRUNE]),
        ] {
            let daemon = daemon_over(PROJECT, caller, &runtime);
            let mut requests = bind(base, &daemon).expect("build the fixture connection");
            requests.run_db =
                Box::new(|_, _, _| panic!("a refused request cannot reach the engine"));
            for line in lines {
                let Answer::Read(Err(error)) = requests.accept_db(typed(line)).await else {
                    panic!("the request must be refused");
                };
                assert_eq!(error.code, ErrorCode::NotPermitted);
                assert_eq!(error.execution, Execution::NotExecuted);
            }
        }
    }

    #[tokio::test]
    async fn each_db_read_reports_not_executed_when_the_runtime_stops() {
        let runtime = Arc::new(Refusing::default());
        let daemon = daemon_over(PROJECT, owner_of(PROJECT), &runtime);
        let base = connection(CallerKind::Cli, SessionMode::Normal);
        let mut requests = bind(&base, &daemon).expect("bind the fixture owner");
        for line in READS.into_iter().chain([PRUNE]) {
            let Answer::Read(Err(error)) = requests.accept_db(typed(line)).await else {
                panic!("the stopped runtime must fail without a result");
            };
            assert_eq!(error.code, ErrorCode::ShuttingDown);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
    }

    enum StorageFailure {
        Status,
        Verify,
        Query,
        PruneSelection,
    }

    #[tokio::test]
    async fn joined_db_status_reports_storage_failure_as_not_executed() {
        exercise_storage_failure(StorageFailure::Status).await;
    }

    #[tokio::test]
    async fn joined_db_verify_reports_inner_worker_loss_as_not_executed() {
        exercise_storage_failure(StorageFailure::Verify).await;
    }

    #[tokio::test]
    async fn joined_db_query_reports_inner_worker_loss_as_not_executed() {
        exercise_storage_failure(StorageFailure::Query).await;
    }

    #[tokio::test]
    async fn joined_db_prune_reports_failed_selection_with_mode_specific_certainty() {
        exercise_storage_failure(StorageFailure::PruneSelection).await;
    }

    async fn exercise_storage_failure(failure: StorageFailure) {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().expect("a fresh invented DB router project");
        let path = root.path();
        std::fs::create_dir(path.join(".orchestry")).expect("create the synthetic project marker");
        let image = path.join("fake-agent");
        std::fs::write(&image, b"#!/bin/sh\nexit 127\n").expect("write the unused fake agent");
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
            .expect("make the unused fake agent executable");
        let data = Arc::new(
            DataDir::acquire(
                &path.join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "invented".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("hold the invented data directory"),
        );
        let caller = owner_of(PROJECT);
        let store = Arc::new(
            SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
                .expect("open invented SQLite storage"),
        );
        store
            .saved_dispatch(caller.clone())
            .expect("get the saved state capability")
            .save(false)
            .await
            .expect("save dispatch off for this project");

        let daemon = daemon_over(PROJECT, caller, &Arc::new(Refusing::default()));
        let (base, channel) = super::super::tests::joined_session();
        let mut requests = bind(&base, &daemon).expect("bind the fixture owner");
        // Feed the already-admitted wire route with genuine storage errors. The
        // reachability guard reserves construction of the joined owner elsewhere.
        let storage = Arc::clone(&store);
        let query_bytes = QueryBytes::new(MAX_RESULT_BYTES);
        let charged = query_bytes.clone();
        let lose_query_worker = AtomicBool::new(true);
        requests.run_db = Box::new(move |caller, frame, context| {
            let storage = Arc::clone(&storage);
            let lose_worker = matches!(frame, DbFrame::Query(_))
                && lose_query_worker.swap(false, Ordering::SeqCst);
            let charged = charged.clone();
            Box::pin(async move {
                Answer::Read(
                    storage_fault_reply(&storage, &charged, caller, frame, &context, lose_worker)
                        .await,
                )
            })
        });
        let (client, stream) = tokio::io::duplex(4096);
        let (read, write) = tokio::io::split(stream);
        let (answers, mut send) = tokio::io::split(client);
        let (_stop, drain) = watch::channel(false);
        let serving = channel.serve(
            FrameReader::new(BufReader::new(read)),
            write,
            drain,
            &mut requests,
        );
        let asking = async {
            let mut answers = BufReader::new(answers).lines();
            let mut ask = async |line: &[u8]| {
                send.write_all(line).await.expect("send the DB frame");
                send.write_all(b"\n").await.expect("terminate the frame");
                answers
                    .next_line()
                    .await
                    .expect("read the response")
                    .expect("one response")
            };
            let assert_message = |answer: String, request: &[u8], message, execution| {
                let reply: ErrFrame3 = serde_json::from_str(&answer).expect("a typed wire error");
                assert_eq!(reply.id, typed(request).id());
                assert_eq!(
                    reply.err,
                    ErrorBody::new(ErrorCode::General, message, execution)
                );
            };
            let assert_failure = |answer, request, execution| {
                assert_message(answer, request, "storage operation failed", execution);
            };

            let fault_writer = || {
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("open the synthetic fault writer")
            };
            match failure {
                StorageFailure::Status => {
                    fault_writer()
                        .execute(
                            "INSERT INTO daemon_config (key, value, revision)
                             VALUES ('generation', 'invalid', 1)",
                            [],
                        )
                        .expect("store a malformed generation");
                    let assert_damage = |answer, damage| {
                        let message = if cfg!(target_os = "linux") {
                            damage
                        } else {
                            "storage operation failed"
                        };
                        assert_message(answer, READS[0], message, Execution::NotExecuted);
                    };
                    assert_damage(ask(READS[0]).await, "damaged generation");
                    fault_writer()
                        .execute("DELETE FROM daemon_config WHERE key = 'generation'", [])
                        .expect("restore the invented generation state before Stop");

                    fault_writer()
                        .execute(
                            "INSERT INTO daemon_config (key, value, revision)
                             VALUES ('import-complete:v1:invented-db-router', 'invalid', 1)",
                            [],
                        )
                        .expect("store a malformed import record");
                    assert_damage(ask(READS[0]).await, "damaged import record");
                    fault_writer()
                        .execute(
                            "DELETE FROM daemon_config
                             WHERE key = 'import-complete:v1:invented-db-router'",
                            [],
                        )
                        .expect("restore the invented import state");

                    fault_writer()
                        .execute(
                            "INSERT INTO maintenance_jobs
                                (project_id, job, lineage, due_at, submission, step, pass_due, at)
                             VALUES ('invented-db-router', 'leases.expire',
                                     'zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz', 10001, 1, 'complete', NULL, 1)",
                            [],
                        )
                        .expect("store a malformed expiry row");
                    assert_damage(ask(READS[0]).await, "damaged lease expiry record");
                    fault_writer()
                        .execute_batch(
                            "UPDATE maintenance_jobs SET lineage='00000000000000000000000000000000';
                             INSERT INTO daemon_config (key, value, revision)
                             VALUES ('lineage', 'invalid', 1)
                             ON CONFLICT(key) DO UPDATE SET value=excluded.value;",
                        )
                        .expect("keep a valid expiry row and plant malformed persisted lineage");
                    assert_damage(ask(READS[0]).await, "damaged lease lineage");
                    fault_writer()
                        .execute_batch(
                            "DELETE FROM maintenance_jobs WHERE project_id='invented-db-router';
                             DELETE FROM daemon_config WHERE key='lineage';
                             ALTER TABLE daemon_config RENAME TO synthetic_daemon_config;",
                        )
                        .expect("force an ordinary SQLite statement error");
                    assert_failure(ask(READS[0]).await, READS[0], Execution::NotExecuted);
                    fault_writer()
                        .execute_batch(
                            "ALTER TABLE synthetic_daemon_config RENAME TO daemon_config",
                        )
                        .expect("restore the invented table before closing");
                }
                StorageFailure::Verify => {
                    store.before_next_verified_facts(|| {
                        panic!("invented loss of the verification worker")
                    });
                    assert_failure(ask(READS[1]).await, READS[1], Execution::NotExecuted);
                }
                StorageFailure::Query => {
                    assert_failure(ask(READS[2]).await, READS[2], Execution::NotExecuted);
                    let retry = ask(READS[2]).await;
                    assert!(serde_json::from_str::<OkFrame3>(&retry).is_ok(), "{retry}");
                }
                StorageFailure::PruneSelection => {
                    fault_writer()
                        .execute_batch("ALTER TABLE run_events RENAME TO synthetic_run_events")
                        .expect("remove the expected event table from the scan");
                    assert_failure(ask(READS[3]).await, READS[3], Execution::NotExecuted);
                    assert_failure(ask(PRUNE).await, PRUNE, Execution::Unknown);
                    fault_writer()
                        .execute_batch("ALTER TABLE synthetic_run_events RENAME TO run_events")
                        .expect("restore the synthetic event table before Stop");
                }
            }
            send.shutdown().await.expect("close the client");
        };
        tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(serving, asking)
        })
        .await
        .expect("the synthetic database reads finish");
        // A lost worker and a delivered result both gave their room back.
        released(&query_bytes, MAX_RESULT_BYTES).await;
        drop(requests);
        store.close().await.expect("close the synthetic storage");
    }

    async fn storage_fault_reply(
        storage: &SqliteStorage,
        query_bytes: &QueryBytes,
        caller: Caller,
        frame: DbFrame,
        context: &OpContext,
        lose_worker: bool,
    ) -> Result<ReadReply, ErrorBody> {
        let project = caller.project.clone();
        match frame {
            DbFrame::Status(_) => {
                let error = storage
                    .database_records(caller)
                    .await
                    .expect_err("the malformed records fail inside storage");
                let error = NativeReadError::Store(error);
                #[cfg(target_os = "linux")]
                let error = super::super::super::db_status::reply::report::status_error(error);
                #[cfg(not(target_os = "linux"))]
                let error = native_error(error);
                Err(error)
            }
            DbFrame::Verify(_) => {
                let error = storage
                    .verified_status(
                        caller,
                        &project,
                        VerifyOptions {
                            quick: true,
                            blobs: false,
                            deadline: Instant::now() + Duration::from_secs(30),
                            rows_per_walk: 1_000_000,
                        },
                    )
                    .await
                    .expect_err("the verification worker fails inside storage");
                Err(native_error(NativeReadError::Store(error)))
            }
            DbFrame::Query(frame) => {
                let DbQueryRequest::Query(args) = frame.req;
                query_reply(
                    query_bytes,
                    context,
                    DbQuery {
                        id: frame.id,
                        statement: args.statement.into_inner(),
                        limit: args.limit.map(RowLimit::get),
                    },
                    || 0,
                    |statement, limit, deadline, encoding| async move {
                        storage
                            .query(
                                caller,
                                &project,
                                statement,
                                limit,
                                deadline,
                                FaultingQuerySink {
                                    encoding,
                                    lose_worker,
                                },
                            )
                            .await
                            .map(|sink| sink.encoding)
                            .map_err(query_error)
                    },
                )
                .await
            }
            DbFrame::Prune(frame) => {
                let error = prune_events(
                    &DbPruneBinding::local_owner(context, &project),
                    &project,
                    context,
                    &frame,
                    std::future::pending(),
                    |_| {
                        storage
                            .begin_event_prune(caller)
                            .map_err(|error| NativeReadError::Store(error.into()))
                    },
                )
                .await
                .expect_err("the prune selection fails inside storage");
                Err(error)
            }
            DbFrame::Backup(_) | DbFrame::Export(_) => unreachable!("the fixture tests DB reads"),
        }
    }

    struct FaultingQuerySink {
        encoding: Encoding,
        lose_worker: bool,
    }

    impl QuerySink for FaultingQuerySink {
        type Error = QueryRefusal;

        fn columns(&mut self, names: &[&str]) -> Result<(), Self::Error> {
            assert!(
                !self.lose_worker,
                "invented loss of the SQLite query worker"
            );
            self.encoding.columns(names)
        }

        fn row(&mut self, values: &[QueryCell<'_>]) -> Result<(), Self::Error> {
            self.encoding.row(values)
        }
    }

    fn one_row(mut sink: Encoding) -> Result<Encoding, ErrorBody> {
        sink.columns(&["invented"])
            .expect("the invented column fits");
        sink.row(&[QueryCell::Integer(1)])
            .expect("the invented row fits");
        Ok(sink)
    }

    fn invented_query() -> DbQuery {
        DbQuery {
            id: typed(READS[2]).id(),
            statement: "SELECT 1".into(),
            limit: None,
        }
    }

    async fn ask(query_bytes: &QueryBytes) -> Result<ReadReply, ErrorBody> {
        let context = connection(CallerKind::Cli, SessionMode::Normal);
        query_reply(
            query_bytes,
            &context,
            invented_query(),
            || 0,
            |_, _, _, sink| std::future::ready(one_row(sink)),
        )
        .await
    }

    /// The bytes that the reply of [`one_row`] keeps.
    async fn one_row_bytes() -> usize {
        let query_bytes = QueryBytes::new(MAX_RESULT_BYTES);
        let _reply = ask(&query_bytes).await.expect("one query has room");
        MAX_RESULT_BYTES - query_bytes.available()
    }

    /// Wait for the budget to reach `available` again.
    async fn released(query_bytes: &QueryBytes, available: usize) {
        tokio::time::timeout(Duration::from_secs(30), async {
            while query_bytes.available() != available {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the result's bytes are given back");
    }

    fn assert_saturated(error: &ErrorBody) {
        assert_eq!(error.code, ErrorCode::Overloaded);
        assert_eq!(error.execution, Execution::NotExecuted);
    }

    #[tokio::test]
    async fn a_query_is_admitted_only_with_room_for_the_largest_result() {
        let short = QueryBytes::new(MAX_RESULT_BYTES - 1);
        let context = connection(CallerKind::Cli, SessionMode::Normal);
        let error = query_reply(
            &short,
            &context,
            invented_query(),
            || 0,
            |_, _, _, _| -> std::future::Ready<Result<Encoding, ErrorBody>> {
                panic!("a query without room must not run")
            },
        )
        .await
        .expect_err("one byte short of the largest result");
        assert_saturated(&error);
        assert_eq!(short.available(), MAX_RESULT_BYTES - 1);

        let kept = one_row_bytes().await;
        assert!(kept > 0 && kept < MAX_RESULT_BYTES, "{kept}");
        for (capacity, second_fits) in [
            (MAX_RESULT_BYTES + kept, true),
            (MAX_RESULT_BYTES + kept - 1, false),
        ] {
            let query_bytes = QueryBytes::new(capacity);
            let first = ask(&query_bytes).await.expect("the first query has room");
            assert_eq!(query_bytes.available(), capacity - kept);
            let second = ask(&query_bytes).await;
            match &second {
                Ok(_) => assert!(second_fits, "{capacity}"),
                Err(error) => {
                    assert!(!second_fits, "{capacity}: {error:?}");
                    assert_saturated(error);
                }
            }
            drop((first, second));
            assert_eq!(query_bytes.available(), capacity);
        }
    }

    #[tokio::test]
    async fn a_query_that_gives_no_reply_gives_its_room_back() {
        let query_bytes = QueryBytes::new(MAX_RESULT_BYTES);
        let context = connection(CallerKind::Cli, SessionMode::Normal);

        let failed = query_reply(
            &query_bytes,
            &context,
            invented_query(),
            || 0,
            |_, _, _, sink| {
                drop(sink);
                std::future::ready(Err(native_error(NativeReadError::Stopping)))
            },
        )
        .await
        .expect_err("the invented runtime is stopping");
        assert_eq!(failed.execution, Execution::NotExecuted);
        assert_eq!(query_bytes.available(), MAX_RESULT_BYTES);

        // A sink that was given no columns cannot be encoded.
        let error = query_reply(
            &query_bytes,
            &context,
            invented_query(),
            || 0,
            |_, _, _, sink| std::future::ready(Ok(sink)),
        )
        .await
        .expect_err("no result to encode");
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(query_bytes.available(), MAX_RESULT_BYTES);

        // Checks `NotExecuted` and net permit return; intermediate drop order
        // (`ok` before `charge`) is enforced explicitly in `query_reply`.
        let cancelled = Arc::clone(&context.cancelled);
        let error = query_reply(
            &query_bytes,
            &context,
            invented_query(),
            || 0,
            move |_, _, _, sink| {
                cancelled.store(true, Ordering::SeqCst);
                std::future::ready(one_row(sink))
            },
        )
        .await
        .expect_err("cancelled after the rows were made");
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(query_bytes.available(), MAX_RESULT_BYTES);
    }

    #[tokio::test]
    async fn a_dropped_request_keeps_the_room_until_its_job_lets_go_of_the_rows() {
        let query_bytes = QueryBytes::new(MAX_RESULT_BYTES);
        let context = connection(CallerKind::Cli, SessionMode::Normal);
        let job = Mutex::new(None);
        let mut request = Box::pin(query_reply(
            &query_bytes,
            &context,
            invented_query(),
            || 0,
            |_, _, _, sink| {
                *job.lock().expect("the job's rows") = Some(sink);
                std::future::pending()
            },
        ));
        let pending = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(request.as_mut().poll(cx).is_pending())
        })
        .await;
        assert!(pending, "the job has not answered");
        drop(request);
        assert_eq!(query_bytes.available(), 0);
        assert_saturated(&ask(&query_bytes).await.expect_err("the job holds the room"));
        drop(job.lock().expect("the job's rows").take());
        assert_eq!(query_bytes.available(), MAX_RESULT_BYTES);
    }

    #[tokio::test]
    async fn an_undelivered_result_holds_room_against_every_session_until_disconnect() {
        let kept = one_row_bytes().await;
        // Room for one result being made, and none beside one that is held.
        let query_bytes = QueryBytes::new(MAX_RESULT_BYTES);
        let daemon = daemon_over(PROJECT, owner_of(PROJECT), &Arc::new(Refusing::default()));
        let (first_base, first_channel) = super::super::tests::joined_session();
        let (second_base, second_channel) = super::super::tests::joined_session();
        let mut first = bind(&first_base, &daemon).expect("bind the first session");
        let mut second = bind(&second_base, &daemon).expect("bind the second session");
        for requests in [&mut first, &mut second] {
            let shared = query_bytes.clone();
            requests.run_db = Box::new(move |_, frame, context| {
                let shared = shared.clone();
                Box::pin(async move {
                    let id = frame.id();
                    Answer::Read(
                        query_reply(
                            &shared,
                            &context,
                            DbQuery {
                                id,
                                ..invented_query()
                            },
                            || 0,
                            |_, _, _, sink| std::future::ready(one_row(sink)),
                        )
                        .await,
                    )
                })
            });
        }

        let (mut first_send, read) = tokio::io::duplex(4096);
        // Too small for one reply line, and nothing reads it.
        let (write, first_unread) = tokio::io::duplex(4);
        let (_first_stop, drain) = watch::channel(false);
        let first_serving = first_channel.serve(
            FrameReader::new(BufReader::new(read)),
            write,
            drain,
            &mut first,
        );
        let (client, stream) = tokio::io::duplex(4096);
        let (read, write) = tokio::io::split(stream);
        let (answers, mut second_send) = tokio::io::split(client);
        let (_second_stop, drain) = watch::channel(false);
        let second_serving = second_channel.serve(
            FrameReader::new(BufReader::new(read)),
            write,
            drain,
            &mut second,
        );
        let asking = async {
            let mut answers = BufReader::new(answers).lines();
            first_send
                .write_all(READS[2])
                .await
                .expect("send the first query");
            first_send
                .write_all(b"\n")
                .await
                .expect("end the first query");
            released(&query_bytes, MAX_RESULT_BYTES - kept).await;

            let mut ask_second = async |line: &[u8]| {
                second_send
                    .write_all(line)
                    .await
                    .expect("send the second query");
                second_send
                    .write_all(b"\n")
                    .await
                    .expect("end the second query");
                let answer = answers
                    .next_line()
                    .await
                    .expect("read the response")
                    .expect("one response");
                serde_json::from_str::<serde_json::Value>(&answer).expect("a JSON response")
            };
            let refused = ask_second(READS[2]).await;
            assert_eq!(refused["id"], 3);
            assert_eq!(refused["err"]["code"], "overloaded", "{refused}");
            assert_eq!(refused["err"]["execution"], "not_executed", "{refused}");
            assert_eq!(query_bytes.available(), MAX_RESULT_BYTES - kept);

            drop((first_send, first_unread));
            released(&query_bytes, MAX_RESULT_BYTES).await;
            let answered =
                ask_second(br#"{"id":6,"req":{"op":"db.query","args":{"statement":"SELECT 1"}}}"#)
                    .await;
            assert_eq!(answered["id"], 6);
            assert!(answered.get("ok").is_some(), "{answered}");
            released(&query_bytes, MAX_RESULT_BYTES).await;
            second_send.shutdown().await.expect("close the client");
        };
        tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(first_serving, second_serving, asking)
        })
        .await
        .expect("both sessions end");
    }

    #[tokio::test]
    async fn a_lost_db_job_reports_unknown_only_for_real_prune() {
        let runtime = Arc::new(Refusing::default());
        let daemon = daemon_over(PROJECT, owner_of(PROJECT), &runtime);
        let (base, channel) = super::super::tests::joined_session();
        let mut requests = bind(&base, &daemon).expect("bind the fixture owner");
        requests.run_db = Box::new(|_, _, _| Box::pin(async { panic!("invented lost DB job") }));

        let (client, stream) = tokio::io::duplex(4096);
        let (read, write) = tokio::io::split(stream);
        let (answers, mut send) = tokio::io::split(client);
        let (_stop, drain) = watch::channel(false);
        let serving = channel.serve(
            FrameReader::new(BufReader::new(read)),
            write,
            drain,
            &mut requests,
        );
        let asking = async {
            let mut answers = BufReader::new(answers).lines();
            for line in READS.into_iter().chain([PRUNE]) {
                let frame = typed(line);
                send.write_all(line).await.expect("send the DB frame");
                send.write_all(b"\n").await.expect("terminate the frame");
                let answer = answers
                    .next_line()
                    .await
                    .expect("read the response")
                    .expect("one response");
                let reply: serde_json::Value =
                    serde_json::from_str(&answer).expect("a JSON response");
                assert_eq!(reply["id"], frame.id().0.get());
                let expected = if frame.is_read() {
                    "not_executed"
                } else {
                    "unknown"
                };
                assert_eq!(reply["err"]["execution"], expected);
            }
            send.shutdown().await.expect("close the client");
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(serving, asking)
        })
        .await
        .expect("lost work is answered before the timeout");
    }
}
