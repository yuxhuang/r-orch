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
use orch_engine::container::OperationBoundary;
use orch_infra::sqlite::QUERY_MAX_RUN;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::handshake::Session;
use orch_proto::ndjson::FrameReader;
use orch_proto::ops::{OpClass, Request};
use orch_proto::v3::db_prune::DbPruneRequest;
use orch_proto::v3::db_query::{DbQueryRequest, RowLimit};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::response::OkFrame3;
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::watch;

use super::super::db_prune::{DbPruneBinding, reply::prune_execution};
use super::super::db_query::reply::{DbQuery, reply_with};
use super::super::db_status::DbStatusBinding;
use super::super::db_verify::DbVerifyBinding;
use super::super::joined_changes::database::prune_events;
use super::super::joined_changes::staging::StagingChanges;
use super::super::joined_reads::native_error;
use super::super::session::{Authenticated, Served, enter};
use super::super::{DaemonOperation, Subject};
use super::{Call, Connection, Host, Reply, Route, Runtime, route};
use crate::hub::Hub;
use crate::ops::read_reply::ReadReply;
use crate::ops::{Observations, OpContext};
use crate::session::joined::{self, Answer, Work, joined_db::DbFrame};
use crate::session::{Peer, request_context};

/// How often a running doctor looks whether it was called off.
const CALLED_OFF_POLL: Duration = Duration::from_millis(20);

/// The daemon's own side of one connection.
pub(in crate::ops::authorization) struct Daemon<R, H> {
    /// The project the runtime serves, never one a request names.
    pub(in crate::ops::authorization) project: String,
    /// Who the daemon authenticated. No request can change it.
    pub(in crate::ops::authorization) caller: Caller,
    pub(in crate::ops::authorization) runtime: Arc<R>,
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
    let mut requests = bind(&base, daemon)?;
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
        Box::pin(async move {
            let served = Served {
                project: &project,
                lease: None,
                now_ms,
            };
            let call = Call::detached(&authenticated, served, &boundary, frame, context);
            match call.run(&*runtime, &*host).await {
                Ok(Reply::Read(reply)) => Answer::Read(Ok(reply)),
                Ok(Reply::Change(line)) => Answer::Change(line),
                Err(error) => Answer::Read(Err(error)),
            }
        })
    };
    let run_db = move |caller, frame, context: OpContext| -> Work {
        let runtime = Arc::clone(&daemon.runtime);
        let boundary = Arc::clone(&daemon.boundary);
        let cancelled = Arc::clone(&context.cancelled);
        Box::pin(async move {
            Answer::Read(
                run_database(
                    &*runtime,
                    caller,
                    &context,
                    frame,
                    called_off(cancelled),
                    || boundary.current_commit_seq(),
                )
                .await,
            )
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

impl joined::Requests for Requests<'_> {
    fn accept_db(&mut self, frame: DbFrame) -> Work {
        let id = frame.id();
        let (operation, class) = match frame {
            DbFrame::Status(_) => (DaemonOperation::ReadDbStatus, OpClass::Read),
            DbFrame::Verify(_) => (DaemonOperation::ReadDbVerify, OpClass::Read),
            DbFrame::Query(_) => (DaemonOperation::ReadDbQuery, OpClass::Read),
            DbFrame::Prune(_) => (DaemonOperation::PruneEvents, OpClass::Destructive),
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
            Err(error) => return Box::pin(std::future::ready(Answer::Read(Err(error)))),
        };
        let observed = Observed::register(
            Arc::clone(self.observations),
            (context.session_id, id),
            Arc::clone(&context.cancelled),
        );
        let work = (self.run_db)(caller, frame, context);
        Box::pin(async move {
            let _observed = observed;
            work.await
        })
    }

    fn accept(&mut self, frame: RequestFrame3) -> Work {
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
        let context = request_context(self.base, frame.id, &frame.req, None);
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

    fn retire(&mut self) {
        // The controls mark every request of the session first, so that none
        // of them stages input after its entries are removed.
        self.connection.controls.retire();
        self.staging.remove_session(self.base.session_id);
    }
}

/// The caller here was admitted from the connection's own record. The older
/// reply bindings still provide their closed codecs and limits. Their
/// synthetic caller is never passed to the joined runtime.
async fn run_database(
    runtime: &impl Runtime,
    caller: Caller,
    connection: &OpContext,
    frame: DbFrame,
    cancelled: impl Future<Output = ()>,
    commit_seq: impl Fn() -> u64,
) -> Result<ReadReply, ErrorBody> {
    let project = caller.project.as_str();
    let read = frame.is_read();
    let name = frame.name();
    if read && connection.is_cancelled() {
        return Err(cancelled_read());
    }
    let ok = match frame {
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
            reply_with(
                DbQuery {
                    id: frame.id,
                    statement: args.statement.into_inner(),
                    limit: args.limit.map(RowLimit::get),
                },
                Instant::now() + QUERY_MAX_RUN,
                commit_seq,
                |statement, limit, deadline, sink| {
                    runtime.query_database(caller, statement, limit, deadline, sink)
                },
            )
            .await?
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
    ReadReply::new(ok, || name.into())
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
mod database_tests {
    use orch_proto::handshake::{CallerKind, SessionMode};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    use super::super::tests::{Refusing, daemon_over, owner_of};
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
