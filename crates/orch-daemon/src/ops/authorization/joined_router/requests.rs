//! One authenticated connection's requests, from the joined request loop into
//! the router. Entry composition (plan T24) has to supply [`Daemon`]: the
//! record it made for the connection's caller, a runtime over the weak request
//! handle ([`super::runtime`]), its own [`Host`], and the hub, registry and
//! boundary that the daemon's connections share.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::store::Caller;
use orch_engine::container::OperationBoundary;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::handshake::Session;
use orch_proto::ndjson::FrameReader;
use orch_proto::ops::Request;
use orch_proto::v3::request::RequestFrame3;
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::watch;

use super::super::joined_changes::staging::StagingChanges;
use super::super::session::{Authenticated, Served};
use super::{Call, Connection, Host, Reply, Route, Runtime, route};
use crate::hub::Hub;
use crate::ops::{Observations, OpContext};
use crate::session::joined::{self, Answer, Work};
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
    Ok(Requests {
        base,
        connection,
        project: &daemon.project,
        boundary: &daemon.boundary,
        clock: &daemon.clock,
        observations: &daemon.observations,
        staging: daemon.host.staging(),
        run: Box::new(run),
    })
}

impl joined::Requests for Requests<'_> {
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
