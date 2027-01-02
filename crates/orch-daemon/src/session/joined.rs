//! The request loop of one joined-runtime connection, **inactive** until
//! activation (plan T24). It takes a connection that has passed the peer check
//! and the handshake, and reads protocol 3 frames. Framing, the output budget,
//! the request caps and the teardown are those of the file path in the parent;
//! what a request does is left to [`Requests`].

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{Part, PartFrame, RequestId, limits};
use orch_proto::handshake::Session;
use orch_proto::ndjson::{CodecError, FrameReader};
use orch_proto::ops::results::SubscribeAck;
use orch_proto::ops::{OpClass, Request};
use orch_proto::v3::metrics_get::{self, MetricsGetFrame};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use orch_proto::v3::response::ErrFrame3;
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use super::{
    DRAIN_TIMEOUT, Outbox, Peer, Queued, codec_category, lock, read_loop, until_set, write_loop,
};
use crate::composition::WIRE_BOUND;
use crate::hub::EventOutput;
use crate::ops::OpContext;
use crate::ops::protocol3::ReadReply;

#[path = "../ops/authorization/joined_db.rs"]
pub(crate) mod joined_db;
use joined_db::DbFrame;

/// How long a stopping connection with nothing left to answer waits for one
/// more request to refuse.
const REFUSAL_LINGER: Duration = Duration::from_secs(1);

/// What one request is answered with.
pub(crate) enum Answer {
    /// A read's or a control's reply, or the refusal of one.
    Read(Result<ReadReply, ErrorBody>),
    /// The terminal line of a change.
    Change(Vec<u8>),
}

pub(crate) type Work = Pin<Box<dyn Future<Output = Answer> + Send>>;

type MetricsHandler = Box<dyn Fn(MetricsGetFrame) -> Work + Send + Sync>;

/// A refusal on its way into the output: whether it got there.
type Refusal = Pin<Box<dyn Future<Output = bool> + Send>>;

/// The requests of one connection.
pub(crate) trait Requests {
    /// Called in frame order. A session control has taken effect, and any other
    /// request's cancellation flag is registered, before this returns.
    fn accept(&mut self, frame: RequestFrame3) -> Work;

    /// Called in frame order for a streaming request whose parts travel over
    /// the connection before its terminal reply.
    fn accept_with_parts(&mut self, frame: RequestFrame3, _parts: mpsc::Sender<Part>) -> Work {
        self.accept(frame)
    }

    /// A front without the database capabilities refuses before admission.
    fn accept_db(&mut self, _frame: DbFrame) -> Work {
        Box::pin(std::future::ready(Answer::Read(Err(ErrorBody::new(
            ErrorCode::General,
            "database operations are unavailable",
            Execution::NotExecuted,
        )))))
    }

    /// The connection is lost or the daemon is stopping: cancel what only
    /// observes and take no more. Accepted writes go on.
    fn retire(&mut self);
}

/// The output side of one connection.
pub(crate) struct Channel {
    outbox: Outbox,
    queued: mpsc::Receiver<Queued>,
    events: Arc<EventOutput>,
    metrics: Option<MetricsHandler>,
}

/// The daemon's context for a connection of `session`, and its output.
pub(crate) fn open(session: Session, peer: Peer) -> (OpContext, Channel) {
    let (queue, queued) = mpsc::channel(64);
    let outbox = Outbox {
        queue,
        budget: Arc::new(Semaphore::new(limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION)),
    };
    let events = EventOutput::new(Arc::clone(&outbox.budget));
    let mut base = OpContext::new(session);
    base.peer_pid = peer.pid;
    base.event_output = Some(Arc::clone(&events));
    (
        base,
        Channel {
            outbox,
            queued,
            events,
            metrics: None,
        },
    )
}

impl Channel {
    /// Bind the inactive metrics route with the joined front's tick and WAL suppliers.
    pub(crate) fn with_metrics(
        mut self,
        handler: impl Fn(MetricsGetFrame) -> Work + Send + Sync + 'static,
    ) -> Self {
        self.metrics = Some(Box::new(handler));
        self
    }

    #[cfg(test)]
    pub(crate) fn output_capacity_probe(&self) -> impl Fn() -> Option<(usize, usize)> + use<> {
        let queue = self.outbox.queue.downgrade();
        move || {
            queue
                .upgrade()
                .map(|queue| (queue.capacity(), queue.max_capacity()))
        }
    }

    /// Serve requests until the peer is gone or breaks the protocol. Once
    /// `drain` is set, admission is closed: further requests are refused as
    /// `shutting_down`, and the connection ends when nothing is left to answer
    /// or refuse. One deadline, set when the drain is seen, bounds all of that
    /// and the writing of it: a peer that does not read cannot extend it. A
    /// connection that asked for `daemon.stop` can wait for the outcome past
    /// the ordinary drain. In composition, the intake applies the absolute
    /// deadline from the shared stop latch to the entire socket.
    /// Requests still unanswered then are detached: accepted work belongs to
    /// the runtime.
    ///
    /// Dropping this future closes the connection.
    pub(crate) async fn serve<R, W>(
        self,
        reader: FrameReader<BufReader<R>>,
        write: W,
        drain: watch::Receiver<bool>,
        requests: &mut impl Requests,
    ) where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let Channel {
            outbox,
            queued,
            events,
            metrics,
        } = self;
        // The connection owns both I/O futures. Cancelling the connection
        // drops its socket immediately, even while a write is backpressured.
        let (writer_ended, written) = oneshot::channel();
        let output = Arc::clone(&events);
        let writing = async {
            write_loop(write, queued, output).await;
            let _ = writer_ended.send(());
            std::future::pending::<()>().await;
        };
        let (lines, incoming) = mpsc::channel(1);
        let reading = async {
            read_loop(reader, lines).await;
            std::future::pending::<()>().await;
        };
        let serving =
            Self::serve_requests(outbox, events, incoming, drain, requests, written, metrics);
        tokio::select! {
            () = serving => {}
            () = writing => {}
            () = reading => {}
        }
    }

    async fn serve_requests(
        outbox: Outbox,
        events: Arc<EventOutput>,
        mut incoming: mpsc::Receiver<Result<Option<Vec<u8>>, CodecError>>,
        mut drain: watch::Receiver<bool>,
        requests: &mut impl Requests,
        written: oneshot::Receiver<()>,
        metrics: Option<MetricsHandler>,
    ) {
        let mut event_closed = events.closed();
        let outstanding: Arc<Mutex<HashSet<RequestId>>> = Arc::default();
        let mut inflight = JoinSet::new();
        // Set once admission has closed: the drain bound of this connection.
        let mut closing: Option<Instant> = None;
        let mut bound = DRAIN_TIMEOUT;
        // Held here rather than awaited where it is made, so that the drain and
        // its bound are still watched while the output has no room. No further
        // frame is read until it is queued.
        let mut refusal: Option<Refusal> = None;
        loop {
            let next = tokio::select! {
                biased;
                () = until_set(&mut drain), if closing.is_none() => {
                    closing = Some(Instant::now() + bound);
                    events.begin_drain();
                    requests.retire();
                    continue;
                }
                () = outbox.queue.closed() => break,
                () = until_set(&mut event_closed) => break,
                () = tokio::time::sleep_until(closing.unwrap_or_else(Instant::now)),
                    if closing.is_some() => break,
                sent = queued_refusal(&mut refusal), if refusal.is_some() => {
                    refusal = None;
                    if !sent {
                        break;
                    }
                    continue;
                }
                next = incoming.recv(), if refusal.is_none() => next,
                Some(_) = inflight.join_next(), if closing.is_some() => continue,
                () = tokio::time::sleep(REFUSAL_LINGER),
                    if closing.is_some() && inflight.is_empty() && refusal.is_none() => break,
            };
            while inflight.try_join_next().is_some() {}
            let line = match next {
                None | Some(Ok(None)) => break,
                Some(Err(error)) => {
                    tracing::debug!(error = %codec_category(&error), "frame rejected; closing session");
                    break;
                }
                Some(Ok(Some(line))) => line,
            };
            let frame = match decode(&line) {
                Ok(frame) => frame,
                Err(error) => {
                    let Some(id) = refused_id(&line, &error) else {
                        tracing::debug!("unattributable frame; closing session");
                        break;
                    };
                    if lock(&outstanding).contains(&id) {
                        tracing::debug!(id = id.0.get(), "duplicate request id; closing session");
                        break;
                    }
                    // The decoder's texts are fixed: none echoes the sender.
                    let err = ErrorBody::new(
                        ErrorCode::InvalidArguments,
                        &format!("invalid request: {error}"),
                        Execution::NotExecuted,
                    );
                    tracing::debug!(id = id.0.get(), code = ?err.code, "request rejected before decode");
                    refusal = Some(refuse(&outbox, id, err));
                    continue;
                }
            };
            let started = Instant::now();
            let (id, op, reads, subscribes, cap) = match &frame {
                Frame::Catalogue(frame) => (
                    frame.id,
                    frame.req.name(),
                    frame.req.class() == OpClass::Read,
                    matches!(frame.req, Request::Subscribe(_)),
                    if matches!(frame.req, Request::RequestCancel(_)) {
                        2 * limits::MAX_INFLIGHT_PER_SESSION
                    } else {
                        limits::MAX_INFLIGHT_PER_SESSION
                    },
                ),
                Frame::Database(frame) => (
                    frame.id(),
                    frame.name(),
                    frame.is_read(),
                    false,
                    limits::MAX_INFLIGHT_PER_SESSION,
                ),
                Frame::Metrics(frame) => (
                    frame.id,
                    metrics_get::OP,
                    true,
                    false,
                    limits::MAX_INFLIGHT_PER_SESSION,
                ),
            };
            if !lock(&outstanding).insert(id) {
                tracing::debug!(id = id.0.get(), "duplicate request id; closing session");
                break;
            }
            let refused = if closing.is_some() {
                Some((ErrorCode::ShuttingDown, "daemon is stopping"))
            } else if inflight.len() >= cap {
                Some((
                    ErrorCode::Overloaded,
                    "too many requests in flight on this connection",
                ))
            } else {
                None
            };
            if let Some((code, message)) = refused {
                lock(&outstanding).remove(&id);
                let err = ErrorBody::new(code, message, Execution::NotExecuted);
                log_end(op, id, Some((code, err.execution)), started);
                refusal = Some(refuse(&outbox, id, err));
                continue;
            }
            if matches!(&frame, Frame::Catalogue(frame) if matches!(frame.req, Request::DaemonStop(_)))
            {
                bound = WIRE_BOUND;
            }
            // Its own task, so that a request that is lost is still answered.
            let (work, parts) = match frame {
                Frame::Catalogue(frame)
                    if matches!(
                        frame.req,
                        Request::LogsFollow(_)
                            | Request::DispatchRunTask(_)
                            | Request::DispatchRunAll(_)
                    ) =>
                {
                    let (parts_tx, parts_rx) = mpsc::channel(16);
                    (
                        tokio::spawn(requests.accept_with_parts(frame, parts_tx)),
                        Some(parts_rx),
                    )
                }
                Frame::Catalogue(frame) => (tokio::spawn(requests.accept(frame)), None),
                Frame::Database(frame) => (tokio::spawn(requests.accept_db(frame)), None),
                Frame::Metrics(frame) => {
                    let work = match &metrics {
                        Some(handler) => handler(frame),
                        None => Box::pin(std::future::ready(Answer::Read(Err(ErrorBody::new(
                            ErrorCode::General,
                            "metrics are unavailable",
                            Execution::NotExecuted,
                        ))))),
                    };
                    (tokio::spawn(work), None)
                }
            };
            let asked = Asked {
                id,
                op,
                started,
                reads,
                subscribes,
            };
            inflight.spawn(answer(
                outbox.clone(),
                Arc::clone(&outstanding),
                asked,
                work,
                parts,
            ));
        }
        // It holds the output open.
        drop(refusal);
        events.begin_drain();
        requests.retire();
        finish(&events, inflight, outbox, written, (closing, bound), drain).await;
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "keep catalogue requests inline as before; only one decoded frame is held"
)]
enum Frame {
    Catalogue(RequestFrame3),
    Database(DbFrame),
    Metrics(MetricsGetFrame),
}

fn decode(line: &[u8]) -> Result<Frame, RequestError> {
    match RequestFrame3::decode(line) {
        Ok(frame) => Ok(Frame::Catalogue(frame)),
        // The standalone operations use the same envelope. Try their typed
        // decoders only after the catalogue decoder checks the frame limits.
        Err(RequestError::Arguments) => match DbFrame::decode(line) {
            Some(result) => result.map(Frame::Database),
            None => MetricsGetFrame::decode(line)
                .map(Frame::Metrics)
                .map_err(|_| RequestError::Arguments),
        },
        Err(error) => Err(error),
    }
}

/// Queue one refusal.
fn refuse(outbox: &Outbox, id: RequestId, err: ErrorBody) -> Refusal {
    let outbox = outbox.clone();
    Box::pin(async move { outbox.frame(&ErrFrame3 { id, err }).await })
}

async fn queued_refusal(refusal: &mut Option<Refusal>) -> bool {
    match refusal {
        Some(sending) => sending.await,
        None => std::future::pending().await,
    }
}

/// Resolve when the drain bound has passed: `closing`, or `bound` from a
/// drain that is only seen now.
async fn drain_bound(closing: Option<Instant>, bound: Duration, drain: &mut watch::Receiver<bool>) {
    let until = match closing {
        Some(until) => until,
        None => {
            until_set(drain).await;
            Instant::now() + bound
        }
    };
    tokio::time::sleep_until(until).await;
}

/// Deliver what accepted requests answer, then stop the writer. A connection
/// that ends on its own gives each step its own bound; the drain bound, once it
/// applies, cuts both.
async fn finish(
    events: &EventOutput,
    mut inflight: JoinSet<()>,
    outbox: Outbox,
    written: oneshot::Receiver<()>,
    (closing, bound): (Option<Instant>, Duration),
    mut drain: watch::Receiver<bool>,
) {
    let delivery = async {
        let _ = tokio::time::timeout(bound, async {
            while inflight.join_next().await.is_some() {}
        })
        .await;
        inflight.detach_all();
        drop(outbox);
        let _ = tokio::time::timeout(DRAIN_TIMEOUT, written).await;
    };
    tokio::select! {
        biased;
        () = delivery => {}
        () = drain_bound(closing, bound, &mut drain) => {}
    }
    inflight.detach_all();
    events.close();
}

/// What the loop keeps of a request to answer and log it.
struct Asked {
    id: RequestId,
    op: &'static str,
    started: Instant,
    reads: bool,
    subscribes: bool,
}

/// The one line for a request's end (R20): names and classes, never a frame,
/// an error text or a result.
fn log_end(op: &str, id: RequestId, refused: Option<(ErrorCode, Execution)>, started: Instant) {
    let elapsed_ms = started.elapsed().as_millis() as u64;
    match refused {
        None => tracing::debug!(op, id = id.0.get(), elapsed_ms, "ok"),
        Some((code, execution)) => {
            tracing::debug!(op, id = id.0.get(), code = ?code, execution = ?execution, elapsed_ms, "err");
        }
    }
}

/// The classes of a change's refusal, from its terminal line.
fn refused_change(line: &[u8]) -> Option<(ErrorCode, Execution)> {
    #[derive(serde::Deserialize)]
    struct Terminal {
        err: Option<Classes>,
    }
    #[derive(serde::Deserialize)]
    struct Classes {
        code: ErrorCode,
        execution: Execution,
    }
    let err = serde_json::from_slice::<Terminal>(line).ok()?.err?;
    Some((err.code, err.execution))
}

/// Forward live parts while a streaming request runs, then drain any parts
/// queued before it finished. Closing the output drops the receiver immediately
/// so the producer notices disconnect without waiting for a poll; an oversized
/// part is skipped while keeping its number used.
async fn forward_stream(
    outbox: &Outbox,
    id: RequestId,
    work: JoinHandle<Answer>,
    parts: Option<mpsc::Receiver<Part>>,
) -> Result<Answer, tokio::task::JoinError> {
    let Some(rx) = parts else {
        return work.await;
    };
    let mut rx = Some(rx);
    tokio::pin!(work);
    let outcome = loop {
        tokio::select! {
            biased;
            () = outbox.queue.closed(), if rx.is_some() => {
                rx = None;
            }
            part = recv_part(&mut rx), if rx.is_some() => match part {
                Some(part) => {
                    if !outbox.frame(&PartFrame { id, part }).await {
                        tracing::debug!(id = id.0.get(), "part not delivered");
                        if outbox.queue.is_closed() {
                            rx = None;
                        }
                    }
                }
                None => {
                    rx = None;
                }
            },
            outcome = &mut work => break outcome,
        }
    };
    if let Some(mut rx) = rx {
        rx.close();
        while let Ok(part) = rx.try_recv() {
            if !outbox.frame(&PartFrame { id, part }).await {
                tracing::debug!(id = id.0.get(), "part not delivered");
                if outbox.queue.is_closed() {
                    break;
                }
            }
        }
    }
    outcome
}

async fn recv_part(rx: &mut Option<mpsc::Receiver<Part>>) -> Option<Part> {
    match rx {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

/// Wait for one request and send what it is answered with. A request whose task
/// was lost is answered too: a read ran nothing, and whether anything else did
/// is unknown.
async fn answer(
    outbox: Outbox,
    outstanding: Arc<Mutex<HashSet<RequestId>>>,
    asked: Asked,
    work: JoinHandle<Answer>,
    parts: Option<mpsc::Receiver<Part>>,
) {
    let Asked {
        id,
        op,
        started,
        reads,
        subscribes,
    } = asked;
    let outcome = forward_stream(&outbox, id, work, parts).await;
    let refused = match &outcome {
        Ok(Answer::Change(line)) => refused_change(line),
        Ok(Answer::Read(reply)) => reply.as_ref().err().map(|e| (e.code, e.execution)),
        Err(_) => Some((
            ErrorCode::General,
            if reads {
                Execution::NotExecuted
            } else {
                Execution::Unknown
            },
        )),
    };
    log_end(op, id, refused, started);
    let sent = match outcome {
        Ok(Answer::Change(line)) => outbox.send(line).await,
        Ok(Answer::Read(Ok(reply))) if subscribes => acknowledge(&outbox, &reply).await,
        Ok(Answer::Read(reply)) => outbox.read_reply(id, reply).await,
        Err(_) => {
            let execution = if reads {
                Execution::NotExecuted
            } else {
                Execution::Unknown
            };
            let err = ErrorBody::new(
                ErrorCode::General,
                "the request ended without an answer",
                execution,
            );
            outbox.frame(&ErrFrame3 { id, err }).await
        }
    };
    if !sent {
        tracing::debug!(id = id.0.get(), "reply not delivered");
    }
    lock(&outstanding).remove(&id);
}

/// Send a subscription's acknowledgement. The writer starts its events only
/// after this line reached the peer.
async fn acknowledge(outbox: &Outbox, reply: &ReadReply) -> bool {
    #[derive(serde::Deserialize)]
    struct Acknowledged {
        ok: SubscribeAck,
    }
    for line in reply.lines() {
        let subscription = serde_json::from_slice::<Acknowledged>(&line)
            .ok()
            .map(|ack| ack.ok.subscription);
        if !outbox.send_with_activation(line, subscription).await {
            return false;
        }
    }
    true
}

/// The id of a refused frame that is otherwise an object with a nonzero `id`.
/// An oversized or too deeply nested frame is never probed.
fn refused_id(line: &[u8], error: &RequestError) -> Option<RequestId> {
    #[derive(serde::Deserialize)]
    struct IdOnly {
        id: RequestId,
    }
    if matches!(error, RequestError::TooLarge | RequestError::TooDeep) {
        return None;
    }
    serde_json::from_slice::<IdOnly>(line).ok().map(|f| f.id)
}

#[cfg(test)]
mod tests;
