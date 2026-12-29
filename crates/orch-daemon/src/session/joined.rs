//! The request loop of one joined-runtime connection, **inactive** until
//! activation (plan T24). It takes a connection that has passed the peer check
//! and the handshake, and reads protocol 3 frames. Framing, the output budget,
//! the request caps and the teardown are those of the file path in the parent;
//! what a request does is left to [`Requests`].

use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{RequestId, limits};
use orch_proto::handshake::Session;
use orch_proto::ndjson::FrameReader;
use orch_proto::ops::results::SubscribeAck;
use orch_proto::ops::{OpClass, Request};
use orch_proto::v3::request::{RequestError, RequestFrame3};
use orch_proto::v3::response::ErrFrame3;
use tokio::io::{AsyncRead, AsyncWrite, BufReader};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

use super::{
    DRAIN_TIMEOUT, Outbox, Peer, Queued, codec_category, lock, read_loop, until_set, write_loop,
};
use crate::hub::EventOutput;
use crate::ops::OpContext;
use crate::ops::protocol3::ReadReply;

/// What one request is answered with.
pub(crate) enum Answer {
    /// A read's or a control's reply, or the refusal of one.
    Read(Result<ReadReply, ErrorBody>),
    /// The terminal line of a change.
    Change(Vec<u8>),
}

pub(crate) type Work = Pin<Box<dyn Future<Output = Answer> + Send>>;

/// The requests of one connection.
pub(crate) trait Requests {
    /// Called in frame order. A session control has taken effect, and any other
    /// request's cancellation flag is registered, before this returns.
    fn accept(&mut self, frame: RequestFrame3) -> Work;

    /// The connection is lost or the daemon is stopping: cancel what only
    /// observes and take no more. Accepted writes go on.
    fn retire(&mut self);
}

/// The output side of one connection.
pub(crate) struct Channel {
    outbox: Outbox,
    queued: mpsc::Receiver<Queued>,
    events: Arc<EventOutput>,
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
        },
    )
}

impl Channel {
    /// Serve requests until the peer is gone, breaks the protocol, or `drain`
    /// is set. Requests still unanswered after the drain bound are detached:
    /// accepted work belongs to the runtime.
    pub(crate) async fn serve<R, W>(
        self,
        reader: FrameReader<BufReader<R>>,
        write: W,
        mut drain: watch::Receiver<bool>,
        requests: &mut impl Requests,
    ) where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let Channel {
            outbox,
            queued,
            events,
        } = self;
        let mut event_closed = events.closed();
        let writer = tokio::spawn(write_loop(write, queued, Arc::clone(&events)));
        let (lines, mut incoming) = mpsc::channel(1);
        let reading = tokio::spawn(read_loop(reader, lines));

        let outstanding: Arc<Mutex<HashSet<RequestId>>> = Arc::default();
        let mut inflight = JoinSet::new();
        loop {
            let next = tokio::select! {
                biased;
                () = until_set(&mut drain) => break,
                () = outbox.queue.closed() => break,
                () = until_set(&mut event_closed) => break,
                next = incoming.recv() => next,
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
            let frame = match RequestFrame3::decode(&line) {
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
                    if !outbox.frame(&ErrFrame3 { id, err }).await {
                        break;
                    }
                    continue;
                }
            };
            let id = frame.id;
            if !lock(&outstanding).insert(id) {
                tracing::debug!(id = id.0.get(), "duplicate request id; closing session");
                break;
            }
            let cap = if matches!(frame.req, Request::RequestCancel(_)) {
                2 * limits::MAX_INFLIGHT_PER_SESSION
            } else {
                limits::MAX_INFLIGHT_PER_SESSION
            };
            if inflight.len() >= cap {
                lock(&outstanding).remove(&id);
                let err = ErrorBody::new(
                    ErrorCode::Overloaded,
                    "too many requests in flight on this connection",
                    Execution::NotExecuted,
                );
                if !outbox.frame(&ErrFrame3 { id, err }).await {
                    break;
                }
                continue;
            }
            let subscribes = matches!(frame.req, Request::Subscribe(_));
            let reads = frame.req.class() == OpClass::Read;
            // Its own task, so that a request that is lost is still answered.
            let work = tokio::spawn(requests.accept(frame));
            inflight.spawn(answer(
                outbox.clone(),
                Arc::clone(&outstanding),
                id,
                work,
                reads,
                subscribes,
            ));
        }
        reading.abort();
        let _ = reading.await;
        events.begin_drain();
        requests.retire();
        finish(events, inflight, outbox, writer).await;
    }
}

async fn finish(
    events: Arc<EventOutput>,
    mut inflight: JoinSet<()>,
    outbox: Outbox,
    mut writer: JoinHandle<()>,
) {
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, async {
        while inflight.join_next().await.is_some() {}
    })
    .await;
    inflight.detach_all();
    drop(outbox);
    if tokio::time::timeout(DRAIN_TIMEOUT, &mut writer)
        .await
        .is_err()
    {
        writer.abort();
        let _ = writer.await;
    }
    events.close();
}

/// Wait for one request and send what it is answered with. A request whose task
/// was lost is answered too: a read ran nothing, and whether anything else did
/// is unknown.
async fn answer(
    outbox: Outbox,
    outstanding: Arc<Mutex<HashSet<RequestId>>>,
    id: RequestId,
    work: JoinHandle<Answer>,
    reads: bool,
    subscribes: bool,
) {
    let sent = match work.await {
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
