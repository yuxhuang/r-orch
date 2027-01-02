//! The observation connection on either protocol: [`subscribe`] and
//! `unsubscribe`, and the pushes between them.
//!
//! An observation has its own connection, apart from the request lane, on both
//! protocols. The project alone picks the protocol ([`Protocol::of`]) and there
//! is no fallback. A file project is served by [`Client::into_subscription`],
//! unchanged. A SQLite project gets the same handle over protocol 3: the same
//! events, resync reasons, errors and bounds as [`crate::Subscription`]
//! documents. Only the framing of the requests and replies differs, and the
//! daemon pushes events in the same frames.

use super::Protocol;
use crate::protocol3::ordinary::retry_busy;
use crate::protocol3::{ServerFrame3, decode_server_frame, prepare_request_frame};
use crate::{
    Client, ClientConfig, ClientError, Project, Reader, Subscription, SubscriptionError,
    SubscriptionEvent, SubscriptionResyncReason, Transport, Writer, dial_project,
};
use orch_proto::bounded::Id;
use orch_proto::error::NoDaemonDetail;
use orch_proto::frame::{Event, EventBody, EventFrame, MAX_FRAME_BYTES, RequestId, limits};
use orch_proto::handshake::{self, Caller, Intent, SessionMode, Welcome};
use orch_proto::ndjson::{self, CodecError};
use orch_proto::ops::{
    Request,
    args::{SubscribeArgs, UnsubscribeArgs},
    results::SubscribeAck,
};
use orch_proto::v3::{
    PROTOCOL,
    config_definition::AgentLimitArgs,
    request::RequestFrame3,
    response::{ErrFrame3, OkFrame3},
};
use std::num::NonZeroU64;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::io::AsyncWriteExt as _;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::JoinHandle;

/// The request ids of an observation connection: it sends these two and no other.
const SUBSCRIBE_ID: RequestId = RequestId(NonZeroU64::MIN);
const UNSUBSCRIBE_ID: RequestId = RequestId(NonZeroU64::MIN.saturating_add(1));

/// One observation on the protocol its project is served on.
pub struct LaneSubscription(Lane);

enum Lane {
    V2(Box<Subscription>),
    V3(Box<Observation3>),
}

/// An observation opened on a protocol-2 [`Client`] the caller supplied.
impl From<Subscription> for LaneSubscription {
    fn from(subscription: Subscription) -> Self {
        Self(Lane::V2(Box::new(subscription)))
    }
}

/// Discover the project, dial a fresh connection and subscribe on it. Both
/// protocols retry only a busy daemon, within [`crate::BUSY_WAIT`].
pub async fn subscribe(
    config: &ClientConfig,
    args: SubscribeArgs,
) -> Result<LaneSubscription, ClientError> {
    let project = config.project()?;
    match Protocol::of(&project) {
        Protocol::V2 => Ok(Client::connect(config)
            .await?
            .into_subscription(args)
            .await?
            .into()),
        Protocol::V3 => {
            let (io, writer, welcome) = retry_busy(|| async {
                let (stream, pid) = dial_project(config, &project).await?;
                handshake3(&project, Box::new(stream), pid, &config.caller, config.mode).await
            })
            .await?;
            Observation3::open(project, io, writer, welcome, args).await
        }
    }
}

/// Harness seam, as [`Client::from_stream`]: the same decision over a stream
/// the caller has authenticated.
pub async fn from_stream(
    project: Project,
    stream: impl Transport + 'static,
    caller: Caller,
    mode: SessionMode,
    args: SubscribeArgs,
) -> Result<LaneSubscription, ClientError> {
    match Protocol::of(&project) {
        Protocol::V2 => Ok(Client::from_stream(project, stream, caller, mode)
            .await?
            .into_subscription(args)
            .await?
            .into()),
        Protocol::V3 => {
            let (io, writer, welcome) =
                handshake3(&project, Box::new(stream), None, &caller, mode).await?;
            Observation3::open(project, io, writer, welcome, args).await
        }
    }
}

async fn handshake3(
    project: &Project,
    stream: Box<dyn Transport>,
    pid: Option<u32>,
    caller: &Caller,
    mode: SessionMode,
) -> Result<(Reader, Writer, Welcome), ClientError> {
    Client::handshake_io(
        project,
        stream,
        pid,
        caller,
        mode,
        Intent::Session,
        PROTOCOL,
    )
    .await
}

impl LaneSubscription {
    pub fn protocol(&self) -> Protocol {
        match &self.0 {
            Lane::V2(_) => Protocol::V2,
            Lane::V3(_) => Protocol::V3,
        }
    }

    pub fn subscription(&self) -> u64 {
        match &self.0 {
            Lane::V2(inner) => inner.subscription(),
            Lane::V3(inner) => inner.subscription,
        }
    }

    pub fn instance(&self) -> &Id {
        match &self.0 {
            Lane::V2(inner) => inner.instance(),
            Lane::V3(inner) => &inner.instance,
        }
    }

    /// The subscribe terminal's `commit_seq`, independent of event sequence.
    pub fn baseline_commit_seq(&self) -> u64 {
        match &self.0 {
            Lane::V2(inner) => inner.baseline_commit_seq(),
            Lane::V3(inner) => inner.baseline_commit_seq,
        }
    }

    /// As [`Subscription::next`]: cancellation-safe, and a resync item ends
    /// the handle.
    pub async fn next(&mut self) -> Result<SubscriptionEvent, SubscriptionError> {
        match &mut self.0 {
            Lane::V2(inner) => inner.next().await,
            Lane::V3(inner) => inner.next().await,
        }
    }

    /// As [`Subscription::unsubscribe`]: discards events already in flight and
    /// waits for the acknowledgement.
    pub async fn unsubscribe(self) -> Result<(), SubscriptionError> {
        match self.0 {
            Lane::V2(inner) => inner.unsubscribe().await,
            Lane::V3(inner) => inner.unsubscribe().await,
        }
    }
}

/// What the daemon sends on an observation connection.
enum Inbound {
    Event(Box<Event>),
    Ok(OkFrame3),
    Err(ErrFrame3),
}

/// One bounded line. A result part belongs to nothing sent here.
fn decode(line: &[u8]) -> Result<Inbound, SubscriptionError> {
    match decode_server_frame(line) {
        Some(ServerFrame3::Ok(ok)) => Ok(Inbound::Ok(ok)),
        Some(ServerFrame3::Err(err)) => Ok(Inbound::Err(err)),
        Some(ServerFrame3::Event(_)) => ndjson::decode::<EventFrame>(line)
            .map(|frame| Inbound::Event(Box::new(frame.ev)))
            .map_err(|_| SubscriptionError::InvalidFrame),
        Some(ServerFrame3::Part(_)) | None => Err(SubscriptionError::InvalidFrame),
    }
}

async fn read_line(io: &mut Reader) -> Result<Vec<u8>, SubscriptionError> {
    io.read_line(MAX_FRAME_BYTES)
        .await
        .map_err(codec_error)?
        .ok_or(SubscriptionError::TransportClosed)
}

fn codec_error(error: CodecError) -> SubscriptionError {
    match error {
        CodecError::Io(_) | CodecError::WriteTimeout => SubscriptionError::TransportClosed,
        _ => SubscriptionError::InvalidFrame,
    }
}

async fn write_request(
    writer: &mut Writer,
    id: RequestId,
    req: Request,
) -> Result<(), SubscriptionError> {
    let mut frame = RequestFrame3 {
        id,
        key: None,
        req,
        expected_revision: None,
        page: None,
        agent_limit: AgentLimitArgs::default(),
    };
    // Neither operation takes a key, so only an oversized filter fails here.
    let bytes =
        prepare_request_frame(&mut frame, false).map_err(|_| SubscriptionError::InvalidFrame)?;
    let written = tokio::time::timeout(orch_proto::frame::WRITE_TIMEOUT, async {
        writer.write_all(&bytes).await?;
        writer.flush().await
    })
    .await;
    match written {
        Ok(Ok(())) => Ok(()),
        _ => Err(SubscriptionError::TransportClosed),
    }
}

/// A failure to subscribe, as [`Client::into_subscription`] reports it.
fn open_error(error: SubscriptionError, project: &Project) -> ClientError {
    match error {
        SubscriptionError::Remote(body) => ClientError::Remote(*body),
        SubscriptionError::TransportClosed => {
            project.failure(NoDaemonDetail::ConnectionLost).into()
        }
        SubscriptionError::CompletionTimeout => project.failure(NoDaemonDetail::Timeout).into(),
        _ => project.failure(NoDaemonDetail::HandshakeFailed).into(),
    }
}

type SharedWriter = Arc<Mutex<Option<Writer>>>;

struct Queued {
    frame: Inbound,
    _bytes: OwnedSemaphorePermit,
}

/// The protocol-3 handle. It holds what [`Subscription`] holds, under the same
/// bounds.
struct Observation3 {
    subscription: u64,
    instance: Id,
    baseline_commit_seq: u64,
    next_seq: u64,
    writer: SharedWriter,
    frames: mpsc::Receiver<Queued>,
    reader: JoinHandle<Result<(), SubscriptionError>>,
    overflow: Arc<AtomicBool>,
    ended: bool,
}

impl Observation3 {
    async fn open(
        project: Project,
        mut io: Reader,
        mut writer: Writer,
        welcome: Welcome,
        args: SubscribeArgs,
    ) -> Result<LaneSubscription, ClientError> {
        let (ack, baseline) = tokio::time::timeout(handshake::STOP_COMPLETION_TIMEOUT, async {
            write_request(&mut writer, SUBSCRIBE_ID, Request::Subscribe(args)).await?;
            match decode(&read_line(&mut io).await?) {
                Ok(Inbound::Ok(ok)) if ok.id == SUBSCRIBE_ID && !ok.replayed => {
                    let ack: SubscribeAck = ndjson::decode(ok.ok.get().as_bytes())
                        .map_err(|_| SubscriptionError::InvalidAck)?;
                    Ok((ack, ok.commit_seq))
                }
                Ok(Inbound::Err(err)) if err.id == SUBSCRIBE_ID => {
                    Err(SubscriptionError::Remote(Box::new(err.err)))
                }
                _ => Err(SubscriptionError::InvalidAck),
            }
        })
        .await
        .map_err(|_| project.failure(NoDaemonDetail::Timeout))?
        .map_err(|error| open_error(error, &project))?;
        let instance =
            Id::new(ack.instance).map_err(|_| project.failure(NoDaemonDetail::HandshakeFailed))?;
        if ack.seq != 0 || ack.subscription == 0 || instance != welcome.instance {
            return Err(project.failure(NoDaemonDetail::HandshakeFailed).into());
        }
        let (send, frames) = mpsc::channel(limits::MAX_QUEUED_EVENTS_PER_SUBSCRIPTION);
        let overflow = Arc::new(AtomicBool::new(false));
        let over = overflow.clone();
        let writer = Arc::new(Mutex::new(Some(writer)));
        let reader_writer = writer.clone();
        let reader = tokio::spawn(async move {
            let result = receive_frames(io, send, over).await;
            // Both halves must be dropped, or the daemon keeps the slot.
            reader_writer.lock().await.take();
            result
        });
        Ok(LaneSubscription(Lane::V3(Box::new(Self {
            subscription: ack.subscription,
            instance,
            baseline_commit_seq: baseline,
            next_seq: 1,
            writer,
            frames,
            reader,
            overflow,
            ended: false,
        }))))
    }

    async fn next(&mut self) -> Result<SubscriptionEvent, SubscriptionError> {
        if self.ended {
            return Err(SubscriptionError::Ended);
        }
        if self.overflow.load(Ordering::Acquire) {
            return Ok(self.resync(SubscriptionResyncReason::BufferOverflow));
        }
        let frame = self.receive().await?;
        if self.overflow.load(Ordering::Acquire) {
            return Ok(self.resync(SubscriptionResyncReason::BufferOverflow));
        }
        match frame {
            Inbound::Event(event) => self.event(*event),
            _ => {
                self.end();
                Err(SubscriptionError::InvalidFrame)
            }
        }
    }

    async fn unsubscribe(mut self) -> Result<(), SubscriptionError> {
        if self.ended {
            return Err(SubscriptionError::Ended);
        }
        let result = tokio::time::timeout(handshake::STOP_COMPLETION_TIMEOUT, async {
            {
                let mut guard = self.writer.lock().await;
                let writer = guard.as_mut().ok_or(SubscriptionError::TransportClosed)?;
                let request = Request::Unsubscribe(UnsubscribeArgs {
                    subscription: self.subscription,
                });
                write_request(writer, UNSUBSCRIBE_ID, request).await?;
            }
            loop {
                match self.receive().await? {
                    Inbound::Event(event) if event.subscription == self.subscription => {}
                    Inbound::Ok(ok)
                        if ok.id == UNSUBSCRIBE_ID && !ok.replayed && ok.ok.get() == "null" =>
                    {
                        return Ok(());
                    }
                    Inbound::Err(err) if err.id == UNSUBSCRIBE_ID => {
                        return Err(SubscriptionError::Remote(Box::new(err.err)));
                    }
                    _ => return Err(SubscriptionError::InvalidFrame),
                }
            }
        })
        .await
        .map_err(|_| SubscriptionError::CompletionTimeout)?;
        // `receive` already joined the reader when its channel closed.
        if !self.ended {
            self.reader.abort();
            let _ = (&mut self.reader).await;
        }
        result
    }

    async fn receive(&mut self) -> Result<Inbound, SubscriptionError> {
        if let Some(queued) = self.frames.recv().await {
            return Ok(queued.frame);
        }
        self.ended = true;
        match (&mut self.reader).await {
            Ok(Err(error)) => Err(error),
            _ => Err(SubscriptionError::TransportClosed),
        }
    }

    fn event(&mut self, event: Event) -> Result<SubscriptionEvent, SubscriptionError> {
        if event.subscription != self.subscription {
            self.end();
            return Err(SubscriptionError::InvalidFrame);
        }
        if event.instance != self.instance {
            return Ok(self.resync(SubscriptionResyncReason::InstanceChanged {
                expected: self.instance.clone(),
                received: event.instance,
            }));
        }
        if let EventBody::Resync { reason } = event.body {
            return Ok(self.resync(SubscriptionResyncReason::Server(reason)));
        }
        if event.seq != self.next_seq {
            return Ok(self.resync(SubscriptionResyncReason::SequenceGap {
                expected: self.next_seq,
                received: event.seq,
            }));
        }
        let Some(next) = self.next_seq.checked_add(1) else {
            self.end();
            return Err(SubscriptionError::InvalidFrame);
        };
        self.next_seq = next;
        Ok(match event.body {
            EventBody::Change {
                store,
                id,
                kind,
                commit_seq,
            } => SubscriptionEvent::Change {
                seq: event.seq,
                store,
                id,
                kind,
                commit_seq,
            },
            EventBody::Bus(event_body) => SubscriptionEvent::Bus {
                seq: event.seq,
                event: event_body,
            },
            EventBody::Resync { .. } => unreachable!(),
        })
    }

    fn resync(&mut self, reason: SubscriptionResyncReason) -> SubscriptionEvent {
        self.end();
        SubscriptionEvent::ResyncRequired { reason }
    }

    fn end(&mut self) {
        self.ended = true;
        self.reader.abort();
        if let Ok(mut writer) = self.writer.try_lock() {
            writer.take();
        }
        self.frames.close();
        while self.frames.try_recv().is_ok() {}
    }
}

impl Drop for Observation3 {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

async fn receive_frames(
    mut io: Reader,
    send: mpsc::Sender<Queued>,
    overflow: Arc<AtomicBool>,
) -> Result<(), SubscriptionError> {
    let budget = Arc::new(Semaphore::new(limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION));
    loop {
        let line = read_line(&mut io).await?;
        let Ok(permit) = budget
            .clone()
            .try_acquire_many_owned((line.len() + 1) as u32)
        else {
            overflow.store(true, Ordering::Release);
            return Err(SubscriptionError::BufferOverflow);
        };
        let queued = Queued {
            frame: decode(&line)?,
            _bytes: permit,
        };
        match send.try_send(queued) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                overflow.store(true, Ordering::Release);
                return Err(SubscriptionError::BufferOverflow);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
