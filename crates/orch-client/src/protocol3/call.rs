//! Inactive protocol-3 call-path over one serialized session lane (spec R45 to
//! R51, R97, R134; plan T24). Active frontends still use protocol 2 in
//! [`crate::call`] and [`orch_proto::LOCAL_PROTOCOL`] remains 2.
//!
//! A [`Session`] authenticates one protocol-3 connection, assigns monotonic
//! request ids, and keeps one ordinary request plus its correlated cancel
//! in flight. Reuses the parent's
//! request-key validation, bounded frame write, strict protocol-3 server frame
//! decoder and `read_reply::Parts` chunk reassembly. Automatic keyed resend
//! stays in [`super::invoke`]: a failed, malformed, cancelled-mid-await or
//! early-dropped [`Call`] poisons the lane permanently without resending.

use super::{ServerFrame3, decode_server_frame, prepare_request_frame, read_reply, send_frame};
use crate::{
    Client, ClientConfig, ClientError, Progress, Project, Reader, Transport, Writer, dial_project,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail};
use orch_proto::frame::{MAX_FRAME_BYTES, Part, PartKind, RequestId, WRITE_TIMEOUT};
use orch_proto::handshake::{self, Caller, Intent, SessionMode, Welcome};
use orch_proto::ndjson;
use orch_proto::ops::{OpClass, Request, args};
use orch_proto::v3::{
    PROTOCOL, config_definition::AgentLimitArgs, key::RequestKey, page::PageArgs,
    request::RequestFrame3, response::OkFrame3, revision::Revision,
};
use std::future::Future;
use std::num::NonZeroU64;
use std::pin::{Pin, pin};
use tokio::io::AsyncWriteExt as _;
use tokio::time::{Instant, sleep_until};

/// The original request outcome retained after observation or cancellation fails.
#[derive(Debug)]
pub enum OriginalOutcome<T = OkFrame3> {
    /// No validated terminal reply for the original request arrived before
    /// cancellation failed: its execution outcome is unknown and must not be
    /// treated as `not_executed`.
    Unknown,
    /// A validated `ok` terminal for the original request arrived before
    /// cancellation failed.
    Ok(T),
    /// An unconfirmed read has no execution side effects.
    NotExecuted,
    /// A validated `err` terminal for the original request arrived before
    /// cancellation failed.
    Remote(Box<ErrorBody>),
}

impl<T> OriginalOutcome<T> {
    /// Whether the original request has no execution certainty.
    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown)
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::NotExecuted => "not executed",
            Self::Ok(_) => "ok",
            Self::Remote(_) => "remote error",
        }
    }
}

/// Why observation or cancellation did not return a clean terminal `ok` frame.
#[derive(Debug, thiserror::Error)]
pub enum CancelError<T = OkFrame3> {
    /// The original request ended with this daemon refusal and this session
    /// is reusable. [`crate::lane::dispatch`] keeps its own session only for a
    /// `NotExecuted` refusal.
    #[error("{}", orch_proto::path::escape_controls(.0.message.as_str()))]
    OriginalRemote(Box<ErrorBody>),
    /// The daemon refused `request.cancel` itself (`refusal`). That refusal's
    /// `execution` classifies only the cancel frame, never the original
    /// request. `original` preserves any validated original terminal that had
    /// arrived. The lane remains permanently failed.
    #[error(
        "request cancel refused (original outcome {}): {}",
        original.label(),
        orch_proto::path::escape_controls(.refusal.message.as_str())
    )]
    CancelRefused {
        refusal: Box<ErrorBody>,
        original: OriginalOutcome<T>,
    },
    /// Cancellation did not complete because of a client, transport, protocol,
    /// or timeout failure (or because the call was already finished or the lane
    /// had already failed). `original` preserves any validated original
    /// terminal that had already arrived before the failure.
    #[error("{error}")]
    Client {
        error: Box<ClientError>,
        original: OriginalOutcome<T>,
    },
}

impl<T> CancelError<T> {
    /// Exit status matching [`ClientError::exit_code`]: a clean original
    /// refusal uses the daemon's exit code, a refused cancel reports `7` so it
    /// is never mistaken for the original operation's status, and client
    /// failures keep their own code.
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::OriginalRemote(body) => match body.exit_code {
                1..=7 => body.exit_code,
                _ => 1,
            },
            Self::CancelRefused { .. } => 7,
            Self::Client { error, .. } => error.exit_code(),
        }
    }

    /// Rendered error block with terminal-safe control escaping.
    pub fn render(&self, agent_context: bool) -> String {
        match self {
            Self::OriginalRemote(body) => match &body.hint {
                Some(hint) => format!(
                    "  ✕ {self}\n    {}",
                    orch_proto::path::escape_controls(hint)
                ),
                None => format!("  ✕ {self}"),
            },
            Self::CancelRefused { refusal, .. } => match &refusal.hint {
                Some(hint) => format!(
                    "  ✕ {self}\n    {}",
                    orch_proto::path::escape_controls(hint)
                ),
                None => format!("  ✕ {self}"),
            },
            Self::Client { error, .. } => error.render(agent_context),
        }
    }
}

/// Latches `*failed = true` if dropped before [`Self::disarm`]. Guards awaits
/// that mutate the transport stream so cancelling a polled future poisons the
/// lane permanently.
struct FailOnDrop<'a> {
    failed: &'a mut bool,
    disarmed: bool,
}

impl<'a> FailOnDrop<'a> {
    fn arm(failed: &'a mut bool) -> Self {
        Self {
            failed,
            disarmed: false,
        }
    }

    fn disarm(mut self) {
        self.disarmed = true;
    }
}

impl Drop for FailOnDrop<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            *self.failed = true;
        }
    }
}

/// One protocol-3 request before the session assigns its correlation id.
#[derive(Debug, Clone, PartialEq)]
pub struct CallRequest {
    pub req: Request,
    pub key: Option<RequestKey>,
    pub expected_revision: Option<Revision>,
    pub page: Option<PageArgs>,
    pub agent_limit: AgentLimitArgs,
}

impl CallRequest {
    /// A request with no protocol-3 key, expected revision, paging or limit
    /// additions.
    pub fn new(req: Request) -> Self {
        Self {
            req,
            key: None,
            expected_revision: None,
            page: None,
            agent_limit: AgentLimitArgs::default(),
        }
    }
}

impl From<Request> for CallRequest {
    fn from(req: Request) -> Self {
        Self::new(req)
    }
}

/// One serialized protocol-3 request lane. Exclusive `&mut self` calls keep at
/// most one ordinary request outstanding, plus its correlated cancel. A failed
/// or early-dropped [`Call`] closes the lane permanently and never replays.
pub struct Session {
    io: Reader,
    writer: Writer,
    project: Project,
    welcome: Welcome,
    next_id: u64,
    last_commit_seq: Option<u64>,
    // Set before writing: cancellation, early drop or a partial write leaves
    // the outcome unknown and the lane poisoned until a correlated terminal
    // reply decodes cleanly.
    request_may_have_been_sent: bool,
    // Monotonic latch: once any receive/write/protocol/cancel failure or
    // interrupted poll occurs, this lane never reads or writes again even if
    // the caller retains the `Call` handle.
    failed: bool,
}

impl Session {
    /// Dial the project socket and run the protocol-3 session handshake.
    pub async fn connect(config: &ClientConfig) -> Result<Self, ClientError> {
        let project = config.project()?;
        let (stream, pid) = dial_project(config, &project).await?;
        Self::handshake(project, Box::new(stream), pid, &config.caller, config.mode).await
    }

    /// Harness seam: the creator authenticates this private transport. It still
    /// passes the real bounded protocol-3 handshake, project and version checks.
    pub async fn from_stream(
        project: Project,
        stream: impl Transport + 'static,
        caller: Caller,
        mode: SessionMode,
    ) -> Result<Self, ClientError> {
        Self::handshake(project, Box::new(stream), None, &caller, mode).await
    }

    async fn handshake(
        project: Project,
        stream: Box<dyn Transport>,
        pid: Option<u32>,
        caller: &Caller,
        mode: SessionMode,
    ) -> Result<Self, ClientError> {
        let (io, writer, welcome) = Client::handshake_io(
            &project,
            stream,
            pid,
            caller,
            mode,
            Intent::Session,
            PROTOCOL,
        )
        .await?;
        Ok(Self {
            io,
            writer,
            project,
            welcome,
            next_id: 1,
            last_commit_seq: None,
            request_may_have_been_sent: false,
            failed: false,
        })
    }

    /// The project this session is bound to.
    pub fn project(&self) -> &Project {
        &self.project
    }

    /// The daemon's protocol-3 welcome.
    pub fn welcome(&self) -> &Welcome {
        &self.welcome
    }

    /// The daemon-instance-scoped commit ordinal of the last completed `ok`
    /// reply on this session.
    pub fn last_commit_seq(&self) -> Option<u64> {
        self.last_commit_seq
    }

    pub(crate) async fn into_subscription(
        self,
        args: args::SubscribeArgs,
    ) -> Result<crate::Subscription, ClientError> {
        if self.failed || self.request_may_have_been_sent {
            return Err(self.unknown());
        }
        if self.next_id != 1 {
            return Err(ClientError::InvalidArguments(
                "a subscription needs a fresh session".into(),
            ));
        }
        crate::Subscription::open(
            self.io,
            self.writer,
            self.project,
            self.welcome,
            self.next_id,
            args,
        )
        .await
    }

    /// Send one protocol-3 request and return its in-flight call handle.
    ///
    /// Invalid request shapes and operations that belong to dedicated protocols
    /// (`request.cancel`, `subscribe`, `unsubscribe`, `transfer.*`) are refused
    /// before consuming a request id or poisoning a healthy lane.
    pub async fn begin(&mut self, request: CallRequest) -> Result<Call<'_>, ClientError> {
        if self.failed || self.request_may_have_been_sent {
            return Err(self.unknown());
        }
        refuse_non_call_op(&request.req)?;
        self.begin_validated(request).await
    }

    /// A transfer step already admitted by the ordinary upload lane.
    pub(super) async fn transfer(&mut self, request: CallRequest) -> Result<OkFrame3, ClientError> {
        debug_assert!(matches!(
            &request.req,
            Request::TransferBegin(_) | Request::TransferChunk(_) | Request::TransferFinish(_)
        ));
        if self.failed || self.request_may_have_been_sent {
            return Err(self.unknown());
        }
        self.begin_validated(request).await?.finish().await
    }

    /// Drop both transport halves to release session-owned staging.
    pub(super) fn retire_upload(&mut self) {
        self.failed = true;
        let closed: Box<dyn Transport> =
            Box::new(tokio::io::join(tokio::io::empty(), tokio::io::sink()));
        let (read, write) = tokio::io::split(closed);
        self.io = Reader::new(tokio::io::BufReader::new(read));
        self.writer = write;
    }

    #[cfg(test)]
    pub(crate) fn is_failed(&self) -> bool {
        self.failed || self.request_may_have_been_sent
    }

    async fn begin_validated(&mut self, request: CallRequest) -> Result<Call<'_>, ClientError> {
        let id = self.peek_request_id()?;
        let mut frame = RequestFrame3 {
            id,
            key: request.key,
            req: request.req,
            expected_revision: request.expected_revision,
            page: request.page,
            agent_limit: request.agent_limit,
        };
        let bytes = prepare_request_frame(&mut frame, false)?;
        let keyed = frame.key.is_some();
        let mode = PartMode::for_request(&frame.req);
        let read = frame.req.class() == OpClass::Read;

        let reserved = self.reserve()?;
        debug_assert_eq!(reserved, id);
        let guard = FailOnDrop::arm(&mut self.failed);
        let written = send_frame(&mut self.writer, &bytes, None).await;
        if written.is_err() {
            drop(guard);
            return Err(self.unknown());
        }
        guard.disarm();
        Ok(Call {
            session: self,
            id,
            mode,
            keyed,
            read,
            done: false,
            observation: None,
        })
    }

    /// Send one protocol-3 request and wait for its terminal `ok` frame,
    /// discarding streamed events.
    pub async fn call(&mut self, request: CallRequest) -> Result<OkFrame3, ClientError> {
        self.begin(request).await?.finish().await
    }

    fn peek_request_id(&self) -> Result<RequestId, ClientError> {
        NonZeroU64::new(self.next_id)
            .map(RequestId)
            .ok_or_else(|| self.unknown())
    }

    fn next_request_id(&mut self) -> Result<RequestId, ClientError> {
        let id = self.peek_request_id()?;
        self.next_id = self.next_id.checked_add(1).unwrap_or(0);
        Ok(id)
    }

    /// Reserve an id and poison the lane before any await: a cancelled future
    /// or dropped handle must never let a later call read this request's reply.
    fn reserve(&mut self) -> Result<RequestId, ClientError> {
        if self.failed || self.request_may_have_been_sent {
            return Err(self.unknown());
        }
        let id = self.next_request_id()?;
        self.request_may_have_been_sent = true;
        Ok(id)
    }

    fn unknown(&self) -> ClientError {
        unknown(&self.project)
    }

    /// The next protocol-3 frame addressed to a request. Unsolicited
    /// subscription pushes carry no request id and are skipped on the request
    /// lane, matching protocol 2's [`crate::call`].
    async fn read_frame(&mut self) -> Result<ServerFrame3, ClientError> {
        if self.failed {
            return Err(self.unknown());
        }
        let guard = FailOnDrop::arm(&mut self.failed);
        let frame = loop {
            match read_frame(&mut self.io).await {
                Some(ServerFrame3::Event(_)) => continue,
                frame => break frame,
            }
        };
        match frame {
            Some(frame) => {
                guard.disarm();
                Ok(frame)
            }
            None => {
                drop(guard);
                Err(self.unknown())
            }
        }
    }
}

async fn read_frame(io: &mut Reader) -> Option<ServerFrame3> {
    let line = io.read_line(MAX_FRAME_BYTES).await.ok()??;
    decode_server_frame(&line)
}

fn unknown(project: &Project) -> ClientError {
    project
        .failure(NoDaemonDetail::RequestOutcomeUnknown)
        .into()
}

fn refuse_non_call_op(req: &Request) -> Result<(), ClientError> {
    let reason = match req {
        Request::RequestCancel(_) => "request.cancel is not a standalone call; use Call::cancel",
        Request::Subscribe(_) => "subscribe is not a call-path operation",
        Request::Unsubscribe(_) => "unsubscribe is not a call-path operation",
        Request::TransferBegin(_) | Request::TransferChunk(_) | Request::TransferFinish(_) => {
            "transfer operations are not handled by protocol3::call"
        }
        _ => return Ok(()),
    };
    Err(ClientError::InvalidArguments(reason.into()))
}

enum PartMode {
    /// Ordinary reads (`OpClass::Read`, excluding `logs.follow`): accept only
    /// contiguous `result_chunk` parts validated by `read_reply::Parts`.
    ReadChunks(read_reply::Parts),
    /// Event-streaming operations (`logs.follow` and dispatch streaming ops):
    /// accept strictly increasing `event` and `log` parts, then, for a result
    /// too large for one frame, the contiguous `result_chunk` parts that close
    /// the stream.
    EventStream {
        last_part: Option<u64>,
        result: Option<read_reply::Parts>,
    },
    /// Changes (`Mutate` / `Destructive`) and non-streaming controls: accept no
    /// parts of any kind.
    Unary,
}

impl PartMode {
    fn for_request(req: &Request) -> Self {
        match req {
            Request::LogsFollow(_)
            | Request::DispatchTick(_)
            | Request::DispatchRunTask(_)
            | Request::DispatchRunAll(_)
            | Request::DispatchUntilTerminal(_) => Self::EventStream {
                last_part: None,
                result: None,
            },
            _ if req.class() == OpClass::Read => Self::ReadChunks(read_reply::Parts::default()),
            _ => Self::Unary,
        }
    }
}

/// An in-flight protocol-3 request on [`Session`]'s single lane. Read it to
/// completion with [`Call::next`] or [`Call::finish`], or end observation with
/// [`Call::cancel`]. Dropping it before a terminal reply leaves the lane
/// permanently poisoned.
pub struct Call<'s> {
    session: &'s mut Session,
    id: RequestId,
    mode: PartMode,
    keyed: bool,
    read: bool,
    done: bool,
    observation: Option<OriginalOutcome>,
}

impl Call<'_> {
    /// The session-assigned correlation id of this request.
    pub fn id(&self) -> RequestId {
        self.id
    }

    /// The next streamed event, or the terminal protocol-3 `ok` frame (with
    /// a result streamed as `result_chunk` parts reassembled and verified). A
    /// malformed, out-of-order, disallowed or misaddressed frame is an unknown
    /// outcome and leaves the lane poisoned.
    pub async fn next(&mut self) -> Result<Progress<OkFrame3>, ClientError> {
        if self.session.failed {
            return Err(self.session.unknown());
        }
        if self.done {
            return Err(ClientError::InvalidArguments(
                "request already finished".into(),
            ));
        }
        loop {
            match self.session.read_frame().await? {
                ServerFrame3::Part(frame) if frame.id == self.id => {
                    let event = match self.mode.handle_part(frame.part, &self.session.project) {
                        Ok(event) => event,
                        Err(error) => {
                            self.session.failed = true;
                            return Err(error);
                        }
                    };
                    if let Some(event) = event {
                        return Ok(Progress::Event(event));
                    }
                }
                ServerFrame3::Ok(frame) if frame.id == self.id => {
                    let ok = match self
                        .mode
                        .finish_ok(frame, self.keyed, &self.session.project)
                    {
                        Ok(ok) => ok,
                        Err(error) => {
                            self.session.failed = true;
                            return Err(error);
                        }
                    };
                    self.done = true;
                    self.session.last_commit_seq = Some(ok.commit_seq);
                    self.session.request_may_have_been_sent = false;
                    return Ok(Progress::Done(ok));
                }
                ServerFrame3::Err(frame) if frame.id == self.id => {
                    self.done = true;
                    self.session.request_may_have_been_sent = false;
                    return Err(ClientError::Remote(frame.err));
                }
                _ => {
                    self.session.failed = true;
                    return Err(self.session.unknown());
                }
            }
        }
    }

    /// Read to the terminal `ok` frame, discarding streamed events.
    pub async fn finish(mut self) -> Result<OkFrame3, ClientError> {
        loop {
            if let Progress::Done(ok) = self.next().await? {
                return Ok(ok);
            }
        }
    }

    /// Ask the daemon to end this request and collect both terminal replies.
    /// A refusal of the cancel itself retires the lane immediately.
    pub async fn cancel(mut self) -> Result<OkFrame3, CancelError> {
        self.drive(std::future::ready(()), |_| {}, false).await
    }

    /// Own observation until the original reply or until cancellation settles.
    /// Deliver events before the signal, then send one correlated cancel and
    /// validate the remaining frames without delivering further events.
    ///
    /// Keep this future running when the signal arrives. Dropping it abandons
    /// the call and retires the session. Recover any outcome it had validated
    /// with [`Self::take_abandoned_outcome`].
    pub async fn observe(
        &mut self,
        signal: impl Future<Output = ()>,
        on_event: impl FnMut(Box<orch_domain::OrchestratorEvent>),
    ) -> Result<OkFrame3, CancelError> {
        self.drive(signal, on_event, true).await
    }

    /// Recover the original outcome once after a pending observation was
    /// abandoned. The call and its session stay retired.
    pub fn take_abandoned_outcome(&mut self) -> Option<OriginalOutcome> {
        self.observation.take()
    }

    async fn drive(
        &mut self,
        signal: impl Future<Output = ()>,
        mut on_event: impl FnMut(Box<orch_domain::OrchestratorEvent>),
        observe: bool,
    ) -> Result<OkFrame3, CancelError> {
        let read = observe && self.read;
        let unconfirmed = || {
            if read {
                OriginalOutcome::NotExecuted
            } else {
                OriginalOutcome::Unknown
            }
        };
        let project = &self.session.project;
        let unavailable = || {
            if read {
                let mut error = ErrorBody::new(
                    ErrorCode::General,
                    "the daemon connection failed or the observation reply could not be read",
                    Execution::NotExecuted,
                );
                error.exit_code = 7;
                ClientError::Remote(error)
            } else {
                unknown(project)
            }
        };
        if self.session.failed || self.done {
            let error = if self.session.failed {
                unavailable()
            } else {
                ClientError::InvalidArguments("request already finished".into())
            };
            return Err(CancelError::Client {
                error: Box::new(error),
                original: unconfirmed(),
            });
        }

        let guard = FailOnDrop::arm(&mut self.session.failed);
        self.observation = Some(unconfirmed());
        let mut signal = pin!(signal);
        let mut writer = Some(&mut self.session.writer);
        let mut send: Option<CancelWrite<'_>> = None;
        let mut deadline = pin!(sleep_until(Instant::now()));
        let mut cancel: Option<CancelDrain> = None;
        let settled = 'drive: loop {
            // Keep the same frame future across the signal and the cancel
            // write. Its NDJSON prefix can already have left the read buffer.
            let original_done = matches!(
                self.observation,
                Some(OriginalOutcome::Ok(_) | OriginalOutcome::Remote(_))
            );
            if original_done && cancel.is_none() {
                break true;
            }
            let incoming = {
                let mut frame = pin!(read_frame(&mut self.session.io));
                loop {
                    if let Some(cancel) = &cancel {
                        if Instant::now() >= deadline.deadline() {
                            break 'drive false;
                        }
                        if original_done && cancel.reply.is_some() && send.is_none() {
                            break 'drive true;
                        }
                    }
                    let want_frame = !original_done
                        || cancel.as_ref().is_some_and(|cancel| cancel.reply.is_none());
                    tokio::select! {
                        biased;
                        () = &mut deadline, if cancel.is_some() => break 'drive false,
                        () = &mut signal, if cancel.is_none() => {
                            deadline.as_mut().reset(Instant::now() + handshake::STOP_COMPLETION_TIMEOUT);
                            let Some(id) = NonZeroU64::new(self.session.next_id).map(RequestId) else {
                                break 'drive false;
                            };
                            self.session.next_id = self.session.next_id.checked_add(1).unwrap_or(0);
                            let Ok(bytes) = cancel_bytes(id, self.id) else {
                                break 'drive false;
                            };
                            let cancel_writer = writer.take().expect("signal starts one cancel write");
                            // The ordinary write bound, inside the completion
                            // deadline. A late write fails the lane and is
                            // never sent again.
                            send = Some(Box::pin(async move {
                                tokio::time::timeout(WRITE_TIMEOUT, async {
                                    cancel_writer.write_all(&bytes).await?;
                                    cancel_writer.flush().await
                                })
                                .await?
                            }));
                            cancel = Some(CancelDrain { id, reply: None });
                        }
                        written = async {
                            send.as_mut().expect("cancel write is pending").await
                        }, if send.is_some() => {
                            if written.is_err() {
                                break 'drive false;
                            }
                            send = None;
                        }
                        incoming = &mut frame, if want_frame => break incoming,
                    }
                }
            };

            let Some(incoming) = incoming else {
                break false;
            };
            match incoming {
                ServerFrame3::Event(_) => {}
                ServerFrame3::Part(frame) if frame.id == self.id && !original_done => {
                    match self.mode.handle_part(frame.part, project) {
                        Ok(Some(event)) if cancel.is_none() => on_event(event),
                        Ok(_) => {}
                        Err(_) => break false,
                    }
                }
                ServerFrame3::Ok(frame) if frame.id == self.id && !original_done => {
                    let Ok(ok) = self.mode.finish_ok(frame, self.keyed, project) else {
                        break false;
                    };
                    self.session.last_commit_seq = Some(ok.commit_seq);
                    self.observation = Some(OriginalOutcome::Ok(ok));
                }
                ServerFrame3::Err(frame) if frame.id == self.id && !original_done => {
                    self.observation = Some(OriginalOutcome::Remote(Box::new(frame.err)));
                }
                frame => {
                    let Some(cancel) = &mut cancel else {
                        break false;
                    };
                    if !cancel.accept(frame) {
                        break false;
                    }
                    if !observe && matches!(cancel.reply, Some(Err(_))) {
                        break false;
                    }
                }
            }
        };

        let original = self
            .observation
            .take()
            .expect("observation owns its outcome");
        if let Some(Err(refusal)) = cancel.and_then(|cancel| cancel.reply) {
            return Err(CancelError::CancelRefused { refusal, original });
        }
        if settled {
            guard.disarm();
            self.done = true;
            self.session.request_may_have_been_sent = false;
        }
        match original {
            OriginalOutcome::Ok(ok) if settled => Ok(ok),
            OriginalOutcome::Remote(error) if settled => Err(CancelError::OriginalRemote(error)),
            original => Err(CancelError::Client {
                error: Box::new(unavailable()),
                original,
            }),
        }
    }
}

type CancelWrite<'a> = Pin<Box<dyn Future<Output = std::io::Result<()>> + Send + 'a>>;

struct CancelDrain {
    id: RequestId,
    reply: Option<Result<(), Box<ErrorBody>>>,
}

impl CancelDrain {
    fn accept(&mut self, frame: ServerFrame3) -> bool {
        if self.reply.is_some() {
            return false;
        }
        self.reply = Some(match frame {
            ServerFrame3::Ok(frame)
                if frame.id == self.id
                    && !frame.replayed
                    && !frame.result_truncated
                    && frame.ok.get() == "null" =>
            {
                Ok(())
            }
            ServerFrame3::Err(frame) if frame.id == self.id => Err(Box::new(frame.err)),
            _ => return false,
        });
        true
    }
}

fn cancel_bytes(id: RequestId, original: RequestId) -> Result<Vec<u8>, ClientError> {
    prepare_request_frame(
        &mut RequestFrame3 {
            id,
            key: None,
            req: Request::RequestCancel(args::RequestCancelArgs { id: original }),
            expected_revision: None,
            page: None,
            agent_limit: AgentLimitArgs::default(),
        },
        false,
    )
}

impl PartMode {
    fn handle_part(
        &mut self,
        part: Part,
        project: &Project,
    ) -> Result<Option<Box<orch_domain::OrchestratorEvent>>, ClientError> {
        let unknown = || unknown(project);
        match self {
            PartMode::ReadChunks(parts) => {
                parts.push(part).map_err(|_| unknown())?;
                Ok(None)
            }
            PartMode::EventStream { last_part, result } => {
                if let Some(parts) = result {
                    parts.push(part).map_err(|_| unknown())?;
                    return Ok(None);
                }
                if let Some(prev) = *last_part
                    && part.n <= prev
                {
                    return Err(unknown());
                }
                *last_part = Some(part.n);
                match part.kind {
                    PartKind::Event => {
                        if !part.data.get().trim_ascii_start().starts_with('{') {
                            return Err(unknown());
                        }
                        ndjson::decode(part.data.get().as_bytes())
                            .map(Some)
                            .map_err(|_| unknown())
                    }
                    // No operation of this protocol revision emits log parts.
                    PartKind::Log => Ok(None),
                    // The daemon numbers the first chunk after its last event,
                    // counting events it had to drop.
                    PartKind::ResultChunk => {
                        let mut parts = read_reply::Parts::starting_at(part.n);
                        parts.push(part).map_err(|_| unknown())?;
                        *result = Some(parts);
                        Ok(None)
                    }
                }
            }
            PartMode::Unary => Err(unknown()),
        }
    }

    fn finish_ok(
        &mut self,
        frame: OkFrame3,
        keyed: bool,
        project: &Project,
    ) -> Result<OkFrame3, ClientError> {
        let unknown = || unknown(project);
        if frame.replayed && !keyed {
            return Err(unknown());
        }
        match self {
            PartMode::ReadChunks(parts) => {
                std::mem::take(parts).finish(frame).map_err(|_| unknown())
            }
            PartMode::EventStream {
                result: Some(parts),
                ..
            } => std::mem::take(parts).finish(frame).map_err(|_| unknown()),
            PartMode::EventStream { result: None, .. } | PartMode::Unary => {
                read_reply::reject_orphaned_summary(&frame.ok).map_err(|_| unknown())?;
                Ok(frame)
            }
        }
    }
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.session.failed = true;
        }
    }
}

#[cfg(test)]
mod tests;
