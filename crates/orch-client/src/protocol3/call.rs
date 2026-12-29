//! Inactive protocol-3 call-path over one serialized session lane (spec R45 to
//! R51, R97, R134; plan T24). Active frontends still use protocol 2 in
//! [`crate::call`] and [`orch_proto::LOCAL_PROTOCOL`] remains 2.
//!
//! A [`Session`] authenticates one protocol-3 connection, assigns monotonic
//! request ids, and keeps at most one request in flight. Reuses the parent's
//! request-key validation, bounded frame write, strict protocol-3 server frame
//! decoder and `read_reply::Parts` chunk reassembly. Automatic keyed resend
//! stays in [`super::invoke`]: a failed, malformed, cancelled-mid-await or
//! early-dropped [`Call`] poisons the lane permanently without resending.

use super::{ServerFrame3, decode_server_frame, prepare_request_frame, read_reply, send_frame};
use crate::{
    Client, ClientConfig, ClientError, Progress, Project, Reader, Transport, Writer, dial_project,
};
use orch_proto::error::{ErrorBody, NoDaemonDetail};
use orch_proto::frame::{MAX_FRAME_BYTES, Part, PartKind, RequestId};
use orch_proto::handshake::{self, Caller, Intent, SessionMode, Welcome};
use orch_proto::ndjson;
use orch_proto::ops::{OpClass, Request, args};
use orch_proto::v3::{
    PROTOCOL, config_definition::AgentLimitArgs, key::RequestKey, page::PageArgs,
    request::RequestFrame3, response::OkFrame3, revision::Revision,
};
use std::num::NonZeroU64;

/// What was already known about the original request when [`Call::cancel`] did
/// not complete cleanly.
#[derive(Debug)]
pub enum OriginalOutcome {
    /// No validated terminal reply for the original request arrived before
    /// cancellation failed: its execution outcome is unknown and must not be
    /// treated as `not_executed`.
    Unknown,
    /// A validated `ok` terminal for the original request arrived before
    /// cancellation failed.
    Ok(OkFrame3),
    /// A validated `err` terminal for the original request arrived before
    /// cancellation failed.
    Remote(Box<ErrorBody>),
}

impl OriginalOutcome {
    /// Whether no validated terminal reply for the original request arrived.
    pub fn is_unknown(&self) -> bool {
        matches!(self, Self::Unknown)
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Ok(_) => "ok",
            Self::Remote(_) => "remote error",
        }
    }
}

/// Why [`Call::cancel`] did not return a clean terminal `ok` frame.
#[derive(Debug, thiserror::Error)]
pub enum CancelError {
    /// Cancellation completed cleanly (the lane is free) and the original
    /// request ended with this daemon refusal.
    #[error("{}", orch_proto::path::escape_controls(.0.message.as_str()))]
    OriginalRemote(Box<ErrorBody>),
    /// The daemon refused `request.cancel` itself (`refusal`). That refusal's
    /// `execution` classifies only the cancel frame, never the original
    /// request. `original` preserves any validated original terminal that had
    /// already arrived; otherwise it is [`OriginalOutcome::Unknown`]. The lane
    /// remains permanently failed.
    #[error(
        "request cancel refused (original outcome {}): {}",
        original.label(),
        orch_proto::path::escape_controls(.refusal.message.as_str())
    )]
    CancelRefused {
        refusal: Box<ErrorBody>,
        original: OriginalOutcome,
    },
    /// Cancellation did not complete because of a client, transport, protocol,
    /// or timeout failure (or because the call was already finished or the lane
    /// had already failed). `original` preserves any validated original
    /// terminal that had already arrived before the failure.
    #[error("{error}")]
    Client {
        error: Box<ClientError>,
        original: OriginalOutcome,
    },
}

impl CancelError {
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
/// most one request outstanding; a failed or early-dropped [`Call`] closes the
/// lane permanently and never replays.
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
            done: false,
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
        self.project
            .failure(NoDaemonDetail::RequestOutcomeUnknown)
            .into()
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
            let line = match self.io.read_line(MAX_FRAME_BYTES).await {
                Ok(Some(bytes)) => bytes,
                Ok(None) | Err(_) => break None,
            };
            match decode_server_frame(&line) {
                Some(ServerFrame3::Event) => continue,
                Some(frame) => break Some(frame),
                None => break None,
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
    /// accept strictly increasing `event` and `log` parts; refuse `result_chunk`.
    EventStream { last_part: Option<u64> },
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
            | Request::DispatchUntilTerminal(_) => Self::EventStream { last_part: None },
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
    done: bool,
}

impl Call<'_> {
    /// The session-assigned correlation id of this request.
    pub fn id(&self) -> RequestId {
        self.id
    }

    /// The next streamed event, or the terminal protocol-3 `ok` frame (with
    /// streamed `result_chunk` reads reassembled and verified). A malformed,
    /// out-of-order, disallowed or misaddressed frame is an unknown outcome and
    /// leaves the lane poisoned.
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
                    let event = match self.handle_part(frame.part) {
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
                    let ok = match self.finish_ok(frame) {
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

    /// Ask the daemon to end this request (`request.cancel`) and wait, within
    /// the bounded completion deadline, for both terminal frames in either
    /// order. In-flight events arriving before the original terminal are
    /// validated and discarded. A refused cancel is returned distinctly from
    /// any original outcome (preserving a validated original terminal if one
    /// already arrived) and leaves the lane permanently failed. A protocol
    /// violation or timeout also leaves the lane permanently failed.
    pub async fn cancel(mut self) -> Result<OkFrame3, CancelError> {
        if self.session.failed {
            return Err(CancelError::Client {
                error: Box::new(self.session.unknown()),
                original: OriginalOutcome::Unknown,
            });
        }
        if self.done {
            return Err(CancelError::Client {
                error: Box::new(ClientError::InvalidArguments(
                    "request already finished".into(),
                )),
                original: OriginalOutcome::Unknown,
            });
        }
        let cancel_id = match self.session.next_request_id() {
            Ok(id) => id,
            Err(error) => {
                self.session.failed = true;
                return Err(CancelError::Client {
                    error: Box::new(error),
                    original: OriginalOutcome::Unknown,
                });
            }
        };
        let mut cancel_frame = RequestFrame3 {
            id: cancel_id,
            key: None,
            req: Request::RequestCancel(args::RequestCancelArgs { id: self.id }),
            expected_revision: None,
            page: None,
            agent_limit: AgentLimitArgs::default(),
        };
        let bytes = match prepare_request_frame(&mut cancel_frame, false) {
            Ok(bytes) => bytes,
            Err(_) => {
                self.session.failed = true;
                return Err(CancelError::Client {
                    error: Box::new(self.session.unknown()),
                    original: OriginalOutcome::Unknown,
                });
            }
        };
        {
            let guard = FailOnDrop::arm(&mut self.session.failed);
            let written = send_frame(&mut self.session.writer, &bytes, None).await;
            if written.is_err() {
                drop(guard);
                return Err(CancelError::Client {
                    error: Box::new(self.session.unknown()),
                    original: OriginalOutcome::Unknown,
                });
            }
            guard.disarm();
        }

        let mut original = OriginalOutcome::Unknown;
        let mut acknowledged = false;
        let wait = tokio::time::timeout(handshake::STOP_COMPLETION_TIMEOUT, async {
            while original.is_unknown() || !acknowledged {
                let frame = match self.session.read_frame().await {
                    Ok(frame) => frame,
                    Err(error) => {
                        return Err(CancelError::Client {
                            error: Box::new(error),
                            original: std::mem::replace(&mut original, OriginalOutcome::Unknown),
                        });
                    }
                };
                match frame {
                    ServerFrame3::Part(frame) if frame.id == self.id && original.is_unknown() => {
                        if let Err(error) = self.handle_part(frame.part) {
                            self.session.failed = true;
                            return Err(CancelError::Client {
                                error: Box::new(error),
                                original: OriginalOutcome::Unknown,
                            });
                        }
                    }
                    ServerFrame3::Ok(frame) if frame.id == self.id && original.is_unknown() => {
                        match self.finish_ok(frame) {
                            Ok(ok) => {
                                self.session.last_commit_seq = Some(ok.commit_seq);
                                original = OriginalOutcome::Ok(ok);
                            }
                            Err(error) => {
                                self.session.failed = true;
                                return Err(CancelError::Client {
                                    error: Box::new(error),
                                    original: OriginalOutcome::Unknown,
                                });
                            }
                        }
                    }
                    ServerFrame3::Err(frame) if frame.id == self.id && original.is_unknown() => {
                        original = OriginalOutcome::Remote(Box::new(frame.err));
                    }
                    ServerFrame3::Ok(frame)
                        if frame.id == cancel_id
                            && !acknowledged
                            && !frame.replayed
                            && frame.ok.get() == "null" =>
                    {
                        acknowledged = true;
                    }
                    // A refused cancel establishes only the cancel outcome,
                    // never the original request's execution certainty. Retain
                    // any validated original terminal and keep the lane failed.
                    ServerFrame3::Err(frame) if frame.id == cancel_id && !acknowledged => {
                        self.session.failed = true;
                        return Err(CancelError::CancelRefused {
                            refusal: Box::new(frame.err),
                            original: std::mem::replace(&mut original, OriginalOutcome::Unknown),
                        });
                    }
                    _ => {
                        self.session.failed = true;
                        return Err(CancelError::Client {
                            error: Box::new(self.session.unknown()),
                            original: std::mem::replace(&mut original, OriginalOutcome::Unknown),
                        });
                    }
                }
            }
            self.done = true;
            self.session.request_may_have_been_sent = false;
            match std::mem::replace(&mut original, OriginalOutcome::Unknown) {
                OriginalOutcome::Ok(ok) => Ok(ok),
                OriginalOutcome::Remote(err) => Err(CancelError::OriginalRemote(err)),
                OriginalOutcome::Unknown => {
                    self.session.failed = true;
                    Err(CancelError::Client {
                        error: Box::new(self.session.unknown()),
                        original: OriginalOutcome::Unknown,
                    })
                }
            }
        })
        .await;
        match wait {
            Ok(outcome) => outcome,
            Err(_) => {
                self.session.failed = true;
                Err(CancelError::Client {
                    error: Box::new(self.session.unknown()),
                    original,
                })
            }
        }
    }

    fn handle_part(
        &mut self,
        part: Part,
    ) -> Result<Option<Box<orch_domain::OrchestratorEvent>>, ClientError> {
        let unknown = || self.session.unknown();
        match &mut self.mode {
            PartMode::ReadChunks(parts) => {
                parts.push(part).map_err(|_| unknown())?;
                Ok(None)
            }
            PartMode::EventStream { last_part } => {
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
                    PartKind::ResultChunk => Err(unknown()),
                }
            }
            PartMode::Unary => Err(unknown()),
        }
    }

    fn finish_ok(&mut self, frame: OkFrame3) -> Result<OkFrame3, ClientError> {
        let unknown = || self.session.unknown();
        if frame.replayed && !self.keyed {
            return Err(unknown());
        }
        match &mut self.mode {
            PartMode::ReadChunks(parts) => {
                std::mem::take(parts).finish(frame).map_err(|_| unknown())
            }
            PartMode::EventStream { .. } | PartMode::Unary => {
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
