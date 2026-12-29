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
use orch_proto::error::NoDaemonDetail;
use orch_proto::frame::{MAX_FRAME_BYTES, Part, PartKind, RequestId};
use orch_proto::handshake::{self, Caller, Intent, SessionMode, Welcome};
use orch_proto::ndjson;
use orch_proto::ops::{OpClass, Request, args};
use orch_proto::v3::{
    PROTOCOL, config_definition::AgentLimitArgs, key::RequestKey, page::PageArgs,
    request::RequestFrame3, response::OkFrame3, revision::Revision,
};
use std::num::NonZeroU64;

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
        if self.request_may_have_been_sent {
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
        send_frame(&mut self.writer, &bytes, None)
            .await
            .map_err(|_| self.unknown())?;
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
        if self.request_may_have_been_sent {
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
        loop {
            let bytes = self
                .io
                .read_line(MAX_FRAME_BYTES)
                .await
                .map_err(|_| self.unknown())?
                .ok_or_else(|| self.unknown())?;
            match decode_server_frame(&bytes).ok_or_else(|| self.unknown())? {
                ServerFrame3::Event => continue,
                frame => return Ok(frame),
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
        if self.done {
            return Err(ClientError::InvalidArguments(
                "request already finished".into(),
            ));
        }
        loop {
            match self.session.read_frame().await? {
                ServerFrame3::Part(frame) if frame.id == self.id => {
                    if let Some(event) = self.handle_part(frame.part)? {
                        return Ok(Progress::Event(event));
                    }
                }
                ServerFrame3::Ok(frame) if frame.id == self.id => {
                    let ok = self.finish_ok(frame)?;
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
                _ => return Err(self.session.unknown()),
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
    /// validated and discarded. A refused cancel, a protocol violation or a
    /// timeout leaves the lane poisoned.
    pub async fn cancel(mut self) -> Result<OkFrame3, ClientError> {
        if self.done {
            return Err(ClientError::InvalidArguments(
                "request already finished".into(),
            ));
        }
        let cancel_id = self.session.next_request_id()?;
        let cancel_frame = RequestFrame3 {
            id: cancel_id,
            key: None,
            req: Request::RequestCancel(args::RequestCancelArgs { id: self.id }),
            expected_revision: None,
            page: None,
            agent_limit: AgentLimitArgs::default(),
        };
        let bytes =
            ndjson::encode(&cancel_frame, MAX_FRAME_BYTES).map_err(|_| self.session.unknown())?;
        send_frame(&mut self.session.writer, &bytes, None)
            .await
            .map_err(|_| self.session.unknown())?;

        let unknown = self.session.unknown();
        tokio::time::timeout(handshake::STOP_COMPLETION_TIMEOUT, async {
            let mut result: Option<Result<OkFrame3, ClientError>> = None;
            let mut acknowledged = false;
            while result.is_none() || !acknowledged {
                match self.session.read_frame().await? {
                    ServerFrame3::Part(frame) if frame.id == self.id && result.is_none() => {
                        self.handle_part(frame.part)?;
                    }
                    ServerFrame3::Ok(frame) if frame.id == self.id && result.is_none() => {
                        result = Some(Ok(self.finish_ok(frame)?));
                    }
                    ServerFrame3::Err(frame) if frame.id == self.id && result.is_none() => {
                        result = Some(Err(ClientError::Remote(frame.err)));
                    }
                    ServerFrame3::Ok(frame)
                        if frame.id == cancel_id
                            && !acknowledged
                            && !frame.replayed
                            && frame.ok.get() == "null" =>
                    {
                        acknowledged = true;
                    }
                    // A refused cancel leaves the original running: the lane
                    // stays poisoned and the refusal is the answer.
                    ServerFrame3::Err(frame) if frame.id == cancel_id => {
                        return Err(ClientError::Remote(frame.err));
                    }
                    _ => return Err(self.session.unknown()),
                }
            }
            self.done = true;
            if let Some(Ok(ok)) = &result {
                self.session.last_commit_seq = Some(ok.commit_seq);
            }
            self.session.request_may_have_been_sent = false;
            result.unwrap_or_else(|| Err(self.session.unknown()))
        })
        .await
        .map_err(|_| unknown)?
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
            PartMode::EventStream { .. } | PartMode::Unary => Ok(frame),
        }
    }
}

#[cfg(test)]
mod tests;
