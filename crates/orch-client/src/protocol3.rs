//! Inactive protocol-3 unary calls. Active frontends still use the v2 client.
//!
//! A change is answered by one terminal frame. A read may first send its result
//! as `result_chunk` parts, which are reassembled and checked before anything is
//! returned (spec R49, R97).
//!
//! # Automatic resend and the lifetime of a key
//!
//! An eligible change carries a request key (R45). The daemon keeps the key and
//! its result for one hour (R47) and treats an older row as absent, so a resend
//! that the daemon looked up after that hour would run the change a second time.
//! The client therefore resends once, and only if its sampled readings leave room
//! for the send of the second attempt inside `RESEND_BUDGET`, a sixth of that hour
//! counted from just before the first write.
//!
//! The budget is a sampled admission rule, counted from just before the first
//! write. It admits the resend and each I/O poll of the second send with the
//! time left to the write timeout reserved before the poll, and with no reserve
//! it classifies a fresh reply to the resend. It sets no deadline for the
//! completion of a poll, for the daemon's receipt or evaluation of the frame, or
//! for the wait for a reply. A
//! sampled check is made when the first reply is lost (before dialing again),
//! after the second handshake, and before every underlying I/O poll of the second
//! send: each `poll_write`, whether it is the first, a resumption after the
//! socket stalled or another ready write after a short one, and each
//! `poll_flush`. The frame is written by one loop that owns the offset, so no
//! outer poll can make several writes, or move on to the flush, under one reading
//! of the clocks. Each resend poll is made only after its check passed, and each
//! check reserves the time left to the write timeout. That is the condition for
//! starting a poll. It does not guarantee that the write completes, that it ends
//! inside the budget, or that the daemon receives or evaluates the frame before
//! the key expires: a poll can stall, can finish after the clocks have moved on,
//! and bytes, up to and including a full frame, may already have been handed off
//! when a later check stops the send (for example when the frame is complete and
//! only the flush is declined). A failed check, a zero write, an I/O error, or a
//! clock that cannot be read or trusted drops the stream and ends the call with
//! the outcome unknown; a failed check is final, so I/O that becomes ready at the
//! same moment is not polled. A prefix of the frame that was already handed to
//! the socket is never completed. A check and the I/O it guards are separate
//! events: a client cannot make delivery atomic with its own reading of the
//! clock, which is why the budget keeps most of the hour in reserve and why the
//! daemon's own evaluation of the key's life remains a condition of first use.
//!
//! The wait for a reply has no deadline: a reply answers for the attempt it
//! belongs to whenever it arrives. The client classifies the reply to the resend
//! by what it says and, for a fresh application, when it arrives:
//!
//! - a matching "replayed" is returned however late it comes;
//! - "applied" is returned only if it arrives while the budget still allows;
//! - "applied" after that, a refusal, or any reply that cannot be used is
//!   unknown.
//!
//! A replay is returned late because the daemon found the key and answered with
//! the result stored under it. For a key the caller supplied, that result may
//! predate this invocation, so the client returns it without claiming that it is
//! this invocation's first attempt. A fresh application is not returned late because a later arrival says nothing
//! about when the daemon looked the key up: the key may have expired after the
//! first attempt committed, and the change may have run twice. That outcome is
//! unknown, not an error of the daemon.
//!
//! These are classifications by the client's own clocks, not proofs. That a
//! replay is the first attempt's result, that the change ran once, and that an
//! early fresh application means the first attempt did not commit hold only if
//! the daemon's scope for the key, its expiry and its commit of the change with
//! the key are authoritative and atomic. Nothing in this client establishes that,
//! and nothing here guarantees that the daemon evaluates the key before it
//! expires. A replay may also answer an earlier use of a key the caller supplied.
//!
//! Elapsed time is the larger of the monotonic clock and the wall clock. The
//! daemon expires a key on its wall clock, which keeps counting while the host is
//! suspended; the monotonic clock and the tokio timers stop. A wall clock that has
//! fallen behind the monotonic one by more than `CLOCK_TOLERANCE` was stepped back
//! or cannot be trusted, and the elapsed time is then unknown, so the resend
//! fails closed. A suspend during which the wall clock was also stepped back by
//! the same amount looks like no time at all; a boot-time clock would expose it,
//! but reading one needs `/proc/uptime`, which the repository's process-table
//! guard classifies, or a `nix` feature this crate does not enable.
//!
//! What this does not prove. The client never learns when the daemon stored the
//! key or how much life it has left. The executor takes the time of its lookup
//! from its caller: `execute_change` is passed `now_ms` before the writer is
//! queued, and the writer's closure uses that captured value; no sample taken
//! after the queue is proven. A resend sent inside the budget leaves fifty minutes
//! of the hour for the lookup and for clock error only if the key was new at this
//! invocation's first write and the host wall clock is trustworthy. Client timing
//! alone is therefore not proof that the daemon looked the key up within its life,
//! and authoritative expiry evidence from the daemon is a condition of first use.
//!
//! A key the caller supplies may predate this invocation, for instance after an
//! earlier unknown outcome, and the client cannot learn its age. The budget is
//! counted from this invocation's first write, so for such a key it starts at the
//! wrong time and the margin is unknown. Recovery of an unknown outcome with the
//! same key is not part of this slice, and first use stays blocked until it, and
//! the authoritative expiry and scope, are proven.
//!
//! A refusal on the resend does not settle the first attempt: the daemon
//! authorizes before it looks a key up (R134), so it may refuse the second send
//! after the first one committed. A matching replay is returned, and it may
//! predate this invocation for a key the caller supplied (see above). A refusal
//! of the resend, and every other error on it, leaves the outcome unknown.

pub mod assign;
pub mod call;
pub mod db_export;
pub mod db_status;
pub mod ordinary;
pub mod paging;
mod read_reply;
pub mod task_change;
pub mod team_change;

use crate::{Client, ClientConfig, ClientError, Project, Transport, dial_project};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use orch_proto::error::{ErrorBody, NoDaemonDetail};
use orch_proto::frame::{
    Event, MAX_DEPTH, MAX_FRAME_BYTES, Part, PartFrame, RequestId, WRITE_TIMEOUT,
};
use orch_proto::handshake::{Caller, Intent, SessionMode};
use orch_proto::ndjson::{self, CodecError};
use orch_proto::ops::{OpClass, Request};
use orch_proto::v3::{
    PROTOCOL,
    key::{KeyRule, RequestKey, key_rule},
    request::RequestFrame3,
    response::{ErrFrame3, OkFrame3},
};
use serde::Deserialize;
use serde_json::value::RawValue;
use std::io::{ErrorKind, Read as _};
use std::pin::Pin;
use std::task::Poll;
use std::time::{Duration, Instant, SystemTime};
use tokio::io::AsyncWrite;

/// The sampled budget for a resend, counted from just before the first write: a
/// sixth of the hour a key is kept for. A check admits an I/O poll of the resend
/// only if the elapsed time plus the time left to the write timeout is within
/// it, and, with no reserve, admits a fresh reply as applied. It does not
/// guarantee that an admitted poll ends inside the budget (a ready flush can
/// complete after the cutoff), that the daemon receives or evaluates the frame
/// before the key expires, or any deadline for the reply. If the key was new at
/// the first write and the wall clock is trustworthy, the remaining fifty
/// minutes are left for the daemon's evaluation and for disagreement between
/// clocks; nothing proves either, and the daemon's own expiry check is not
/// shown to use a post-queue sample.
const RESEND_BUDGET: Duration = Duration::from_secs(600);

/// How far the wall clock may lag the monotonic one before it is not trusted:
/// room for slewing and for the clocks' own resolution, far below the budget.
const CLOCK_TOLERANCE: Duration = Duration::from_secs(2);

/// One reading of both clocks.
#[derive(Clone, Copy, Debug)]
struct Stamp {
    /// Monotonic; stops while the host is suspended.
    mono: Instant,
    /// Wall clock: the daemon's, counts suspended time, can step either way.
    wall: SystemTime,
}

/// `Sync` so that a call that holds the clock across awaits can be spawned.
trait Clock: Sync {
    fn now(&self) -> Stamp;
}

struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Stamp {
        Stamp {
            mono: Instant::now(),
            wall: SystemTime::now(),
        }
    }
}

/// Nanoseconds from `earlier` to `later`, negative if the clock went back.
fn signed_since(later: SystemTime, earlier: SystemTime) -> i128 {
    match later.duration_since(earlier) {
        Ok(forward) => forward.as_nanos() as i128,
        Err(back) => -(back.duration().as_nanos() as i128),
    }
}

/// The time a resend may still use, counted from just before the first write.
struct Budget<'a> {
    clock: &'a dyn Clock,
    start: Option<Stamp>,
}

impl Budget<'_> {
    fn start(&mut self) {
        self.start = Some(self.clock.now());
    }

    /// The larger elapsed time of the two clocks. `None` when the budget never
    /// started, the monotonic clock ran backwards, or the wall clock lags it.
    fn elapsed(&self) -> Option<Duration> {
        let (start, now) = (self.start?, self.clock.now());
        let mono = now.mono.checked_duration_since(start.mono)?;
        let wall = signed_since(now.wall, start.wall);
        if wall + (CLOCK_TOLERANCE.as_nanos() as i128) < mono.as_nanos() as i128 {
            return None;
        }
        let wall = Duration::from_nanos(u64::try_from(wall.max(0)).ok()?);
        Some(mono.max(wall))
    }

    /// Whether the elapsed time at this reading, plus `reserve`, is within the
    /// budget. A reading, not a guarantee about what happens afterwards.
    fn allows(&self, reserve: Duration) -> bool {
        self.elapsed()
            .and_then(|elapsed| elapsed.checked_add(reserve))
            .is_some_and(|end| end <= RESEND_BUDGET)
    }
}

/// The write did not finish: it failed, or its deadline or the budget ran out.
struct WriteStopped;

/// Write one request frame and flush it, one underlying I/O poll at a time.
/// Every `poll_write` (the first, each resumption, each further ready write
/// after a short one) and every `poll_flush` is made only after its check: the
/// deadline and, for a resend, the budget. A failed check is final, so I/O that
/// becomes ready at the same moment is not polled. The deadline is
/// `WRITE_TIMEOUT` from the first poll; the budget check reserves the time left
/// to it. That is the condition for starting a poll, not a guarantee that the
/// write completes or ends inside the budget, and bytes, up to and including a
/// full frame, may already have been handed off when a check stops the send. The
/// offset is kept here, so a short write continues where it stopped and a write
/// of zero bytes is a failure.
async fn send_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    bytes: &[u8],
    budget: Option<&Budget<'_>>,
) -> Result<(), WriteStopped> {
    let mut sent = 0;
    let mut window = None;
    std::future::poll_fn(|cx| {
        loop {
            let now = tokio::time::Instant::now();
            let (deadline, timer) = window.get_or_insert_with(|| {
                let deadline = now + WRITE_TIMEOUT;
                (deadline, Box::pin(tokio::time::sleep_until(deadline)))
            });
            let left = deadline.saturating_duration_since(now);
            if left.is_zero()
                || budget.is_some_and(|budget| !budget.allows(left))
                || timer.as_mut().poll(cx).is_ready()
            {
                return Poll::Ready(Err(WriteStopped));
            }
            if sent == bytes.len() {
                return Pin::new(&mut *writer)
                    .poll_flush(cx)
                    .map_err(|_| WriteStopped);
            }
            match Pin::new(&mut *writer).poll_write(cx, &bytes[sent..]) {
                Poll::Ready(Ok(0) | Err(_)) => return Poll::Ready(Err(WriteStopped)),
                Poll::Ready(Ok(written)) => sent += written,
                Poll::Pending => return Poll::Pending,
            }
        }
    })
    .await
}

/// Invoke a v3 operation on an authenticated local connection. A change has one
/// terminal reply; a read may stream its result, and the returned frame then
/// holds it whole. Both attempts send the same caller metadata and verify the
/// selected project. The caller may supply a key in the frame for an eligible
/// operation.
pub async fn invoke(config: &ClientConfig, frame: RequestFrame3) -> Result<OkFrame3, ClientError> {
    let project = config.project()?;
    let dialer = Dialer {
        config,
        project: &project,
    };
    invoke_inner(
        &project,
        &config.caller,
        config.mode,
        frame,
        &SystemClock,
        dialer,
    )
    .await
}

/// Harness seam. The connector authenticates each private stream it supplies.
/// Both attempts still pass the bounded handshake and project/version checks.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    frame: RequestFrame3,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<OkFrame3, ClientError> {
    invoke_inner(
        project,
        caller,
        mode,
        frame,
        &SystemClock,
        Supplied(connect),
    )
    .await
}

/// Where a call gets its connections. The two real sources are concrete types,
/// not closures: a call that holds a borrowing `async ||` across its awaits
/// cannot be proven `Send`, and the public futures must be spawnable.
trait Connect {
    async fn connect(&mut self) -> Result<(Box<dyn Transport>, Option<u32>), ClientError>;
}

/// The project's own socket, validated and authenticated as `dial_project` does.
struct Dialer<'a> {
    config: &'a ClientConfig,
    project: &'a Project,
}

impl Connect for Dialer<'_> {
    async fn connect(&mut self) -> Result<(Box<dyn Transport>, Option<u32>), ClientError> {
        let (stream, pid) = dial_project(self.config, self.project).await?;
        Ok((Box::new(stream), pid))
    }
}

/// The harness's connector, which authenticates each stream it supplies.
struct Supplied<F>(F);

impl<T: Transport + 'static, F: AsyncFnMut() -> Result<T, ClientError>> Connect for Supplied<F> {
    async fn connect(&mut self) -> Result<(Box<dyn Transport>, Option<u32>), ClientError> {
        Ok((Box::new((self.0)().await?), None))
    }
}

/// Any daemon-to-client session frame of protocol 3.
pub(super) enum ServerFrame3 {
    Ok(OkFrame3),
    Err(ErrFrame3),
    Part(PartFrame),
    Event(Event),
}

/// Decode one protocol-3 server frame from a bounded line (without its LF).
/// Requires a JSON object for the outer frame and for `err`, `part` and `ev`,
/// checks nesting depth before parsing, and rejects unknown or duplicate fields.
pub(super) fn decode_server_frame(line: &[u8]) -> Option<ServerFrame3> {
    fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
        serde::de::IgnoredAny::deserialize(d).map(|_| true)
    }
    #[derive(Deserialize)]
    struct Keys {
        #[serde(default, deserialize_with = "present")]
        ok: bool,
        #[serde(default, deserialize_with = "present")]
        err: bool,
        #[serde(default, deserialize_with = "present")]
        part: bool,
        #[serde(default, deserialize_with = "present")]
        ev: bool,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ErrWire {
        id: RequestId,
        err: Box<RawValue>,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct PartWire {
        id: RequestId,
        part: Box<RawValue>,
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct EventWire {
        ev: Box<RawValue>,
    }

    if line.trim_ascii_start().first() != Some(&b'{') {
        return None;
    }
    ndjson::check_depth(line, MAX_DEPTH).ok()?;
    let keys: Keys = serde_json::from_slice(line).ok()?;
    match (keys.ok, keys.err, keys.part, keys.ev) {
        (true, false, false, false) => serde_json::from_slice(line).ok().map(ServerFrame3::Ok),
        (false, true, false, false) => {
            let wire: ErrWire = serde_json::from_slice(line).ok()?;
            if !wire.err.get().trim_ascii_start().starts_with('{') {
                return None;
            }
            let err: ErrorBody = serde_json::from_str(wire.err.get()).ok()?;
            Some(ServerFrame3::Err(ErrFrame3 { id: wire.id, err }))
        }
        (false, false, true, false) => {
            let wire: PartWire = serde_json::from_slice(line).ok()?;
            if !wire.part.get().trim_ascii_start().starts_with('{') {
                return None;
            }
            let part: Part = serde_json::from_str(wire.part.get()).ok()?;
            Some(ServerFrame3::Part(PartFrame { id: wire.id, part }))
        }
        (false, false, false, true) => {
            let wire: EventWire = serde_json::from_slice(line).ok()?;
            if !wire.ev.get().trim_ascii_start().starts_with('{') {
                return None;
            }
            serde_json::from_str(wire.ev.get())
                .ok()
                .map(ServerFrame3::Event)
        }
        _ => None,
    }
}

/// Apply protocol-3 request-key rules (including the E394 transfer-backed
/// definition apply exclusion) and encode `frame` within [`MAX_FRAME_BYTES`].
/// When `auto_key` is true (unary resend path), an eligible request without a
/// caller key receives a fresh key.
pub(super) fn prepare_request_frame(
    frame: &mut RequestFrame3,
    auto_key: bool,
) -> Result<Vec<u8>, ClientError> {
    let uses_definition_transfer = match &frame.req {
        Request::TaskDefinitionApply(args) => args.definition.input.input_transfer.is_some(),
        Request::AgentDefinitionApply(args) => args.definition.input.input_transfer.is_some(),
        _ => false,
    };
    let rule = if uses_definition_transfer {
        // E394: a transfer-backed apply is never eligible for reconciliation.
        KeyRule::Ignored
    } else {
        key_rule(frame.req.name(), frame.req.class())
    };
    match rule {
        KeyRule::Applies if auto_key && frame.key.is_none() => frame.key = Some(new_key()?),
        KeyRule::Refused if frame.key.is_some() => {
            return Err(ClientError::InvalidArguments(
                "a request key cannot be used with this operation".into(),
            ));
        }
        KeyRule::Ignored => frame.key = None,
        _ => {}
    }
    ndjson::encode(frame, MAX_FRAME_BYTES)
        .map_err(|_| ClientError::InvalidArguments("invalid protocol 3 request frame".into()))
}

async fn invoke_inner(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    mut frame: RequestFrame3,
    clock: &dyn Clock,
    mut connect: impl Connect,
) -> Result<OkFrame3, ClientError> {
    let bytes = prepare_request_frame(&mut frame, true)?;
    let keyed = frame.key.is_some();
    let read = frame.req.class() == OpClass::Read;
    let unknown = || ClientError::from(project.failure(NoDaemonDetail::RequestOutcomeUnknown));
    let mut budget = Budget { clock, start: None };
    'attempt: for resend in [false, true] {
        let session = async {
            let (stream, pid) = connect.connect().await?;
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
        .await;
        let (mut io, mut writer, _) =
            session.map_err(|error| if resend { unknown() } else { error })?;

        // A key this invocation generated cannot have been stored before this
        // write; a key the caller supplied may have been, and then the budget
        // counts from the wrong start. The budget starts here. Each poll of a
        // resend's write needs the sampled check, with the remaining write
        // timeout reserved, to pass first; that promises no completion,
        // delivery or evaluation before the key expires. A failed, stalled or
        // stopped write cannot prove whether the frame was handed off (a full
        // frame may already have been), and the stream is dropped with the error.
        if !resend && keyed {
            budget.start();
        }
        send_frame(&mut writer, &bytes, resend.then_some(&budget))
            .await
            .map_err(|_| unknown())?;

        let mut parts = read_reply::Parts::default();
        loop {
            let reply = match io.read_line(MAX_FRAME_BYTES).await {
                Ok(Some(reply)) => reply,
                outcome => {
                    // Only a disconnect after the write may be answered by a resend.
                    let lost = match &outcome {
                        Ok(None) | Err(CodecError::Unterminated) => true,
                        Err(CodecError::Io(error)) => matches!(
                            error.kind(),
                            ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
                        ),
                        _ => false,
                    };
                    if lost && keyed && !resend && budget.allows(WRITE_TIMEOUT) {
                        continue 'attempt;
                    }
                    return Err(unknown());
                }
            };
            match decode_server_frame(&reply) {
                // A part of a change is no frame this client knows.
                Some(ServerFrame3::Part(frame_part)) if read && frame_part.id == frame.id => {
                    parts.push(frame_part.part).map_err(|_| unknown())?;
                }
                Some(ServerFrame3::Ok(ok)) if ok.id == frame.id => {
                    if ok.replayed && !keyed {
                        return Err(unknown());
                    }
                    // Classify the reply to a resend: a replay is returned whenever
                    // it comes; a fresh application only if it arrives while the
                    // budget allows; a later one is unknown. This is the client's
                    // reading of its own clocks. That a replay is the first
                    // attempt's result, or that an early application means the first
                    // attempt did not commit, also needs the daemon's key scope,
                    // expiry and atomic commit to be authoritative, which nothing
                    // here proves.
                    if !resend || ok.replayed || budget.allows(Duration::ZERO) {
                        return if read {
                            parts.finish(ok).map_err(|_| unknown())
                        } else {
                            Ok(ok)
                        };
                    }
                    return Err(unknown());
                }
                Some(ServerFrame3::Err(err)) if err.id == frame.id => {
                    // The daemon refuses before it looks a key up (R134), so a refusal
                    // of the resend says nothing about the first attempt.
                    return Err(if resend {
                        unknown()
                    } else {
                        ClientError::Remote(err.err)
                    });
                }
                _ => return Err(unknown()),
            }
        }
    }
    Err(unknown())
}

pub(crate) fn new_key() -> Result<RequestKey, ClientError> {
    // Use the OS random source and the crate's existing base64 codec.
    let mut bytes = [0; 24];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|_| ClientError::InvalidArguments("cannot generate a request key".into()))?;
    RequestKey::new(URL_SAFE_NO_PAD.encode(bytes))
        .map_err(|error| ClientError::InvalidArguments(error.to_string()))
}

#[cfg(test)]
mod tests;
