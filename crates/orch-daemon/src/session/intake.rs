//! The startup intake: the one front end of a daemon that is not READY yet, so
//! that the owner's Stop gets through while ordinary clients wait. The composer
//! binds the endpoint and joins it; no daemon start runs that composer yet.
//!
//! ```text
//! kernel peer uid == euid (before reading a byte) → one of 16 places, else the oldest goes
//!  → hello ≤16 KiB within 1 s → project dev/ino
//!     stop    → admission → welcome accepted, if the ledger admits it
//!                         → welcome completed | reject stop_failed with the lines
//!                         no place to watch it: closed without a frame
//!     session → waiting list of 64, no welcome → READY: the server | Stop: closed
//! ```
//!
//! A caller of a Stop has one cutoff, fixed by T0: from that instant nothing is
//! written to it and its connection is closed, a cut frame included.
//!
//! A place is held only until the first whole frame, so neither silent nor
//! waiting clients shut a Stop out. Another process of the same user can still
//! flood the places and delay one; it has the owner's rights anyway, and a
//! signal still works. The intake keeps no runtime and no server alive.
//!
//! The intake accepts a frame when the frame's task claims its place under the
//! intake's mutex. That the transport has finished reading it is not yet
//! acceptance: until the claim the connection still counts as silent, and a
//! newer one may take its place. A claimed frame cannot be evicted.
//!
//! Owed by the composer before first use: a bound on refusals and handovers
//! that does not depend on Stop.
//!
//! On every way out the composer releases both locks last: the endpoint
//! removed and the engine's stop ended, the outcome published where a reply is
//! owed (to callers already connected), then [`Intake::close_within`], and only
//! then the release. While a removal is still running past the bound of the
//! replies, or anything else past the stop's bound from T0, the callers are
//! told that the stop failed, and the locks stay held.

#![allow(
    dead_code,
    reason = "the composer that joins the startup intake has no daemon caller yet"
)]

use super::{
    Peer, Server, ServerConfig, TrackerToken, bounded, codec_category, lock, reply_frame,
    until_set, wire_path,
};
use crate::composition::Custody;
use crate::listener::peer_of;
use orch_proto::frame::limits;
use orch_proto::handshake::{
    HandshakeReply, HelloFrame, Intent, MAX_HANDSHAKE_BYTES, Reject, RejectCode, StopState, Welcome,
};
use orch_proto::ndjson::{self, FrameReader};
use std::collections::BTreeMap;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep_until, timeout, timeout_at};

/// Connections whose first frame has not arrived.
const PLACES: usize = limits::PRE_HANDSHAKE_SLOTS;
/// Sessions that wait for READY.
const WAITING: usize = limits::MAX_SESSIONS;
const FIRST_FRAME_LIMIT: Duration = Duration::from_secs(1);
/// Bounds each reply, so that a client that does not read holds nothing up.
const REPLY_LIMIT: Duration = Duration::from_secs(1);
/// What a waiting client may send ahead before it is no longer read.
const EARLY_BYTES: usize = MAX_HANDSHAKE_BYTES;
/// How often a client that is no longer read is checked for a hang-up.
const HANG_UP_CHECK: Duration = Duration::from_millis(100);

/// The ledger's settled word, by the names of the lines that did not end Done.
/// Both lists empty: the stop was clean.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Settled {
    pub(crate) failed: Vec<&'static str>,
    pub(crate) missed: Vec<&'static str>,
}

/// How far an admitted Stop is, as one attached caller may be told.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StopProgress {
    /// The ledger admitted `Accepted` with this caller on its list.
    pub(crate) accepted: bool,
    /// Set once and never changed.
    pub(crate) settled: Option<Settled>,
}

/// One caller of a Stop, attached to it.
pub(crate) struct Attached {
    pub(crate) progress: watch::Receiver<StopProgress>,
    /// Fixed by T0, so the same for every caller of one stop, whatever has or
    /// has not been settled or sent by then.
    pub(crate) cutoff: Instant,
}

/// The composer's side of an owner's Stop.
pub(crate) trait StopAdmission: Send + Sync + 'static {
    /// Admit a Stop and attach the caller. The first authorized Stop is
    /// published before this returns and before any lock; later calls change
    /// nothing. `None`: no place is left to watch it, so the caller gets no
    /// frame, and the stop goes on.
    fn admit(&self) -> Option<Attached>;
}

#[derive(Default)]
enum Phase {
    #[default]
    Starting,
    Ready(Weak<Server>),
    Stopped,
}

/// Everything that one mutex decides.
#[derive(Default)]
struct State {
    phase: Phase,
    closed: bool,
    next: u64,
    /// Connections whose first frame is not claimed, oldest first. Dropping a
    /// sender evicts its connection.
    places: BTreeMap<u64, oneshot::Sender<()>>,
    /// Sessions that await READY. Dropping a sender closes its connection.
    waiting: BTreeMap<u64, oneshot::Sender<TrackerToken>>,
    tasks: JoinSet<()>,
    custody: Option<Custody>,
}

// The tuple drops the listener or stream future first even if Tokio cancels
// before the first poll. Once polled, the awaited future drops before custody.
async fn under_custody(work: (impl Future<Output = ()>, Option<Custody>)) {
    let (task, custody) = work;
    task.await;
    drop(custody);
}

pub(crate) struct Intake {
    config: ServerConfig,
    admission: Arc<dyn StopAdmission>,
    state: Mutex<State>,
    closed: watch::Sender<bool>,
    reply_cutoff: watch::Sender<Option<Instant>>,
    #[cfg(test)]
    before_claim: Mutex<Option<Pause>>,
    #[cfg(test)]
    cutoff_trace: Mutex<Option<Arc<CutoffTrace>>>,
}

/// Reports that a whole first frame has been read, then waits for the test
/// before the claim.
#[cfg(test)]
type Pause = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[cfg(test)]
pub(crate) use cutoff_observation::{CutoffTrace, trace_wait};

#[cfg(test)]
mod cutoff_observation {
    use super::{Arc, Context, Instant, Mutex, lock};
    use std::fmt::Write as _;
    use std::future::Future;
    use std::time::Duration;

    /// Private trace for one synthetic connection. Store events in memory so CI
    /// output cannot block either side of the watchdog race.
    pub(crate) struct CutoffTrace {
        origin: Instant,
        events: Mutex<(Vec<CutoffEvent>, usize)>,
    }

    type CutoffEvent = (Duration, &'static str, Option<Duration>);

    impl CutoffTrace {
        pub(crate) fn new() -> Self {
            Self {
                origin: Instant::now(),
                events: Mutex::new((Vec::with_capacity(128), 0)),
            }
        }

        pub(crate) fn record(&self, event: &'static str, deadline: Option<Instant>) {
            let mut events = lock(&self.events);
            if events.0.len() == 128 {
                events.1 += 1;
                return;
            }
            events.0.push((
                self.origin.elapsed(),
                event,
                deadline.map(|by| by.duration_since(self.origin)),
            ));
        }

        pub(crate) fn format_report(&self, separator: &str) -> String {
            let events = lock(&self.events);
            let mut report = String::new();
            for (sequence, (elapsed, event, deadline)) in events.0.iter().enumerate() {
                write!(
                    report,
                    "new-1 {sequence:03} +{elapsed:?} {event} deadline={deadline:?}{separator}"
                )
                .expect("format cutoff event");
            }
            write!(report, "new-1 omitted={}", events.1).expect("format cutoff omission count");
            report
        }

        pub(crate) fn report(&self) {
            eprintln!("{}", self.format_report("\n"));
        }

        /// The latest deadline the intake installed, even before a close.
        pub(crate) fn latest_installed_cutoff(&self) -> Option<Instant> {
            let events = lock(&self.events);
            let &(_, _, deadline) = events
                .0
                .iter()
                .rfind(|&&(_, event, _)| event == "installed minimum")?;
            Some(self.origin + deadline?)
        }

        /// Find the installed deadline that the connection actually selected.
        pub(crate) fn selected_installed_cutoff(&self) -> Option<Instant> {
            let events = lock(&self.events);
            let selected = events
                .0
                .iter()
                .position(|&(_, event, _)| event == "cutoff selected")?;
            let before_selection = &events.0[..selected];
            let (_, _, deadline) = before_selection
                .iter()
                .rfind(|&&(_, event, _)| event == "cutoff poll")?;
            let deadline = (*deadline)?;
            before_selection
                .iter()
                .any(|&(_, event, installed)| {
                    event == "installed minimum" && installed == Some(deadline)
                })
                .then_some(self.origin + deadline)
        }
    }

    struct TraceWake {
        trace: Arc<CutoffTrace>,
        event: &'static str,
        deadline: Option<Instant>,
        original: std::task::Waker,
    }

    impl std::task::Wake for TraceWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.trace.record(self.event, self.deadline);
            self.original.wake_by_ref();
        }
    }

    pub(crate) async fn trace_wait<F: Future>(
        future: F,
        trace: &Arc<CutoffTrace>,
        poll: &'static str,
        wake: &'static str,
        deadline: Option<Instant>,
    ) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut observer: Option<Arc<TraceWake>> = None;
        std::future::poll_fn(|cx| {
            trace.record(poll, deadline);
            let next = match observer.take() {
                Some(existing) if existing.original.will_wake(cx.waker()) => existing,
                _ => Arc::new(TraceWake {
                    trace: Arc::clone(trace),
                    event: wake,
                    deadline,
                    original: cx.waker().clone(),
                }),
            };
            let waker = std::task::Waker::from(Arc::clone(observer.insert(next)));
            future.as_mut().poll(&mut Context::from_waker(&waker))
        })
        .await
    }
}

impl Intake {
    pub(crate) fn new(
        config: ServerConfig,
        admission: Arc<dyn StopAdmission>,
        custody: Option<Custody>,
    ) -> Arc<Self> {
        Arc::new(Intake {
            config,
            admission,
            state: Mutex::new(State {
                custody,
                ..State::default()
            }),
            closed: watch::channel(false).0,
            reply_cutoff: watch::channel(None).0,
            #[cfg(test)]
            before_claim: Mutex::default(),
            #[cfg(test)]
            cutoff_trace: Mutex::default(),
        })
    }

    /// The one accept loop, from before the build until [`Self::close`].
    pub(crate) fn listen(self: &Arc<Self>, listener: UnixListener) {
        let intake = Arc::clone(self);
        let mut closed = self.closed.subscribe();
        let mut state = lock(&self.state);
        if state.closed {
            return;
        }
        let custody = state.custody.clone();
        let accept = async move {
            loop {
                tokio::select! {
                    biased;
                    () = until_set(&mut closed) => return,
                    accepted = listener.accept() => match accepted {
                        Ok((stream, _)) => {
                            let peer = peer_of(&stream);
                            intake.admit(stream, peer);
                        }
                        Err(error) => {
                            // EMFILE and friends: back off rather than spin.
                            tracing::debug!(kind = ?error.kind(), "accept failed");
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    },
                }
            }
        };
        state.tasks.spawn(under_custody((accept, custody)));
    }

    /// Mount one connection. The kernel peer uid is checked before any byte
    /// is read or written: a different or unavailable uid is closed silently.
    pub(crate) fn admit<S>(self: &Arc<Self>, stream: S, peer: Peer)
    where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        self.admit_connection(
            stream,
            peer,
            #[cfg(test)]
            None,
        );
    }

    #[cfg(test)]
    pub(crate) fn admit_observed(
        self: &Arc<Self>,
        stream: impl AsyncRead + AsyncWrite + Send + Unpin + 'static,
        peer: Peer,
        trace: Arc<CutoffTrace>,
    ) {
        *lock(&self.cutoff_trace) = Some(Arc::clone(&trace));
        self.admit_connection(stream, peer, Some(trace));
    }

    fn admit_connection<S>(
        self: &Arc<Self>,
        stream: S,
        peer: Peer,
        #[cfg(test)] trace: Option<Arc<CutoffTrace>>,
    ) where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        if peer.uid != Some(self.config.euid) {
            tracing::debug!(peer_uid = ?peer.uid, peer_pid = ?peer.pid, "peer credential rejected");
            return;
        }
        let mut state = lock(&self.state);
        if state.closed {
            return;
        }
        if state.places.len() >= PLACES {
            state.places.pop_first();
        }
        let id = state.next;
        state.next += 1;
        let (place, evicted) = oneshot::channel();
        state.places.insert(id, place);
        while state.tasks.try_join_next().is_some() {}
        let custody = state.custody.clone();
        let task = Arc::clone(self).first_frame(id, stream, peer, evicted, custody.clone());
        let mut cutoff = self.reply_cutoff.subscribe();
        let connection = async move {
            tokio::select! {
                biased;
                () = reply_cutoff(
                    &mut cutoff,
                    #[cfg(test)]
                    trace.as_ref(),
                ) => {
                    #[cfg(test)]
                    if let Some(trace) = &trace {
                        trace.record("cutoff selected", None);
                    }
                }
                () = task => {
                    #[cfg(test)]
                    if let Some(trace) = &trace {
                        trace.record("session selected", None);
                    }
                }
            }
        };
        state.tasks.spawn(under_custody((connection, custody)));
    }

    /// The latch gives all writers one absolute deadline, shortened when the
    /// outcome becomes available. Repeated publication cannot extend it.
    pub(crate) fn limit_replies(&self, cutoff: Instant) {
        #[cfg(test)]
        let trace = lock(&self.cutoff_trace).clone();
        self.reply_cutoff.send_if_modified(|current| {
            if current.is_some_and(|previous| previous <= cutoff) {
                #[cfg(test)]
                if let Some(trace) = &trace {
                    trace.record("retained minimum", *current);
                }
                return false;
            }
            *current = Some(cutoff);
            #[cfg(test)]
            if let Some(trace) = &trace {
                trace.record("installed minimum", *current);
            }
            true
        });
    }

    /// A Stop is admitted, whatever its source: nobody gets a session.
    pub(crate) fn stop(&self) {
        let mut state = lock(&self.state);
        state.phase = Phase::Stopped;
        state.waiting.clear();
    }

    /// READY: hand the waiting sessions to `server`, and later ones as they
    /// come. `false` if a Stop won or READY was already given; nothing is
    /// handed over then.
    pub(crate) fn ready(&self, server: &Arc<Server>) -> bool {
        let mut state = lock(&self.state);
        if !matches!(state.phase, Phase::Starting) {
            return false;
        }
        state.phase = Phase::Ready(Arc::downgrade(server));
        for hand_over in std::mem::take(&mut state.waiting).into_values() {
            // Entered here, so the server counts the session from now on.
            let _ = hand_over.send(server.enter());
        }
        true
    }

    /// End the accept loop and every connection that was not handed over. On
    /// return the listener is closed, and the endpoint may be removed.
    ///
    /// The one owner of the shutdown calls this once and awaits it to the end:
    /// a second call does not wait for the first, and dropping the future
    /// aborts replies that are still being written. It also cuts the
    /// observers. A caller of a Stop settled before this call still gets its
    /// reply; an outcome published later reaches nobody.
    pub(crate) async fn close(&self) {
        let mut tasks = self.cut();
        while tasks.join_next().await.is_some() {}
    }

    /// [`Self::close`], but what has not ended within `bound` is aborted and
    /// joined. On return no task of the intake is left, so nothing of it writes
    /// to a connection or listens any more.
    /// The cut is synchronous so dropping an unpolled close still aborts all
    /// tasks. Each task holds custody until its listener or stream is dropped.
    pub(crate) fn close_within(&self, bound: Duration) -> impl Future<Output = ()> + use<> {
        let mut tasks = self.cut();
        let mut cutoff = self.reply_cutoff.subscribe();
        async move {
            let deadline = Instant::now() + bound;
            tokio::select! {
                biased;
                () = reply_cutoff(
                    &mut cutoff,
                    #[cfg(test)]
                    None,
                ) => {}
                () = sleep_until(deadline) => {}
                () = async { while tasks.join_next().await.is_some() {} } => return,
            }
            tasks.shutdown().await;
        }
    }

    /// Admits nothing more and tells every task to end. The caller joins them.
    fn cut(&self) -> JoinSet<()> {
        let tasks = {
            let mut state = lock(&self.state);
            state.closed = true;
            state.phase = Phase::Stopped;
            state.places.clear();
            state.waiting.clear();
            state.custody = None;
            std::mem::take(&mut state.tasks)
        };
        self.closed.send_replace(true);
        tasks
    }

    async fn first_frame<S>(
        self: Arc<Self>,
        id: u64,
        stream: S,
        peer: Peer,
        evicted: oneshot::Receiver<()>,
        custody: Option<Custody>,
    ) where
        S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (read, write) = tokio::io::split(stream);
        let mut write = ReplyWriter {
            write: Box::new(write),
            cutoff: self.reply_cutoff.subscribe(),
            _custody: custody,
        };
        let mut reader = FrameReader::new(BufReader::new(read));
        let line = tokio::select! {
            biased;
            _ = evicted => return,
            line = timeout(
                FIRST_FRAME_LIMIT,
                reader.read_line(MAX_HANDSHAKE_BYTES),
            ) => line,
        };
        #[cfg(test)]
        self.pause_before_claim(matches!(line, Ok(Ok(Some(_)))))
            .await;
        // A whole frame and an eviction are decided by the same mutex:
        // whichever takes the place first wins.
        if lock(&self.state).places.remove(&id).is_none() {
            return;
        }
        let line = match line {
            Ok(Ok(Some(line))) => line,
            Ok(Ok(None)) => return,
            Ok(Err(error)) => {
                tracing::debug!(error = %codec_category(&error), "handshake frame rejected");
                let reply = refusal(RejectCode::HandshakeFailed, &error.to_string());
                send(&mut write, &reply).await;
                return;
            }
            Err(_) => {
                let reply = refusal(RejectCode::HandshakeFailed, "handshake deadline exceeded");
                send(&mut write, &reply).await;
                return;
            }
        };
        let hello = match ndjson::decode::<HelloFrame>(&line) {
            Ok(frame) => frame.hello,
            Err(error) => {
                tracing::debug!(error = %codec_category(&error), "hello rejected");
                let reply = refusal(RejectCode::HandshakeFailed, &error.to_string());
                send(&mut write, &reply).await;
                return;
            }
        };
        if hello.project_id != self.config.project_id {
            let reply = HandshakeReply::reject(Reject {
                code: RejectCode::WrongProject,
                message: bounded("this daemon serves a different project"),
                sessions: None,
                cap: None,
                project_root: Some(wire_path(&self.config.project_root)),
            });
            send(&mut write, &reply).await;
            return;
        }
        if hello.intent == Intent::Stop {
            // Stop is honoured whatever the versions.
            let compatible = hello.protocol == self.config.protocol
                && hello.binary.as_str() == self.config.binary;
            self.stop_caller(write, compatible, peer).await;
        } else {
            self.await_ready(id, line, reader.into_inner(), write, peer)
                .await;
        }
    }

    async fn stop_caller<W>(&self, mut write: W, compatible: bool, peer: Peer)
    where
        W: AsyncWrite + Unpin,
    {
        // The admission publishes T0 before any lock of ours is taken.
        let admitted = self.admission.admit();
        self.stop();
        tracing::info!(peer_pid = ?peer.pid, "stop intent admitted");
        // A caller that cannot attach gets no frame, so its client reports the
        // outcome as unknown (controls, rule 2 point 15).
        let Some(Attached {
            mut progress,
            cutoff,
        }) = admitted
        else {
            return;
        };
        let mut closed = self.closed.subscribe();
        // The cutoff bounds both waits and both writes. Each return drops the
        // connection.
        let first = told(&mut progress, &mut closed, |p| {
            p.accepted || p.settled.is_some()
        });
        let Ok(Some(first)) = timeout_at(cutoff, first).await else {
            return;
        };
        // `Accepted` only by the ledger's leave, and before the outcome or not
        // at all. A cut reply ends the connection: nothing may follow it.
        if first.accepted {
            let accepted = self.welcome(compatible, StopState::Accepted);
            if !send_before(&mut write, &accepted, cutoff).await {
                return;
            }
        }
        let outcome = told(&mut progress, &mut closed, |p| p.settled.is_some());
        let Ok(Some(StopProgress {
            settled: Some(settled),
            ..
        })) = timeout_at(cutoff, outcome).await
        else {
            return;
        };
        let reply = if settled == Settled::default() {
            self.welcome(compatible, StopState::Completed)
        } else {
            refusal(RejectCode::StopFailed, &incomplete(&settled))
        };
        send_before(&mut write, &reply, cutoff).await;
    }

    /// Wait for READY with no welcome and no place. What the client sends ahead
    /// is kept for the server. Reading it shows a hang-up; once the read-ahead
    /// is full, a look at the write side does.
    async fn await_ready<R, W>(
        &self,
        id: u64,
        hello: Vec<u8>,
        mut reader: BufReader<R>,
        mut write: W,
        peer: Peer,
    ) where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let (hand_over, mut handed) = oneshot::channel();
        let full = {
            let mut state = lock(&self.state);
            let State { phase, waiting, .. } = &mut *state;
            match phase {
                Phase::Starting if waiting.len() < WAITING => {
                    waiting.insert(id, hand_over);
                    false
                }
                Phase::Starting => true,
                Phase::Ready(server) => {
                    let Some(server) = server.upgrade() else {
                        return;
                    };
                    let _ = hand_over.send(server.enter());
                    false
                }
                Phase::Stopped => return,
            }
        };
        if full {
            let reply = busy("session capacity is full", u32::try_from(WAITING).ok());
            send(&mut write, &reply).await;
            return;
        }
        let mut early = Vec::new();
        let token = loop {
            let room = EARLY_BYTES - early.len();
            tokio::select! {
                biased;
                token = &mut handed => match token {
                    Ok(token) => break token,
                    Err(_) => return,
                },
                read = async {
                    (&mut reader).take(room as u64).read_buf(&mut early).await
                }, if room > 0 => {
                    if matches!(read, Ok(0) | Err(_)) {
                        lock(&self.state).waiting.remove(&id);
                        return;
                    }
                }
                // Full: nothing more is read, so no end of file arrives. A
                // write of no bytes sends nothing and fails once the client
                // has closed.
                probe = async {
                    tokio::time::sleep(HANG_UP_CHECK).await;
                    write.write(&[]).await
                }, if room == 0 => {
                    if probe.is_err() {
                        lock(&self.state).waiting.remove(&id);
                        return;
                    }
                }
            }
        };
        let server = Arc::clone(&token.0);
        if *server.drain.borrow() {
            return;
        }
        // The server reads the connection from its first byte, so a session
        // handed over is treated like one that reaches a READY daemon.
        let mut replay = hello;
        replay.push(b'\n');
        replay.append(&mut early);
        let stream = tokio::io::join(std::io::Cursor::new(replay).chain(reader), write);
        // The handshake bound was applied here: the slot is this one's own.
        let Ok(slot) = Arc::new(Semaphore::new(1)).try_acquire_owned() else {
            return;
        };
        // Keep handed-over connections in the intake's task set. Its close
        // can then join the actual writer before composition releases custody.
        server.run(stream, peer, slot).await;
        drop(token);
    }

    fn welcome(&self, compatible: bool, stop_state: StopState) -> HandshakeReply {
        HandshakeReply::welcome(Welcome {
            protocol: self.config.protocol,
            binary: bounded(&self.config.binary),
            project_root: wire_path(&self.config.project_root),
            project_id: self.config.project_id,
            instance: bounded(&self.config.instance),
            pid: self.config.pid,
            compatible,
            stop_state: Some(stop_state),
        })
    }

    #[cfg(test)]
    pub(crate) fn registrations(&self) -> (usize, usize) {
        let state = lock(&self.state);
        (state.places.len(), state.waiting.len())
    }

    #[cfg(test)]
    pub(crate) async fn wait_closed(&self) {
        until_set(&mut self.closed.subscribe()).await;
    }

    /// Holds the next whole first frame, read and not yet claimed: the receiver
    /// says that it has been read, and the sender lets the claim happen.
    #[cfg(test)]
    pub(crate) fn pause_before_next_claim(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, arrival) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *lock(&self.before_claim) = Some((arrived, resumed));
        (arrival, resume)
    }

    #[cfg(test)]
    async fn pause_before_claim(&self, whole_frame: bool) {
        // A read that failed or timed out leaves the pause for a later frame.
        if !whole_frame {
            return;
        }
        let pause = lock(&self.before_claim).take();
        if let Some((arrived, resume)) = pause {
            arrived.send(()).expect("the test waits to arrive");
            resume.await.expect("the test resumes the claim");
        }
    }
}

/// The composer's next word. What it has already said is delivered even while
/// the intake closes. `None`: there will be none.
async fn told(
    progress: &mut watch::Receiver<StopProgress>,
    closed: &mut watch::Receiver<bool>,
    said: fn(&StopProgress) -> bool,
) -> Option<StopProgress> {
    tokio::select! {
        biased;
        word = async { progress.wait_for(said).await.ok().map(|word| word.clone()) } => word,
        () = until_set(closed) => None,
    }
}

/// The `stop_failed` text of an incomplete stop: every line by its name.
pub(crate) fn incomplete(settled: &Settled) -> String {
    let mut message = String::from("daemon cleanup was incomplete; recovery evidence is kept");
    for (label, lines) in [("failed", &settled.failed), ("missed", &settled.missed)] {
        if !lines.is_empty() {
            message.push_str("; ");
            message.push_str(label);
            message.push_str(": ");
            message.push_str(&lines.join(", "));
        }
    }
    message
}

fn refusal(code: RejectCode, message: &str) -> HandshakeReply {
    HandshakeReply::reject(Reject {
        code,
        message: bounded(message),
        sessions: None,
        cap: None,
        project_root: None,
    })
}

fn busy(message: &str, cap: Option<u32>) -> HandshakeReply {
    HandshakeReply::reject(Reject {
        code: RejectCode::Busy,
        message: bounded(message),
        sessions: cap,
        cap,
        project_root: None,
    })
}

/// Observe a deadline even when an idle socket has no I/O to wake it.
async fn reply_cutoff(
    cutoff: &mut watch::Receiver<Option<Instant>>,
    #[cfg(test)] trace: Option<&Arc<CutoffTrace>>,
) {
    loop {
        let deadline = *cutoff.borrow_and_update();
        #[cfg(test)]
        if let Some(trace) = trace {
            trace.record("cutoff poll", deadline);
        }
        let elapsed = async {
            match deadline {
                Some(deadline) if Instant::now() < deadline => {
                    let sleep = sleep_until(deadline);
                    #[cfg(test)]
                    if let Some(trace) = trace {
                        trace_wait(
                            sleep,
                            trace,
                            "deadline poll",
                            "deadline wake",
                            Some(deadline),
                        )
                        .await;
                        return;
                    }
                    sleep.await;
                }
                Some(_) =>
                {
                    #[cfg(test)]
                    if let Some(trace) = trace {
                        trace.record("deadline already elapsed on poll", deadline);
                    }
                }
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = elapsed => return,
            changed = cutoff.changed() => {
                #[cfg(test)]
                if let Some(trace) = trace {
                    trace.record(
                        if changed.is_ok() { "watch change received" } else { "watch closed" },
                        *cutoff.borrow(),
                    );
                }
                if changed.is_err() {
                    return;
                }
            }
        }
    }
}

/// Check the clock on each write poll, including one woken by a peer at the
/// cutoff before the timer has been polled. The stream drops before custody.
struct ReplyWriter {
    write: Box<dyn AsyncWrite + Send + Unpin>,
    cutoff: watch::Receiver<Option<Instant>>,
    _custody: Option<Custody>,
}

impl ReplyWriter {
    fn check(&self) -> io::Result<()> {
        if self.cutoff.borrow().is_some_and(|by| Instant::now() >= by) {
            return Err(io::Error::from(io::ErrorKind::TimedOut));
        }
        Ok(())
    }
}

impl AsyncWrite for ReplyWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.check()?;
        Pin::new(&mut self.write).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check()?;
        Pin::new(&mut self.write).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.write).poll_shutdown(cx)
    }
}

/// Write one reply within its limit. `false`: give the connection up.
async fn send<W: AsyncWrite + Unpin>(write: &mut W, reply: &HandshakeReply) -> bool {
    send_before(write, reply, Instant::now() + REPLY_LIMIT).await
}

/// [`send`], with nothing written from `cutoff` on.
async fn send_before<W: AsyncWrite + Unpin>(
    write: &mut W,
    reply: &HandshakeReply,
    cutoff: Instant,
) -> bool {
    let by = cutoff.min(Instant::now() + REPLY_LIMIT);
    // A timer may not yet have fired for an instant that has passed, so the
    // clock is read before the first write and the timer is polled first.
    let sent = Instant::now() < by
        && tokio::select! {
            biased;
            () = sleep_until(by) => false,
            sent = reply_frame(write, reply) => sent.is_ok(),
        };
    if !sent {
        tracing::debug!("startup reply could not be written");
    }
    sent
}

#[cfg(test)]
mod tests {
    //! Each test drives the intake over invented streams and an invented
    //! project id. Only the handover tests start a daemon, on a new temporary
    //! project.

    use super::*;
    use crate::lifecycle::test_support::{TestDaemon, start};
    use orch_proto::bounded::BoundedString;
    use orch_proto::handshake::{
        Caller, CallerKind, HandshakeReply, Hello, HelloFrame, ProjectId, RejectCode, Reply,
        SessionMode, StopState,
    };
    use orch_proto::path::WirePath;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};
    use tokio::net::UnixStream;
    use tokio::sync::oneshot;
    use tokio::time::sleep;

    const PROJECT: ProjectId = ProjectId { dev: 7, ino: 11 };
    const OTHER: ProjectId = ProjectId { dev: 7, ino: 12 };
    const BOUND: Duration = Duration::from_secs(10);
    /// From the first admission to the cutoff of every caller.
    const CUTOFF: Duration = Duration::from_secs(20);

    /// A composer that does nothing by itself: each test says what its ledger
    /// allows.
    #[derive(Default)]
    struct Composer {
        admissions: AtomicUsize,
        progress: watch::Sender<StopProgress>,
        no_place: bool,
        cutoff: std::sync::OnceLock<Instant>,
    }

    impl Composer {
        fn admissions(&self) -> usize {
            self.admissions.load(Ordering::SeqCst)
        }

        fn accept(&self) {
            self.progress.send_modify(|p| p.accepted = true);
        }

        fn settle_as(&self, settled: Settled) {
            self.progress.send_modify(|p| p.settled = Some(settled));
        }

        fn settle_clean(&self) {
            self.settle_as(Settled::default());
        }
    }

    impl StopAdmission for Composer {
        fn admit(&self) -> Option<Attached> {
            self.admissions.fetch_add(1, Ordering::SeqCst);
            let cutoff = *self.cutoff.get_or_init(|| Instant::now() + CUTOFF);
            (!self.no_place).then(|| Attached {
                progress: self.progress.subscribe(),
                cutoff,
            })
        }
    }

    fn euid() -> u32 {
        nix::unistd::geteuid().as_raw()
    }

    fn owner() -> Peer {
        Peer {
            uid: Some(euid()),
            pid: None,
        }
    }

    fn config() -> ServerConfig {
        ServerConfig {
            project_root: "/invented/project".into(),
            project_id: PROJECT,
            instance: "intake-test".into(),
            pid: 4242,
            protocol: orch_proto::LOCAL_PROTOCOL,
            binary: orch_proto::BINARY_VERSION.into(),
            euid: euid(),
        }
    }

    fn intake_with(composer: Composer) -> (Arc<Intake>, Arc<Composer>) {
        let composer = Arc::new(composer);
        (Intake::new(config(), composer.clone(), None), composer)
    }

    fn intake() -> (Arc<Intake>, Arc<Composer>) {
        intake_with(Composer::default())
    }

    type Client = BufReader<DuplexStream>;

    fn connect_as(intake: &Arc<Intake>, peer: Peer, buffer: usize) -> Client {
        let (client, daemon) = tokio::io::duplex(buffer);
        intake.admit(daemon, peer);
        BufReader::new(client)
    }

    fn connect(intake: &Arc<Intake>) -> Client {
        connect_as(intake, owner(), 1024 * 1024)
    }

    fn root() -> WirePath {
        WirePath::new("/invented/project").expect("a short path")
    }

    fn session_hello(project: ProjectId) -> Hello {
        let caller = Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        };
        Hello::session(root(), project, &caller, SessionMode::Normal)
    }

    fn stop_hello(project: ProjectId) -> Hello {
        Hello::stop(root(), project)
    }

    /// Let every task run until all of them wait. Time is paused in the tests
    /// that rely on it, so it advances only when nothing can run.
    async fn settle() {
        sleep(Duration::from_millis(1)).await;
    }

    /// Write errors are ignored: a daemon that already closed is what several
    /// tests assert.
    async fn write<W: tokio::io::AsyncWrite + Unpin>(client: &mut W, line: &[u8]) {
        let _ = client.write_all(line).await;
        let _ = client.write_all(b"\n").await;
    }

    async fn send<W: tokio::io::AsyncWrite + Unpin>(client: &mut W, hello: Hello) {
        let frame = serde_json::to_vec(&HelloFrame { hello }).expect("a hello encodes");
        write(client, &frame).await;
    }

    /// A connection that has sent `hello` and been read.
    async fn hello(intake: &Arc<Intake>, hello: Hello) -> Client {
        let mut client = connect(intake);
        send(&mut client, hello).await;
        settle().await;
        client
    }

    async fn silent(intake: &Arc<Intake>, count: usize) -> Vec<Client> {
        let mut clients = Vec::new();
        for _ in 0..count {
            clients.push(connect(intake));
            settle().await;
        }
        clients
    }

    /// Still open, and nothing has arrived.
    async fn quiet(client: &mut Client) -> bool {
        timeout(Duration::from_millis(1), client.fill_buf())
            .await
            .is_err()
    }

    /// Everything that arrived before the close.
    async fn rest<R: tokio::io::AsyncRead + Unpin>(client: &mut R) -> Vec<u8> {
        let mut rest = Vec::new();
        timeout(BOUND, client.read_to_end(&mut rest))
            .await
            .expect("the connection closes")
            .expect("the close is clean");
        rest
    }

    async fn reply<R: tokio::io::AsyncBufRead + Unpin>(client: &mut R) -> Reply {
        let mut line = String::new();
        timeout(BOUND, client.read_line(&mut line))
            .await
            .expect("a reply in time")
            .expect("a readable reply");
        serde_json::from_str::<HandshakeReply>(&line)
            .expect("a handshake reply")
            .into_reply()
            .expect("exactly one of welcome and reject")
    }

    fn stop_state(reply: Reply) -> Option<StopState> {
        match reply {
            Reply::Welcome(welcome) => welcome.stop_state,
            Reply::Reject(reject) => panic!("expected a welcome, got {reject:?}"),
        }
    }

    fn reject_code(reply: Reply) -> RejectCode {
        match reply {
            Reply::Reject(reject) => reject.code,
            Reply::Welcome(welcome) => panic!("expected a reject, got {welcome:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_sessions_leave_every_intake_place_free() {
        for hung_up in [0, PLACES / 2] {
            let (intake, composer) = intake();
            // The oldest connection stays silent: it would be the first to go
            // if a waiting session kept a place.
            let mut silent = silent(&intake, 1).await;
            let mut sessions = Vec::new();
            for _ in 0..PLACES {
                sessions.push(hello(&intake, session_hello(PROJECT)).await);
            }
            sessions.truncate(PLACES - hung_up);
            settle().await;
            assert!(quiet(&mut silent[0]).await, "a session holds no place");
            for session in &mut sessions {
                assert!(quiet(session).await, "no welcome before READY");
            }

            let _stop = hello(&intake, stop_hello(PROJECT)).await;
            assert_eq!(composer.admissions(), 1);
            for session in &mut sessions {
                assert!(
                    rest(session).await.is_empty(),
                    "a Stop closes a waiting session without a byte"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_oldest_silent_connection_makes_room_for_stop() {
        let (intake, composer) = intake();
        let mut clients = silent(&intake, PLACES).await;
        // Half of them, the oldest included, hold part of a frame.
        for client in clients.iter_mut().step_by(2) {
            client
                .get_mut()
                .write_all(b"{\"hello\":")
                .await
                .expect("a partial frame is written");
        }
        settle().await;

        let _stop = hello(&intake, stop_hello(PROJECT)).await;
        assert_eq!(composer.admissions(), 1);
        assert!(
            rest(&mut clients[0]).await.is_empty(),
            "the oldest is closed"
        );
        for client in &mut clients[1..] {
            assert!(quiet(client).await, "only the oldest is closed");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_claimed_stop_is_never_evicted() {
        let (intake, composer) = intake();
        let mut stop = hello(&intake, stop_hello(PROJECT)).await;
        let _flood = silent(&intake, 2 * PLACES).await;
        composer.accept();
        assert_eq!(
            stop_state(reply(&mut stop).await),
            Some(StopState::Accepted)
        );
        composer.settle_clean();
        assert_eq!(
            stop_state(reply(&mut stop).await),
            Some(StopState::Completed)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_evicted_connection_has_no_effect() {
        let (intake, composer) = intake();
        let mut stop = silent(&intake, 1).await.remove(0);
        let _flood = silent(&intake, PLACES).await;
        send(&mut stop, stop_hello(PROJECT)).await;
        assert!(rest(&mut stop).await.is_empty());
        assert_eq!(composer.admissions(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_frame_that_loses_its_place_before_the_claim_has_no_effect() {
        let (intake, composer) = intake();
        let (arrived, arrival) = oneshot::channel();
        let (resume, resumed) = oneshot::channel();
        *intake.before_claim.lock().expect("claim hook") = Some((arrived, resumed));
        let mut stop = connect(&intake);
        send(&mut stop, stop_hello(PROJECT)).await;
        timeout(BOUND, arrival)
            .await
            .expect("the frame is read")
            .expect("the hook reports");

        // The frame is read and its place not yet claimed: eviction wins.
        let _flood = silent(&intake, PLACES).await;
        resume.send(()).expect("the intake waits");
        assert!(rest(&mut stop).await.is_empty());
        assert_eq!(composer.admissions(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn only_a_whole_first_frame_pauses_before_the_claim() {
        let (intake, composer) = intake();
        let (mut arrival, resume) = intake.pause_before_next_claim();
        let mut timed_out = connect(&intake);
        assert_eq!(
            reject_code(reply(&mut timed_out).await),
            RejectCode::HandshakeFailed,
            "a first frame that timed out is refused without a pause"
        );
        assert!(arrival.try_recv().is_err(), "no frame was read");

        let _stop = hello(&intake, stop_hello(PROJECT)).await;
        timeout(BOUND, arrival)
            .await
            .expect("the frame is read")
            .expect("the hook reports");
        assert_eq!(composer.admissions(), 0, "held before the claim");
        resume.send(()).expect("the intake waits");
        settle().await;
        assert_eq!(composer.admissions(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_uid_or_project_changes_nothing() {
        let (intake, composer) = intake();
        let mut places = silent(&intake, PLACES).await;
        for peer in [
            Peer {
                uid: Some(euid().wrapping_add(1)),
                pid: Some(1),
            },
            Peer {
                uid: None,
                pid: None,
            },
        ] {
            let mut client = connect_as(&intake, peer, 1024);
            send(&mut client, stop_hello(PROJECT)).await;
            assert!(rest(&mut client).await.is_empty(), "no byte for {peer:?}");
        }
        for client in &mut places {
            assert!(quiet(client).await, "a refused uid takes no place");
        }

        // One place free: a refused project must give it back.
        drop(places.pop());
        settle().await;
        for refused in [stop_hello(OTHER), session_hello(OTHER)] {
            let mut client = hello(&intake, refused).await;
            let Reply::Reject(reject) = reply(&mut client).await else {
                panic!("another project is refused");
            };
            assert_eq!(reject.code, RejectCode::WrongProject);
            assert_eq!(
                reject.project_root.expect("the served root").as_path(),
                std::path::Path::new("/invented/project")
            );
            assert!(rest(&mut client).await.is_empty());
        }
        places.extend(silent(&intake, 1).await);
        for client in &mut places {
            assert!(quiet(client).await, "no place was kept");
        }
        assert_eq!(composer.admissions(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_first_frame_is_bounded_in_time_and_size_and_must_be_a_hello() {
        let (intake, composer) = intake();
        let mut late = connect(&intake);
        sleep(FIRST_FRAME_LIMIT - Duration::from_millis(10)).await;
        assert!(quiet(&mut late).await);
        sleep(Duration::from_millis(20)).await;
        assert_eq!(
            reject_code(reply(&mut late).await),
            RejectCode::HandshakeFailed
        );
        assert!(rest(&mut late).await.is_empty());

        let oversize = vec![b'x'; MAX_HANDSHAKE_BYTES + 1];
        for frame in [b"not json".as_slice(), &oversize] {
            let mut client = connect(&intake);
            write(&mut client, frame).await;
            assert_eq!(
                reject_code(reply(&mut client).await),
                RejectCode::HandshakeFailed
            );
        }
        assert_eq!(composer.admissions(), 0);
    }

    /// Each kind of settled word, with the text of its refusal. `None`: clean.
    fn outcomes() -> [(Settled, Option<&'static str>); 4] {
        let settled = |failed: &[&'static str], missed: &[&'static str]| Settled {
            failed: failed.to_vec(),
            missed: missed.to_vec(),
        };
        [
            (settled(&[], &[]), None),
            (
                settled(&["build", "owed off"], &["writer lanes", "composition"]),
                Some(
                    "daemon cleanup was incomplete; recovery evidence is kept; \
                     failed: build, owed off; missed: writer lanes, composition",
                ),
            ),
            (
                settled(&["save in flight"], &[]),
                Some(
                    "daemon cleanup was incomplete; recovery evidence is kept; \
                     failed: save in flight",
                ),
            ),
            // Every line of the ledger: the longest text there is.
            (
                settled(
                    &[],
                    &[
                        "build",
                        "transport",
                        "seats and drain places",
                        "runs and reaping",
                        "finishes",
                        "disposals",
                        "owed off",
                        "save in flight",
                        "collectors and events",
                        "maintenance",
                        "reads",
                        "checkpoint call",
                        "writer lanes",
                        "storage close",
                        "composition",
                    ],
                ),
                Some(
                    "daemon cleanup was incomplete; recovery evidence is kept; \
                     missed: build, transport, seats and drain places, runs and reaping, \
                     finishes, disposals, owed off, save in flight, collectors and events, \
                     maintenance, reads, checkpoint call, writer lanes, storage close, \
                     composition",
                ),
            ),
        ]
    }

    fn assert_final(reply: Reply, refused: Option<&str>) {
        match (reply, refused) {
            (reply, None) => assert_eq!(stop_state(reply), Some(StopState::Completed)),
            (Reply::Reject(reject), Some(text)) => {
                assert_eq!(reject.code, RejectCode::StopFailed);
                assert_eq!(reject.message.as_str(), text);
            }
            (Reply::Welcome(welcome), Some(_)) => panic!("expected a reject, got {welcome:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn accepted_follows_the_ledger_and_the_final_reply_follows_the_outcome() {
        for (settled, refused) in outcomes() {
            let (intake, composer) = intake();
            let mut skewed = stop_hello(PROJECT);
            skewed.protocol += 1;
            skewed.binary = BoundedString::new("0.0.1").expect("short");
            let mut client = hello(&intake, skewed).await;
            assert_eq!(composer.admissions(), 1);
            assert!(quiet(&mut client).await, "nothing before the ledger admits");

            composer.accept();
            let Reply::Welcome(accepted) = reply(&mut client).await else {
                panic!("a Stop of any version is accepted");
            };
            assert!(!accepted.compatible);
            assert_eq!(accepted.stop_state, Some(StopState::Accepted));
            assert!(quiet(&mut client).await);

            composer.settle_as(settled);
            assert_final(reply(&mut client).await, refused);
            assert!(rest(&mut client).await.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_settled_before_accepted_gets_only_the_final_reply() {
        for (settled, refused) in outcomes() {
            let (intake, composer) = intake();
            let mut client = hello(&intake, stop_hello(PROJECT)).await;
            composer.settle_as(settled);
            assert_final(reply(&mut client).await, refused);
            assert!(rest(&mut client).await.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lost_reply_changes_nothing() {
        let (intake, composer) = intake();
        drop(hello(&intake, stop_hello(PROJECT)).await);
        composer.accept();
        composer.settle_clean();
        settle().await;
        assert_eq!(composer.admissions(), 1);
        timeout(BOUND, intake.close())
            .await
            .expect("nothing is left waiting");
    }

    #[tokio::test(start_paused = true)]
    async fn a_blocked_reply_is_abandoned_and_nothing_follows_it() {
        let (intake, composer) = intake();
        let mut client = connect_as(&intake, owner(), 8);
        send(&mut client, stop_hello(PROJECT)).await;
        settle().await;
        composer.accept();
        sleep(REPLY_LIMIT + Duration::from_millis(100)).await;
        composer.settle_clean();

        let sent = rest(&mut client).await;
        assert!(
            !sent.is_empty() && sent.len() <= 8,
            "only what fitted, with no second reply after a cut one: {}",
            String::from_utf8_lossy(&sent)
        );
        assert_eq!(composer.admissions(), 1);
    }

    /// A reply that is still being written when the bound of the close ends:
    /// its task has ended, and so dropped the connection, by the time the call
    /// returns. The one look below yields to no task, so an aborted writer that
    /// had not yet ended would leave it pending.
    #[tokio::test]
    async fn close_within_ends_a_blocked_writer_before_it_returns() {
        let (intake, composer) = intake();
        let mut client = connect_as(&intake, owner(), 8);
        send(&mut client, stop_hello(PROJECT)).await;
        composer.accept();
        let mut begun = [0u8; 1];
        timeout(BOUND, client.read_exact(&mut begun))
            .await
            .expect("`Accepted` is being written")
            .expect("its first byte");

        intake.close_within(Duration::from_millis(10)).await;

        let mut sent = Vec::new();
        let mut read = std::pin::pin!(tokio::task::coop::unconstrained(
            client.read_to_end(&mut sent)
        ));
        let end = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(std::future::Future::poll(read.as_mut(), cx))
        })
        .await;
        assert!(
            matches!(end, std::task::Poll::Ready(Ok(_))),
            "a writer of the intake is still there"
        );
    }

    /// A caller that holds its writer up, and a Stop accepted just before the
    /// cutoff: the connection it is left with, and the cutoff.
    async fn accepted_near_the_cutoff(
        intake: &Arc<Intake>,
        composer: &Composer,
    ) -> (Client, Instant) {
        let mut client = connect_as(intake, owner(), 8);
        send(&mut client, stop_hello(PROJECT)).await;
        settle().await;
        let cutoff = *composer.cutoff.get().expect("the Stop was admitted");
        sleep_until(cutoff - Duration::from_millis(500)).await;
        composer.accept();
        composer.settle_clean();
        (client, cutoff)
    }

    #[tokio::test(start_paused = true)]
    async fn a_reply_still_being_written_at_the_cutoff_is_cut_and_nothing_follows() {
        let (intake, composer) = intake();
        let (mut client, cutoff) = accepted_near_the_cutoff(&intake, &composer).await;
        // Inside the write's own limit, past the cutoff.
        sleep_until(cutoff + Duration::from_millis(200)).await;
        let sent = rest(&mut client).await;
        assert!(
            !sent.is_empty() && !sent.contains(&b'\n'),
            "only part of `Accepted`: {}",
            String::from_utf8_lossy(&sent)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_final_reply_has_no_time_of_its_own_past_the_cutoff() {
        let (intake, composer) = intake();
        let (mut client, cutoff) = accepted_near_the_cutoff(&intake, &composer).await;
        sleep_until(cutoff - Duration::from_millis(100)).await;
        assert_eq!(
            stop_state(reply(&mut client).await),
            Some(StopState::Accepted)
        );
        sleep_until(cutoff + Duration::from_millis(200)).await;
        let sent = rest(&mut client).await;
        assert!(
            !sent.contains(&b'\n'),
            "the final reply was completed past the cutoff: {}",
            String::from_utf8_lossy(&sent)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_cutoff_closes_an_unsettled_caller_and_answers_none_after_it() {
        let (intake, composer) = intake();
        let mut client = hello(&intake, stop_hello(PROJECT)).await;
        composer.accept();
        assert_eq!(
            stop_state(reply(&mut client).await),
            Some(StopState::Accepted)
        );
        let cutoff = *composer.cutoff.get().expect("the Stop was admitted");
        sleep_until(cutoff - Duration::from_millis(100)).await;
        assert!(quiet(&mut client).await, "open until the cutoff");
        assert!(rest(&mut client).await.is_empty());
        let closed = Instant::now();
        assert!(
            closed >= cutoff && closed < cutoff + Duration::from_millis(100),
            "closed at the cutoff: {:?} after it",
            closed.saturating_duration_since(cutoff)
        );

        composer.settle_clean();
        let mut late = hello(&intake, stop_hello(PROJECT)).await;
        assert!(rest(&mut late).await.is_empty(), "not one byte");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_with_no_place_to_watch_gets_no_frame_and_goes_on() {
        let (intake, composer) = intake_with(Composer {
            no_place: true,
            ..Composer::default()
        });
        let mut session = hello(&intake, session_hello(PROJECT)).await;
        let mut stop = hello(&intake, stop_hello(PROJECT)).await;
        assert!(rest(&mut stop).await.is_empty(), "not one byte");
        assert_eq!(composer.admissions(), 1);
        assert!(rest(&mut session).await.is_empty());
        let mut late = hello(&intake, session_hello(PROJECT)).await;
        assert!(rest(&mut late).await.is_empty(), "the stop goes on");
    }

    #[tokio::test(start_paused = true)]
    async fn the_waiting_list_is_bounded_and_a_hang_up_frees_its_entry() {
        let (intake, _composer) = intake();
        let mut sessions = Vec::new();
        for _ in 0..WAITING {
            sessions.push(hello(&intake, session_hello(PROJECT)).await);
        }
        let mut over = hello(&intake, session_hello(PROJECT)).await;
        let Reply::Reject(busy) = reply(&mut over).await else {
            panic!("the list is full");
        };
        assert_eq!(busy.code, RejectCode::Busy);
        let full = Some(WAITING as u32);
        assert_eq!((busy.sessions, busy.cap), (full, full));
        for session in &mut sessions {
            assert!(quiet(session).await);
        }

        // One client leaves, having sent bytes ahead: its entry is freed.
        let mut leaving = sessions.pop().expect("a waiting session");
        write(&mut leaving, b"early").await;
        drop(leaving);
        settle().await;
        let mut next = hello(&intake, session_hello(PROJECT)).await;
        assert!(quiet(&mut next).await, "a hang-up frees its entry");
    }

    fn waiting(intake: &Intake) -> usize {
        lock(&intake.state).waiting.len()
    }

    #[tokio::test(start_paused = true)]
    async fn a_hang_up_behind_a_full_read_ahead_frees_its_entry() {
        for ahead in [EARLY_BYTES, EARLY_BYTES + 1, 3 * EARLY_BYTES] {
            let (intake, _composer) = intake();
            let mut sessions = Vec::new();
            for _ in 0..WAITING {
                sessions.push(hello(&intake, session_hello(PROJECT)).await);
            }
            let mut leaving = sessions.pop().expect("a waiting session");
            leaving
                .write_all(&vec![b'x'; ahead])
                .await
                .expect("sent ahead");
            sleep(3 * HANG_UP_CHECK).await;
            assert!(quiet(&mut leaving).await, "the check sends nothing");
            let mut over = hello(&intake, session_hello(PROJECT)).await;
            assert_eq!(
                reject_code(reply(&mut over).await),
                RejectCode::Busy,
                "a live client keeps its entry"
            );

            drop(leaving);
            sleep(2 * HANG_UP_CHECK).await;
            let mut next = hello(&intake, session_hello(PROJECT)).await;
            assert!(
                quiet(&mut next).await,
                "a hang-up {ahead} bytes ahead frees its entry"
            );
            assert_eq!(waiting(&intake), WAITING);
        }
    }

    /// Real time and a real socket: the hang-up is the kernel's to tell.
    #[tokio::test]
    async fn a_closed_socket_is_seen_behind_unread_bytes() {
        let (intake, _composer) = intake();
        let (mut client, daemon) = UnixStream::pair().expect("an invented socket pair");
        intake.admit(daemon, owner());
        send(&mut client, session_hello(PROJECT)).await;
        client
            .write_all(&vec![b'x'; 2 * EARLY_BYTES])
            .await
            .expect("sent ahead");
        sleep(3 * HANG_UP_CHECK).await;
        assert_eq!(waiting(&intake), 1, "a live client keeps its entry");

        drop(client);
        timeout(BOUND, async {
            while waiting(&intake) != 0 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the closed socket frees its entry");
        intake.close().await;
    }

    #[tokio::test(start_paused = true)]
    async fn after_a_stop_from_elsewhere_no_session_waits() {
        let (intake, composer) = intake();
        let mut waiting = hello(&intake, session_hello(PROJECT)).await;
        intake.stop();
        assert!(rest(&mut waiting).await.is_empty());
        let mut late = hello(&intake, session_hello(PROJECT)).await;
        assert!(rest(&mut late).await.is_empty());
        // An owner can still attach to that stop.
        let mut stop = hello(&intake, stop_hello(PROJECT)).await;
        assert_eq!(composer.admissions(), 1);
        composer.settle_clean();
        assert_eq!(
            stop_state(reply(&mut stop).await),
            Some(StopState::Completed)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_drops_what_is_open_and_delivers_a_settled_stop() {
        let (intake, composer) = intake();
        let mut silent = silent(&intake, 1).await.remove(0);
        let mut waiting = hello(&intake, session_hello(PROJECT)).await;
        let mut stop = hello(&intake, stop_hello(PROJECT)).await;
        composer.accept();
        composer.settle_clean();
        timeout(BOUND, intake.close()).await.expect("close ends");

        assert_eq!(
            stop_state(reply(&mut stop).await),
            Some(StopState::Accepted)
        );
        assert_eq!(
            stop_state(reply(&mut stop).await),
            Some(StopState::Completed)
        );
        for client in [&mut silent, &mut waiting, &mut stop] {
            assert!(rest(client).await.is_empty());
        }
        let mut late = connect(&intake);
        send(&mut late, stop_hello(PROJECT)).await;
        assert!(
            rest(&mut late).await.is_empty(),
            "a closed intake admits nothing"
        );
        assert_eq!(composer.admissions(), 1);
    }

    #[tokio::test]
    async fn close_ends_the_accept_loop_and_an_unsettled_stop_watch() {
        let (intake, composer) = intake();
        let project = tempfile::tempdir().expect("invented project");
        let path = project.path().join("s");
        intake.listen(UnixListener::bind(&path).expect("bind an invented socket"));
        let dial = || async {
            UnixStream::connect(&path)
                .await
                .expect("the intake listens")
        };
        let mut silent = dial().await;
        let mut stop = dial().await;
        send(&mut stop, stop_hello(PROJECT)).await;
        timeout(BOUND, async {
            while composer.admissions() == 0 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the peer uid of the socket is the owner's");

        timeout(BOUND, intake.close()).await.expect("close ends");
        assert!(rest(&mut silent).await.is_empty());
        assert!(rest(&mut stop).await.is_empty());
        assert!(
            UnixStream::connect(&path).await.is_err(),
            "the listener is closed when close returns"
        );
    }

    fn server(daemon: &TestDaemon) -> Arc<Server> {
        Server::new(
            daemon.running.server.config.clone(),
            daemon.running.handler.clone(),
        )
    }

    /// Real time: the daemon fixture does its work on blocking threads. Long
    /// enough for some hang-up checks.
    async fn arrive() {
        sleep(3 * HANG_UP_CHECK).await;
    }

    async fn answer(client: &mut Client) -> serde_json::Value {
        let mut line = String::new();
        timeout(BOUND, client.read_line(&mut line))
            .await
            .expect("the request is answered")
            .expect("a readable answer");
        serde_json::from_str(&line).expect("a frame")
    }

    #[tokio::test]
    async fn ready_hands_the_waiting_sessions_over_once_with_their_early_bytes() {
        let daemon = start(false, None).await;
        let server = server(&daemon);
        let composer = Arc::new(Composer::default());
        let intake = Intake::new(server.config.clone(), composer, None);
        let project = server.config.project_id;

        // One sends a request ahead, one sends more than is read ahead. No
        // part of the long value repeats, so a lost or doubled piece shows.
        let long: String = (0..3 * EARLY_BYTES / 8)
            .map(|at| format!("{at:07} "))
            .collect();
        let mut early = Vec::new();
        for (key, value) in [("short", "v".to_owned()), ("long", long)] {
            let mut client = connect(&intake);
            send(&mut client, session_hello(project)).await;
            let request = format!(
                r#"{{"id":1,"req":{{"op":"context.set","args":{{"key":"{key}","value":"{value}"}}}}}}"#
            );
            write(&mut client, request.as_bytes()).await;
            early.push((client, key, value));
        }
        let mut skewed_hello = session_hello(project);
        skewed_hello.protocol += 1;
        let mut skewed = connect(&intake);
        send(&mut skewed, skewed_hello).await;
        arrive().await;
        for client in early
            .iter_mut()
            .map(|(client, ..)| client)
            .chain([&mut skewed])
        {
            assert!(quiet(client).await, "no welcome before READY");
        }

        assert!(intake.ready(&server));
        assert!(!intake.ready(&server), "the list is handed over once");
        for (client, key, value) in &mut early {
            let Reply::Welcome(welcome) = reply(client).await else {
                panic!("a waiting session is welcomed");
            };
            assert!(welcome.compatible);
            let answer = answer(client).await;
            assert_eq!(answer["id"], 1);
            assert!(answer.get("ok").is_some(), "{answer}");

            let request =
                format!(r#"{{"id":2,"req":{{"op":"context.get","args":{{"key":"{key}"}}}}}}"#);
            write(client, request.as_bytes()).await;
            let read_back = self::answer(client).await;
            assert_eq!(read_back["id"], 2, "the early request is answered once");
            assert_eq!(read_back["ok"]["value"], value.as_str(), "{key}");
        }
        let Reply::Welcome(welcome) = reply(&mut skewed).await else {
            panic!("a skewed session is told the versions");
        };
        assert!(!welcome.compatible);
        assert!(rest(&mut skewed).await.is_empty());

        // A session that arrives after READY goes straight to the server.
        let mut late = connect(&intake);
        send(&mut late, session_hello(project)).await;
        assert!(matches!(reply(&mut late).await, Reply::Welcome(w) if w.compatible));

        drop(early);
        drop(late);
        assert!(server.wait_idle(BOUND).await, "every session is tracked");
        assert_eq!(Arc::strong_count(&server), 1, "the intake holds no server");
        intake.close().await;
        drop(server);
        assert_eq!(daemon.running.shutdown().await.code, 0);
    }

    #[tokio::test]
    async fn a_stop_that_wins_hands_nobody_over() {
        let daemon = start(false, None).await;
        let server = server(&daemon);
        let composer = Arc::new(Composer::default());
        let intake = Intake::new(server.config.clone(), composer.clone(), None);
        let project = server.config.project_id;
        let mut waiting = connect(&intake);
        send(&mut waiting, session_hello(project)).await;
        let mut stop = connect(&intake);
        arrive().await;
        send(&mut stop, stop_hello(project)).await;
        assert!(rest(&mut waiting).await.is_empty());
        assert_eq!(composer.admissions(), 1);

        assert!(!intake.ready(&server), "Stop has won");
        let mut late = connect(&intake);
        send(&mut late, session_hello(project)).await;
        assert!(rest(&mut late).await.is_empty());
        assert_eq!(server.live(), 0);
        intake.close().await;
        assert_eq!(daemon.running.shutdown().await.code, 0);
    }
}
