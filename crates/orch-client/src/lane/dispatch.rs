//! Typed protocol-3 client for the dispatch switch, tick barrier, and
//! observed launches. This adapter does not change project
//! discovery, daemon startup, or the default protocol.

use super::{Protocol, check_project_binding};
use crate::protocol3::call::{Call as RawCall, CallRequest, CancelError, OriginalOutcome, Session};
use crate::{BUSY_WAIT, Client, ClientConfig, ClientError, NoDaemon, Progress, Project, Transport};
use orch_domain::{ReviewCriterion, ReviewResult, Task, TaskProof, TaskStatus, WorkspaceMode};
use orch_proto::error::{Execution, NoDaemonDetail};
use orch_proto::frame::MAX_DEPTH;
use orch_proto::handshake::{self, Caller, SessionMode, Welcome};
use orch_proto::ndjson;
use orch_proto::ops::Request;
use orch_proto::ops::args;
use orch_proto::ops::results::{BatchResult, DispatchState, RunOutcome, TickResult};
use orch_proto::v3::response::OkFrame3;
use serde::Deserialize;
use serde::de::{self, DeserializeOwned, Deserializer, MapAccess, SeqAccess, Visitor};
use std::collections::HashSet;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::time::Duration;

const BUSY_BACKOFF_FIRST: Duration = Duration::from_millis(25);
const BUSY_BACKOFF_CAP: Duration = Duration::from_millis(500);

struct InvalidReply;

struct PoisonOnDrop<'a> {
    poisoned: &'a mut bool,
    disarmed: bool,
}

impl<'a> PoisonOnDrop<'a> {
    fn arm(poisoned: &'a mut bool) -> Self {
        Self {
            poisoned,
            disarmed: false,
        }
    }

    fn disarm(mut self) {
        self.disarmed = true;
    }
}

impl Drop for PoisonOnDrop<'_> {
    fn drop(&mut self) {
        if !self.disarmed {
            *self.poisoned = true;
        }
    }
}

struct BusyBudget {
    deadline: tokio::time::Instant,
    backoff: Duration,
}

impl BusyBudget {
    fn start() -> Self {
        Self {
            deadline: tokio::time::Instant::now() + BUSY_WAIT,
            backoff: BUSY_BACKOFF_FIRST,
        }
    }

    fn remaining(&self) -> Duration {
        self.deadline
            .saturating_duration_since(tokio::time::Instant::now())
    }

    async fn wait_before_retry(&mut self) -> bool {
        let left = self.remaining();
        if left.is_zero() {
            return false;
        }
        tokio::time::sleep(jittered(self.backoff).min(left)).await;
        self.backoff = (self.backoff * 2).min(BUSY_BACKOFF_CAP);
        !self.remaining().is_zero()
    }
}

/// Equal jitter matching [`crate::Client::connect`], so clients turned away
/// together do not redial in lockstep.
fn jittered(delay: Duration) -> Duration {
    use std::hash::BuildHasher;
    let half = delay / 2;
    let span = u64::try_from(half.as_nanos()).unwrap_or(u64::MAX).max(1);
    let random = std::collections::hash_map::RandomState::new().hash_one(std::time::Instant::now());
    half + Duration::from_nanos(random % span)
}

/// Adapter-level state split from [`Session`] so an in-flight [`DispatchCall`]
/// can poison the session on strict decode failure or early drop without
/// conflicting with [`RawCall`]'s mutable borrow of [`Session`].
struct SessionState {
    project_root: PathBuf,
    last_commit_seq: Option<u64>,
    poisoned: bool,
}

impl SessionState {
    fn unknown(&self) -> ClientError {
        NoDaemon::no_daemon(
            &self.project_root.to_string_lossy(),
            NoDaemonDetail::RequestOutcomeUnknown,
        )
        .into()
    }
}

/// The selected transport for a standalone dispatch switch.
pub struct DispatchConnection(SwitchLane);

enum SwitchLane {
    File(Box<Client>),
    Sqlite(Box<DispatchSession>),
}

impl DispatchConnection {
    /// Open the switch lane for the selected project.
    pub async fn connect(config: &ClientConfig) -> Result<Self, ClientError> {
        let project = config.project()?;
        let lane = match Protocol::of(&project) {
            Protocol::V2 => {
                let client = Client::connect(config).await?;
                check_project_binding(&project, client.project(), &client.welcome)?;
                SwitchLane::File(Box::new(client))
            }
            Protocol::V3 => {
                let session = DispatchSession::connect(config).await?;
                check_project_binding(&project, session.project(), session.welcome())?;
                SwitchLane::Sqlite(Box::new(session))
            }
        };
        Ok(Self(lane))
    }

    /// Send one switch request and return the daemon's confirmed state.
    pub async fn dispatch(
        &mut self,
        switch: args::DispatchSwitch,
    ) -> Result<DispatchState, ClientError> {
        match &mut self.0 {
            SwitchLane::File(client) => client.dispatch(switch).await,
            SwitchLane::Sqlite(session) => {
                session
                    .dispatch_set(args::DispatchSetArgs { dispatch: switch })
                    .await
            }
        }
    }

    #[cfg(test)]
    async fn from_stream(
        project: Project,
        stream: impl Transport + 'static,
        caller: Caller,
        mode: SessionMode,
    ) -> Result<Self, ClientError> {
        let lane = match Protocol::of(&project) {
            Protocol::V2 => SwitchLane::File(Box::new(
                Client::from_stream(project, stream, caller, mode).await?,
            )),
            Protocol::V3 => SwitchLane::Sqlite(Box::new(
                DispatchSession::from_stream(project, stream, caller, mode).await?,
            )),
        };
        Ok(Self(lane))
    }
}

/// A dedicated SQLite dispatch session. Busy handshakes may be retried before
/// submission. An operation is sent once. Only a refusal the daemon confirms
/// as not executed leaves the session available for the next operation; any
/// other error retires it.
pub struct DispatchSession {
    session: Session,
    state: SessionState,
}

impl DispatchSession {
    /// Dial the project socket and open a protocol-3 session, retrying only
    /// [`NoDaemon::Busy`] within [`BUSY_WAIT`] before any request is submitted.
    pub async fn connect(config: &ClientConfig) -> Result<Self, ClientError> {
        Self::connect_with_busy_retry(|| Session::connect(config)).await
    }

    /// Harness seam: open a protocol-3 session from caller-supplied transports,
    /// exercising the exact [`BUSY_WAIT`] pre-submission retry policy and
    /// protocol-3 handshake without live sockets.
    pub async fn connect_with_transport<T, F, Fut>(
        caller: Caller,
        mode: SessionMode,
        mut dial: F,
    ) -> Result<Self, ClientError>
    where
        T: Transport + 'static,
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<(Project, T), ClientError>>,
    {
        Self::connect_with_busy_retry(|| {
            let fut = dial();
            let caller = caller.clone();
            async move {
                let (project, stream) = fut.await?;
                Session::from_stream(project, stream, caller, mode).await
            }
        })
        .await
    }

    async fn connect_with_busy_retry<F, Fut>(mut attempt: F) -> Result<Self, ClientError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<Session, ClientError>>,
    {
        let mut budget = BusyBudget::start();
        let mut busy = match attempt().await {
            Ok(session) => return Ok(Self::from_session(session)),
            Err(busy @ ClientError::Connection(NoDaemon::Busy { .. })) => busy,
            Err(other) => return Err(other),
        };
        while budget.wait_before_retry().await {
            // A retry gets only what is left of the budget, dial and handshake
            // included.
            match tokio::time::timeout(budget.remaining(), attempt()).await {
                Ok(Ok(session)) => return Ok(Self::from_session(session)),
                Ok(Err(again @ ClientError::Connection(NoDaemon::Busy { .. }))) => busy = again,
                Ok(Err(other)) => return Err(other),
                Err(_) => break,
            }
        }
        Err(busy)
    }

    /// Harness seam: wrap one caller-supplied stream with a single protocol-3
    /// handshake (no busy retry).
    pub async fn from_stream(
        project: Project,
        stream: impl Transport + 'static,
        caller: Caller,
        mode: SessionMode,
    ) -> Result<Self, ClientError> {
        let session = Session::from_stream(project, stream, caller, mode).await?;
        Ok(Self::from_session(session))
    }

    // Both callers supply a freshly handshaken session.
    fn from_session(session: Session) -> Self {
        let state = SessionState {
            project_root: session.project().root.clone(),
            last_commit_seq: None,
            poisoned: false,
        };
        Self { session, state }
    }

    pub(super) fn project(&self) -> &Project {
        self.session.project()
    }

    /// The daemon instance and protocol negotiated on this session.
    pub fn welcome(&self) -> &Welcome {
        self.session.welcome()
    }

    /// The last commit ordinal of a strictly decoded successful reply.
    pub fn last_commit_seq(&self) -> Option<u64> {
        self.state.last_commit_seq
    }

    /// `dispatch.set` (`Control`, bounded by
    /// [`handshake::STOP_COMPLETION_TIMEOUT`], unary, never resent).
    pub async fn dispatch_set(
        &mut self,
        args: args::DispatchSetArgs,
    ) -> Result<DispatchState, ClientError> {
        if self.state.poisoned {
            return Err(self.state.unknown());
        }
        let unknown = self.state.unknown();
        let guard = PoisonOnDrop::arm(&mut self.state.poisoned);
        let outcome = match tokio::time::timeout(
            handshake::STOP_COMPLETION_TIMEOUT,
            self.session
                .call(CallRequest::new(Request::DispatchSet(args))),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => return Err(unknown),
        };
        match outcome {
            Ok(ok) => match decode_dispatch_state(&ok) {
                Ok(state) => {
                    guard.disarm();
                    self.state.last_commit_seq = Some(ok.commit_seq);
                    Ok(state)
                }
                Err(InvalidReply) => Err(unknown),
            },
            Err(ClientError::Remote(body)) => {
                if body.execution == Execution::NotExecuted {
                    guard.disarm();
                }
                Err(ClientError::Remote(body))
            }
            Err(error @ ClientError::InvalidArguments(_)) => {
                guard.disarm();
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    /// Start a tick and observe its events and terminal barrier.
    pub async fn dispatch_tick(
        &mut self,
        args: args::DispatchTickArgs,
    ) -> Result<DispatchCall<'_, TickResult>, ClientError> {
        self.begin_stream(Request::DispatchTick(args), decode_tick_result)
            .await
    }

    /// Start a task and observe its events until the terminal reply.
    pub async fn dispatch_run_task(
        &mut self,
        args: args::DispatchRunTaskArgs,
    ) -> Result<DispatchCall<'_, RunOutcome>, ClientError> {
        self.begin_stream(Request::DispatchRunTask(args), decode_run_outcome)
            .await
    }

    /// Observe the run-all operation until its terminal run outcome.
    pub async fn dispatch_run_all(&mut self) -> Result<DispatchCall<'_, RunOutcome>, ClientError> {
        self.begin_stream(
            Request::DispatchRunAll(args::DispatchRunAllArgs {}),
            decode_run_outcome,
        )
        .await
    }

    /// Observe the batch operation until its terminal batch result.
    pub async fn dispatch_until_terminal(
        &mut self,
    ) -> Result<DispatchCall<'_, BatchResult>, ClientError> {
        self.begin_stream(
            Request::DispatchUntilTerminal(args::DispatchUntilTerminalArgs {}),
            |frame| {
                serde_json::from_str::<StringEnum<BatchResult>>(check_unreplayed(frame)?)
                    .map(|StringEnum(result)| result)
                    .map_err(|_| InvalidReply)
            },
        )
        .await
    }

    async fn begin_stream<T>(
        &mut self,
        req: Request,
        decode: fn(&OkFrame3) -> Result<T, InvalidReply>,
    ) -> Result<DispatchCall<'_, T>, ClientError> {
        if self.state.poisoned {
            return Err(self.state.unknown());
        }
        let guard = PoisonOnDrop::arm(&mut self.state.poisoned);
        let outcome = self.session.begin(CallRequest::new(req)).await;
        match outcome {
            Ok(call) => {
                guard.disarm();
                Ok(DispatchCall {
                    call,
                    state: &mut self.state,
                    decode,
                    done: false,
                    out: PhantomData,
                })
            }
            Err(error @ ClientError::InvalidArguments(_)) => {
                guard.disarm();
                Err(error)
            }
            Err(error) => Err(error),
        }
    }
}

/// An observed operation on the protocol selected for the project.
pub enum SelectedCall<'s, T> {
    File(crate::Call<'s, T>),
    Sqlite(DispatchCall<'s, T>),
}

/// An in-flight launch. Drain `next` to the terminal reply or call `finish`.
/// Dropping an unfinished call poisons its session.
pub struct DispatchCall<'s, T> {
    call: RawCall<'s>,
    state: &'s mut SessionState,
    decode: fn(&OkFrame3) -> Result<T, InvalidReply>,
    done: bool,
    out: PhantomData<fn() -> T>,
}

impl<T> DispatchCall<'_, T> {
    /// The next streamed [`orch_domain::OrchestratorEvent`], or the strictly
    /// decoded terminal result.
    ///
    /// The raw call assembles valid result chunks before typed decoding.
    /// Misplaced result chunks are rejected. A malformed, out-of-order,
    /// disallowed, misaddressed, or strictly undecodable frame is an unknown
    /// outcome (exit 7) and permanently poisons the session. Dropping a
    /// pending `next()` future also poisons the session.
    pub async fn next(&mut self) -> Result<Progress<T>, ClientError> {
        if self.state.poisoned {
            return Err(self.state.unknown());
        }
        if self.done {
            return Err(ClientError::InvalidArguments(
                "request already finished".into(),
            ));
        }
        let unknown = self.state.unknown();
        let guard = PoisonOnDrop::arm(&mut self.state.poisoned);
        match self.call.next().await {
            Ok(Progress::Event(event)) => {
                guard.disarm();
                Ok(Progress::Event(event))
            }
            Ok(Progress::Done(ok)) => match (self.decode)(&ok) {
                Ok(value) => {
                    guard.disarm();
                    self.done = true;
                    self.state.last_commit_seq = Some(ok.commit_seq);
                    Ok(Progress::Done(value))
                }
                Err(InvalidReply) => Err(unknown),
            },
            Err(ClientError::Remote(body)) => {
                if body.execution == Execution::NotExecuted {
                    guard.disarm();
                }
                self.done = true;
                Err(ClientError::Remote(body))
            }
            Err(error) => Err(error),
        }
    }

    /// Observe the launch and handle a cancellation signal in the same future.
    /// Both terminal replies are drained under one cancellation deadline.
    /// A failed cancellation can still carry a strictly decoded launch result
    /// or the original daemon refusal. A refusal keeps the session only when
    /// the daemon confirms it as not executed. Dropping this future poisons the
    /// lane.
    pub async fn observe(
        &mut self,
        signal: impl Future<Output = ()>,
        on_event: impl FnMut(Box<orch_domain::OrchestratorEvent>),
    ) -> Result<T, CancelError<T>> {
        if self.state.poisoned || self.done {
            let error = if self.state.poisoned {
                self.state.unknown()
            } else {
                ClientError::InvalidArguments("request already finished".into())
            };
            return Err(CancelError::Client {
                error: Box::new(error),
                original: OriginalOutcome::Unknown,
            });
        }
        let unknown = self.state.unknown();
        let guard = PoisonOnDrop::arm(&mut self.state.poisoned);
        let outcome = self.call.observe(signal, on_event).await;
        let ordinal = &mut self.state.last_commit_seq;
        let decode = self.decode;
        match outcome {
            Ok(frame) => match Self::decode_terminal(decode, ordinal, frame) {
                Ok(value) => {
                    self.done = true;
                    guard.disarm();
                    Ok(value)
                }
                Err(InvalidReply) => Err(CancelError::Client {
                    error: Box::new(unknown),
                    original: OriginalOutcome::Unknown,
                }),
            },
            Err(CancelError::OriginalRemote(error)) => {
                self.done = true;
                if error.execution == Execution::NotExecuted {
                    guard.disarm();
                }
                Err(CancelError::OriginalRemote(error))
            }
            Err(CancelError::Client { error, original }) => Err(CancelError::Client {
                error,
                original: Self::decode_original(decode, ordinal, original),
            }),
            Err(CancelError::CancelRefused { refusal, original }) => {
                Err(CancelError::CancelRefused {
                    refusal,
                    original: Self::decode_original(decode, ordinal, original),
                })
            }
        }
    }

    /// Recover the original outcome once after a pending observation was
    /// abandoned. An invalid typed result gives no execution certainty.
    pub fn take_abandoned_outcome(&mut self) -> Option<OriginalOutcome<T>> {
        let original = self.call.take_abandoned_outcome()?;
        Some(Self::decode_original(
            self.decode,
            &mut self.state.last_commit_seq,
            original,
        ))
    }

    fn decode_terminal(
        decode: fn(&OkFrame3) -> Result<T, InvalidReply>,
        ordinal: &mut Option<u64>,
        frame: OkFrame3,
    ) -> Result<T, InvalidReply> {
        let value = decode(&frame)?;
        *ordinal = Some(frame.commit_seq);
        Ok(value)
    }

    fn decode_original(
        decode: fn(&OkFrame3) -> Result<T, InvalidReply>,
        ordinal: &mut Option<u64>,
        original: OriginalOutcome,
    ) -> OriginalOutcome<T> {
        match original {
            OriginalOutcome::Ok(frame) => Self::decode_terminal(decode, ordinal, frame)
                .map(OriginalOutcome::Ok)
                .unwrap_or(OriginalOutcome::Unknown),
            OriginalOutcome::Remote(error) => OriginalOutcome::Remote(error),
            OriginalOutcome::Unknown => OriginalOutcome::Unknown,
            OriginalOutcome::NotExecuted => OriginalOutcome::NotExecuted,
        }
    }

    /// Read to the strictly decoded terminal result, discarding streamed events
    /// after validating their framing and ordering.
    pub async fn finish(mut self) -> Result<T, ClientError> {
        loop {
            if let Progress::Done(value) = self.next().await? {
                return Ok(value);
            }
        }
    }
}

impl<T> Drop for DispatchCall<'_, T> {
    fn drop(&mut self) {
        if !self.done {
            self.state.poisoned = true;
        }
    }
}

fn check_unreplayed(frame: &OkFrame3) -> Result<&str, InvalidReply> {
    if frame.replayed || frame.result_truncated {
        return Err(InvalidReply);
    }
    let trimmed = frame.ok.get().trim_ascii();
    if trimmed.is_empty() {
        return Err(InvalidReply);
    }
    ndjson::check_depth(trimmed.as_bytes(), MAX_DEPTH).map_err(|_| InvalidReply)?;
    reject_duplicate_keys(trimmed)?;
    Ok(trimmed)
}

fn decode_object<T: DeserializeOwned>(frame: &OkFrame3) -> Result<T, InvalidReply> {
    let trimmed = check_unreplayed(frame)?;
    if !trimmed.starts_with('{') {
        return Err(InvalidReply);
    }
    serde_json::from_str(trimmed).map_err(|_| InvalidReply)
}

fn deserialize_object_only<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    struct Object<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Object<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
            T::deserialize(de::value::MapAccessDeserializer::new(map))
        }
    }

    deserializer.deserialize_map(Object(PhantomData))
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct ObjectWrap<T>(#[serde(deserialize_with = "deserialize_object_only")] T);

fn deserialize_string_enum<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<T, D::Error> {
    struct StrEnum<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for StrEnum<T> {
        type Value = T;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON string")
        }

        fn visit_str<E: de::Error>(self, value: &str) -> Result<T, E> {
            T::deserialize(de::value::StrDeserializer::new(value))
        }
    }

    deserializer.deserialize_str(StrEnum(PhantomData))
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct StringEnum<T>(#[serde(deserialize_with = "deserialize_string_enum")] T);

/// Verify that no JSON object anywhere in `raw` repeats a key (including after
/// JSON string unescaping). Depth is bounded before calling this function.
fn reject_duplicate_keys(raw: &str) -> Result<(), InvalidReply> {
    struct NoDuplicates;

    impl<'de> Deserialize<'de> for NoDuplicates {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct V;

            impl<'de> Visitor<'de> for V {
                type Value = NoDuplicates;

                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a JSON value without duplicate object keys")
                }

                fn visit_bool<E>(self, _: bool) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_i64<E>(self, _: i64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_u64<E>(self, _: u64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_f64<E>(self, _: f64) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_str<E>(self, _: &str) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_unit<E>(self) -> Result<NoDuplicates, E> {
                    Ok(NoDuplicates)
                }

                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<NoDuplicates, A::Error> {
                    while seq.next_element::<NoDuplicates>()?.is_some() {}
                    Ok(NoDuplicates)
                }

                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<NoDuplicates, A::Error> {
                    let mut seen = HashSet::new();
                    while let Some(key) = map.next_key::<String>()? {
                        if !seen.insert(key) {
                            return Err(de::Error::custom("duplicate object key"));
                        }
                        let _ = map.next_value::<NoDuplicates>()?;
                    }
                    Ok(NoDuplicates)
                }
            }

            deserializer.deserialize_any(V)
        }
    }

    serde_json::from_str::<NoDuplicates>(raw)
        .map(|_| ())
        .map_err(|_| InvalidReply)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchStateWire {
    dispatch_on: bool,
    batch_active: bool,
}

fn decode_dispatch_state(frame: &OkFrame3) -> Result<DispatchState, InvalidReply> {
    let wire: DispatchStateWire = decode_object(frame)?;
    Ok(DispatchState {
        dispatch_on: wire.dispatch_on,
        batch_active: wire.batch_active,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TickResultWire {
    launched: Vec<String>,
}

fn decode_tick_result(frame: &OkFrame3) -> Result<TickResult, InvalidReply> {
    let wire: TickResultWire = decode_object(frame)?;
    Ok(TickResult {
        launched: wire.launched,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReviewResultWire {
    criterion: StringEnum<ReviewCriterion>,
    passed: bool,
    output: String,
}

impl From<ReviewResultWire> for ReviewResult {
    fn from(wire: ReviewResultWire) -> Self {
        Self {
            criterion: wire.criterion.0,
            passed: wire.passed,
            output: wire.output,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskProofWire {
    #[serde(default)]
    remote: Option<String>,
    #[serde(default)]
    branch: Option<String>,
    #[serde(default)]
    pr_url: Option<String>,
    #[serde(default)]
    files_changed: Vec<String>,
    #[serde(default)]
    test_results: Option<String>,
    #[serde(default)]
    agent_summary: Option<String>,
}

impl From<TaskProofWire> for TaskProof {
    fn from(wire: TaskProofWire) -> Self {
        Self {
            remote: wire.remote,
            branch: wire.branch,
            pr_url: wire.pr_url,
            files_changed: wire.files_changed,
            test_results: wire.test_results,
            agent_summary: wire.agent_summary,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskWire {
    id: String,
    title: String,
    description: String,
    status: StringEnum<TaskStatus>,
    priority: i64,
    #[serde(default)]
    assignee: Option<String>,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    depends_on: Vec<String>,
    created_at: String,
    updated_at: String,
    attempts: u32,
    max_attempts: u32,
    #[serde(default)]
    workspace_mode: Option<StringEnum<WorkspaceMode>>,
    #[serde(default)]
    workspace: Option<String>,
    #[serde(default)]
    proof: Option<ObjectWrap<TaskProofWire>>,
    #[serde(default)]
    review_criteria: Option<Vec<StringEnum<ReviewCriterion>>>,
    #[serde(default)]
    review_results: Option<Vec<ObjectWrap<ReviewResultWire>>>,
    #[serde(default)]
    scope: Option<Vec<String>>,
    #[serde(default)]
    feedback: Option<String>,
    #[serde(rename = "goalId", default)]
    goal_id: Option<String>,
    #[serde(default)]
    attachments: Option<Vec<String>>,
}

impl From<TaskWire> for Task {
    fn from(wire: TaskWire) -> Self {
        Self {
            id: wire.id,
            title: wire.title,
            description: wire.description,
            status: wire.status.0,
            priority: wire.priority,
            assignee: wire.assignee,
            labels: wire.labels,
            depends_on: wire.depends_on,
            created_at: wire.created_at,
            updated_at: wire.updated_at,
            attempts: wire.attempts,
            max_attempts: wire.max_attempts,
            workspace_mode: wire.workspace_mode.map(|StringEnum(m)| m),
            workspace: wire.workspace,
            proof: wire.proof.map(|ObjectWrap(p)| p.into()),
            review_criteria: wire
                .review_criteria
                .map(|items| items.into_iter().map(|StringEnum(c)| c).collect()),
            review_results: wire
                .review_results
                .map(|items| items.into_iter().map(|ObjectWrap(r)| r.into()).collect()),
            scope: wire.scope,
            feedback: wire.feedback,
            goal_id: wire.goal_id,
            attachments: wire.attachments,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RunOutcomeWire {
    tasks: Vec<ObjectWrap<TaskWire>>,
    exit_code: i32,
}

fn decode_run_outcome(frame: &OkFrame3) -> Result<RunOutcome, InvalidReply> {
    let wire: RunOutcomeWire = decode_object(frame)?;
    if !matches!(wire.exit_code, 0 | 1) {
        return Err(InvalidReply);
    }
    Ok(RunOutcome {
        tasks: wire
            .tasks
            .into_iter()
            .map(|ObjectWrap(task)| task.into())
            .collect(),
        exit_code: wire.exit_code,
    })
}

#[cfg(test)]
mod tests;
