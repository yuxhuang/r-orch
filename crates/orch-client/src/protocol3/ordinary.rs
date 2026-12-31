//! Inactive typed protocol-3 ordinary unary session adapter and `daemon.status`
//! (spec R45 to R51, R97, R134; plan T24; S-1 slice 2b).
//!
//! Active frontends still speak protocol 2 through [`crate::Client`] and
//! [`orch_proto::LOCAL_PROTOCOL`] remains `2`. Nothing in this module falls
//! back to [`super::invoke`] or protocol 2, changes wire framing, or wires any
//! CLI/TUI/MCP/web consumer.
//!
//! # Coverage and explicit exclusions
//!
//! Every entry in [`orch_proto::for_each_op!`] (111 operations) is explicitly
//! partitioned into **82 included ordinary operations** (1 bounded
//! `daemon.status`, 36 ordinary reads, 7 keyed mutations, 25 keyed mutations
//! with optional `expected_revision`, and 13 unkeyed ordinary mutations) and
//! **29 excluded operations** ([`EXCLUDED_OPS`]):
//!
//! - **Paging (9):** `task.list`, `goal.list`, `goal.tasks`, `agent.list`,
//!   `team.list`, `run.list`, `message.list`, `message.inbox`, `context.list`
//!   (owned by paged list adapters under R49; [`crate::lane`] reads their pages
//!   through one crate-private method of this session, so that they share its
//!   connection and poisoning).
//! - **Subscriptions (2):** `subscribe`, `unsubscribe` (an observation has a
//!   connection of its own: [`crate::lane::subscriptions`]).
//! - **Uploads and dependent applies (10):** `transfer.begin`,
//!   `transfer.chunk`, `transfer.finish`, `attachment.stage_image`,
//!   `task.definition.apply`, `agent.definition.apply`,
//!   `config.definition.apply`, `org.template.definition.apply`,
//!   `org.template.agent.add`, `org.template.agent.definition.apply` (requires
//!   session-scoped `Session::upload` and E394 transfer-key custody).
//! - **Dispatch / events (`#1649`) and cancel control (7):** `logs.follow`,
//!   `dispatch.set`, `dispatch.tick`, `dispatch.run_task`, `dispatch.run_all`,
//!   `dispatch.until_terminal`, `request.cancel`.
//! - **Stop (1):** `daemon.stop` (and the frozen `stop()` intent).
//! - **`orch db` CLI and planned `FUTURE_OPERATIONS` (12):** `db.*`,
//!   `metrics.get`, `attention.*`, `policy.*` live outside `for_each_op!`.
//!
//! # Failure, certainty, and session-poisoning policy
//!
//! - **`BUSY_WAIT` only before submission:** [`OrdinarySession::connect`] (and
//!   the synthetic harness seam [`OrdinarySession::connect_with_transport`])
//!   always allows the first dial and retries only [`NoDaemon::Busy`] within
//!   [`crate::BUSY_WAIT`] with jittered exponential backoff. After each backoff
//!   sleep, remaining budget is checked before starting another retry; at
//!   deadline equality or later, the last [`NoDaemon::Busy`] is returned
//!   without dialing again. Already-started handshakes complete under their own
//!   timeout with no new timeout, and non-busy dial or handshake failures
//!   return immediately. Once connected and a request is submitted, `BUSY_WAIT`
//!   never runs and no request is ever redialed or resent.
//! - **No automatic replay of uncertain writes:** every request is sent at most
//!   once on the underlying [`Session`]. Keyed mutations require a caller-supplied
//!   [`RequestKey`] so callers can reconcile explicitly on a fresh session if
//!   they choose, without silent replay here.
//! - **Read `NotExecuted` vs write certainty:** daemon `ErrFrame3` refusals
//!   (`ClientError::Remote`) are preserved verbatim (`code`, `message`, `hint`,
//!   `exit_code`, and `execution`) without rewriting read `NotExecuted` or
//!   flattening write `NotExecuted` / `Unknown` / `Completed`, and leave a
//!   healthy session usable.
//! - **Lost caller, timeout, and malformed reply poisoning:** dropping an
//!   in-flight call future, hitting [`handshake::STOP_COMPLETION_TIMEOUT`] on
//!   `daemon.status`, transport/framing loss, or strict response decode failure
//!   permanently poisons the [`OrdinarySession`] (`is_poisoned() == true`),
//!   does not advance `last_commit_seq()`, and fails all subsequent calls
//!   closed with [`NoDaemonDetail::RequestOutcomeUnknown`] (exit code 7)
//!   without writing bytes to the wire.

mod decode;

pub(crate) use decode::decode_object;

pub use decode::{
    AgentView3, AuthoredAgent3, GoalView3, InvalidReply, KeyedReply, StatusSummary3, StrictReply,
};

use super::call::{CallRequest, Session};
use crate::lane::{LaneOp, excluded};
use crate::protocol3::paging::decode_page;
use crate::{BUSY_WAIT, ClientConfig, ClientError, NoDaemon, Project, Transport};
use orch_proto::error::NoDaemonDetail;
use orch_proto::handshake::{self, Caller, SessionMode, Welcome};
use orch_proto::ops::{Op, Request, args};
use orch_proto::v3::config_definition::AgentLimitArgs;
use orch_proto::v3::daemon_status::DaemonStatus3;
use orch_proto::v3::key::{CREDENTIAL_OPERATIONS, KeyRule, RequestKey};
use orch_proto::v3::page::{Page, PageArgs};
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::revision::{ConfigValue3, Revision, accepts_expected_revision};
use serde::de::DeserializeOwned;
use std::time::Duration;

const BUSY_BACKOFF_FIRST: Duration = Duration::from_millis(25);
const BUSY_BACKOFF_CAP: Duration = Duration::from_millis(500);
const RUN_CAP_KEY: &str = "scheduling.max_concurrent_agents";

/// Why a catalogue operation is excluded from the ordinary unary adapter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExclusionReason {
    /// Cursor-paged list operation (R49).
    Paging,
    /// Dedicated observation subscription protocol.
    Subscription,
    /// Session-scoped inbound transfer or clipboard staging.
    Upload,
    /// Definition/template mutation supporting session-scoped `input_transfer`.
    DependentApply,
    /// Event-streaming or dispatch control operation (held under `#1649`).
    DispatchOrEvents,
    /// In-flight cancellation frame handled by [`super::call::Call::cancel`].
    CancelControl,
    /// Daemon stop control (separate Stop slice).
    Stop,
}

impl ExclusionReason {
    fn describe(self) -> &'static str {
        match self {
            Self::Paging => "paged list operations are excluded from protocol3::ordinary",
            Self::Subscription => "subscription operations are excluded from protocol3::ordinary",
            Self::Upload => "upload operations are excluded from protocol3::ordinary",
            Self::DependentApply => {
                "transfer-capable apply operations are excluded from protocol3::ordinary"
            }
            Self::DispatchOrEvents => {
                "dispatch and event-stream operations are excluded from protocol3::ordinary"
            }
            Self::CancelControl => {
                "request.cancel is excluded from protocol3::ordinary; use Call::cancel"
            }
            Self::Stop => "daemon.stop is excluded from protocol3::ordinary",
        }
    }
}

/// Every operation in [`orch_proto::ops::CATALOGUE`] explicitly excluded from
/// [`OrdinarySession`], with its reason.
pub const EXCLUDED_OPS: &[(&str, ExclusionReason)] = &[
    // Paging (9)
    ("task.list", ExclusionReason::Paging),
    ("goal.list", ExclusionReason::Paging),
    ("goal.tasks", ExclusionReason::Paging),
    ("agent.list", ExclusionReason::Paging),
    ("team.list", ExclusionReason::Paging),
    ("run.list", ExclusionReason::Paging),
    ("message.list", ExclusionReason::Paging),
    ("message.inbox", ExclusionReason::Paging),
    ("context.list", ExclusionReason::Paging),
    // Subscriptions (2)
    ("subscribe", ExclusionReason::Subscription),
    ("unsubscribe", ExclusionReason::Subscription),
    // Uploads (4)
    ("transfer.begin", ExclusionReason::Upload),
    ("transfer.chunk", ExclusionReason::Upload),
    ("transfer.finish", ExclusionReason::Upload),
    ("attachment.stage_image", ExclusionReason::Upload),
    // Dependent applies supporting input_transfer (6)
    ("task.definition.apply", ExclusionReason::DependentApply),
    ("agent.definition.apply", ExclusionReason::DependentApply),
    ("config.definition.apply", ExclusionReason::DependentApply),
    (
        "org.template.definition.apply",
        ExclusionReason::DependentApply,
    ),
    ("org.template.agent.add", ExclusionReason::DependentApply),
    (
        "org.template.agent.definition.apply",
        ExclusionReason::DependentApply,
    ),
    // Dispatch, event streams (#1649), and cancel control (7)
    ("logs.follow", ExclusionReason::DispatchOrEvents),
    ("dispatch.set", ExclusionReason::DispatchOrEvents),
    ("dispatch.tick", ExclusionReason::DispatchOrEvents),
    ("dispatch.run_task", ExclusionReason::DispatchOrEvents),
    ("dispatch.run_all", ExclusionReason::DispatchOrEvents),
    ("dispatch.until_terminal", ExclusionReason::DispatchOrEvents),
    ("request.cancel", ExclusionReason::CancelControl),
    // Stop (1)
    ("daemon.stop", ExclusionReason::Stop),
];

/// Classification of an included ordinary operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrdinaryKind {
    /// `daemon.status`: read bounded by [`handshake::STOP_COMPLETION_TIMEOUT`].
    DaemonStatus,
    /// Ordinary unary read (`key` forbidden, `expected_revision` forbidden).
    Read,
    /// Keyed mutation (`key` required; `expected_revision` allowed only when
    /// `accepts_expected_revision` is `true`).
    KeyedMutation { accepts_expected_revision: bool },
    /// Unkeyed ordinary mutation (`key` forbidden, `expected_revision` forbidden).
    UnkeyedMutation,
}

/// Per-call protocol-3 options for [`OrdinarySession::request`] and
/// [`validate_request`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrdinaryOptions {
    pub key: Option<RequestKey>,
    pub expected_revision: Option<Revision>,
}

/// Decoded reply returned by [`OrdinarySession::request`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrdinaryReply<T> {
    /// Reply to a read (`daemon.status` included) or an unkeyed mutation.
    Plain(T),
    /// Reply to a keyed mutation, preserving applied vs replay vs truncated.
    Keyed(KeyedReply<T>),
}

/// Look up why `op` is excluded from [`OrdinarySession`], if it is.
pub fn exclusion_reason(op: &str) -> Option<ExclusionReason> {
    EXCLUDED_OPS
        .iter()
        .find(|(name, _)| *name == op)
        .map(|(_, reason)| *reason)
}

/// Validate a request and its protocol-3 options against the exclusion list,
/// request-key rules, and `expected_revision` rules without sending bytes.
pub fn validate_request(
    req: &Request,
    options: &OrdinaryOptions,
) -> Result<OrdinaryKind, ClientError> {
    validate_request_with_credentials(CREDENTIAL_OPERATIONS, req, options)
}

/// [`validate_request`] with an explicit credential-operation list so tests can
/// pin R134 credential-key refusal while 1.1's production list is empty.
pub(crate) fn validate_request_with_credentials(
    credential_operations: &[&str],
    req: &Request,
    options: &OrdinaryOptions,
) -> Result<OrdinaryKind, ClientError> {
    let name = req.name();
    if let Some(reason) = exclusion_reason(name) {
        return Err(ClientError::InvalidArguments(format!(
            "{name}: {}",
            reason.describe()
        )));
    }
    let class = req.class();
    let rule = KeyRule::with_credential_operations(credential_operations, name, class);
    let rev_allowed = accepts_expected_revision(name);
    match rule {
        KeyRule::Applies => {
            if options.key.is_none() {
                return Err(ClientError::InvalidArguments(format!(
                    "{name} requires a request key"
                )));
            }
        }
        KeyRule::Refused => {
            if options.key.is_some() {
                return Err(ClientError::InvalidArguments(
                    "a request key cannot be used with this operation".into(),
                ));
            }
        }
        KeyRule::Ignored => {
            if options.key.is_some() {
                return Err(ClientError::InvalidArguments(format!(
                    "{name} does not accept a request key"
                )));
            }
        }
    }
    if options.expected_revision.is_some() && !rev_allowed {
        return Err(ClientError::InvalidArguments(format!(
            "{name} does not accept expected_revision"
        )));
    }
    Ok(if matches!(req, Request::DaemonStatus(_)) {
        OrdinaryKind::DaemonStatus
    } else if rule == KeyRule::Applies {
        OrdinaryKind::KeyedMutation {
            accepts_expected_revision: rev_allowed,
        }
    } else if class == orch_proto::ops::OpClass::Read {
        OrdinaryKind::Read
    } else {
        OrdinaryKind::UnkeyedMutation
    })
}

/// An operation supported by [`OrdinarySession`] with its protocol-3 reply type
/// and strict decoder.
pub trait OrdinaryOp: Op {
    /// The typed protocol-3 wire response for this operation.
    type Output3: StrictReply + Send + 'static;
    /// How this operation handles keys, `expected_revision`, and timeouts.
    const KIND: OrdinaryKind;
}

/// Latches `*poisoned = true` if dropped before [`Self::disarm`]. Ensures that
/// cancelling or dropping an in-flight call future permanently poisons the
/// session adapter alongside the inner [`Session`].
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

/// Run `attempt` again while it answers [`NoDaemon::Busy`], within
/// [`BUSY_WAIT`]. For opening a connection, before any request is submitted.
/// The first attempt always runs, and after a backoff sleep a retry starts only
/// while budget remains.
pub(crate) async fn retry_busy<T, F, Fut>(mut attempt: F) -> Result<T, ClientError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, ClientError>>,
{
    let mut budget = BusyBudget::start();
    loop {
        let busy = match attempt().await {
            Ok(value) => return Ok(value),
            Err(busy @ ClientError::Connection(NoDaemon::Busy { .. })) => busy,
            Err(other) => return Err(other),
        };
        if !budget.wait_before_retry().await {
            return Err(busy);
        }
    }
}

/// Inactive typed protocol-3 session adapter for ordinary unary calls and
/// bounded `daemon.status`.
///
/// Wraps [`Session`] with pre-submission [`BUSY_WAIT`] connect retries, strict
/// protocol-3 response decoding, required request-key and `expected_revision`
/// validation, bounded control timeout on `daemon.status`, and monotonic
/// session poisoning with zero automatic resend.
pub struct OrdinarySession {
    session: Session,
    last_commit_seq: Option<u64>,
    poisoned: bool,
}

impl OrdinarySession {
    /// Dial the project socket and open a protocol-3 session, retrying only
    /// [`NoDaemon::Busy`] within [`BUSY_WAIT`] before any request is submitted.
    ///
    /// The first dial always runs. After each backoff sleep, a retry starts
    /// only while remaining budget is strictly positive; at deadline equality
    /// or later, the last [`NoDaemon::Busy`] is returned without dialing again.
    /// An already-started handshake completes under its own timeout with no new
    /// timeout or post-submit retries.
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
        Fut: std::future::Future<Output = Result<(Project, T), ClientError>>,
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

    async fn connect_with_busy_retry<F, Fut>(attempt: F) -> Result<Self, ClientError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<Session, ClientError>>,
    {
        retry_busy(attempt).await.map(Self::from_session)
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

    /// Wrap an already-connected protocol-3 [`Session`].
    pub fn from_session(session: Session) -> Self {
        let last_commit_seq = session.last_commit_seq();
        Self {
            session,
            last_commit_seq,
            poisoned: false,
        }
    }

    pub(crate) async fn into_subscription(
        self,
        args: args::SubscribeArgs,
    ) -> Result<crate::Subscription, ClientError> {
        if self.is_poisoned() {
            return Err(self.unknown());
        }
        self.session.into_subscription(args).await
    }

    /// The project this session is bound to.
    pub fn project(&self) -> &Project {
        self.session.project()
    }

    /// The daemon's protocol-3 welcome.
    pub fn welcome(&self) -> &Welcome {
        self.session.welcome()
    }

    /// The commit ordinal of the last strictly decoded `ok` reply on this
    /// adapter. Malformed replies never advance this value.
    pub fn last_commit_seq(&self) -> Option<u64> {
        self.last_commit_seq
    }

    /// Whether this session lane is permanently poisoned and will refuse all
    /// further calls with [`NoDaemonDetail::RequestOutcomeUnknown`] (exit 7).
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// `daemon.status` (`Read`, bounded by [`handshake::STOP_COMPLETION_TIMEOUT`]).
    pub async fn daemon_status(&mut self) -> Result<DaemonStatus3, ClientError> {
        self.send_and_decode(
            Request::DaemonStatus(args::DaemonStatusArgs {}),
            OrdinaryOptions::default(),
            Some(handshake::STOP_COMPLETION_TIMEOUT),
            decode::decode_plain_frame::<DaemonStatus3>,
        )
        .await
    }

    /// Generic typed entry point for any [`OrdinaryOp`] with runtime validation
    /// of required keys, disallowed keys, and `expected_revision`.
    pub async fn request<A: OrdinaryOp>(
        &mut self,
        args: A,
        options: OrdinaryOptions,
    ) -> Result<OrdinaryReply<A::Output3>, ClientError> {
        let req = args.into_request();
        let bounded = matches!(A::KIND, OrdinaryKind::DaemonStatus)
            .then_some(handshake::STOP_COMPLETION_TIMEOUT);
        match A::KIND {
            OrdinaryKind::KeyedMutation { .. } => self
                .send_and_decode(
                    req,
                    options,
                    bounded,
                    decode::decode_keyed_frame::<A::Output3>,
                )
                .await
                .map(OrdinaryReply::Keyed),
            OrdinaryKind::DaemonStatus | OrdinaryKind::Read | OrdinaryKind::UnkeyedMutation => self
                .send_and_decode(
                    req,
                    options,
                    bounded,
                    decode::decode_plain_frame::<A::Output3>,
                )
                .await
                .map(OrdinaryReply::Plain),
        }
    }

    async fn call_plain<A: OrdinaryOp>(&mut self, args: A) -> Result<A::Output3, ClientError> {
        let req = args.into_request();
        self.send_and_decode(
            req,
            OrdinaryOptions::default(),
            None,
            decode::decode_plain_frame::<A::Output3>,
        )
        .await
    }

    async fn call_keyed<A: OrdinaryOp>(
        &mut self,
        args: A,
        key: RequestKey,
        expected_revision: Option<Revision>,
    ) -> Result<KeyedReply<A::Output3>, ClientError> {
        let req = args.into_request();
        self.send_and_decode(
            req,
            OrdinaryOptions {
                key: Some(key),
                expected_revision,
            },
            None,
            decode::decode_keyed_frame::<A::Output3>,
        )
        .await
    }

    /// One page of one of the nine paged lists (R49), for [`crate::lane`].
    /// Nothing else is sent this way, and a page that cannot be used poisons
    /// the session as any other unusable reply does.
    pub(crate) async fn read_page<T: DeserializeOwned>(
        &mut self,
        req: Request,
        page: PageArgs,
    ) -> Result<Page<T>, ClientError> {
        if self.poisoned {
            return Err(self.unknown());
        }
        if exclusion_reason(req.name()) != Some(ExclusionReason::Paging) {
            return Err(ClientError::InvalidArguments(format!(
                "{} is not a paged list",
                req.name()
            )));
        }
        let max_items = page.limit;
        let call_req = CallRequest {
            page: Some(page),
            ..CallRequest::new(req)
        };
        self.exchange(call_req, None, |ok| {
            decode_page(ok, max_items).map_err(|_| InvalidReply)
        })
        .await
    }

    /// Use the ordinary lane for one upload step or consuming request, bounded
    /// by [`handshake::STOP_COMPLETION_TIMEOUT`] so a silent peer cannot keep
    /// the upload open indefinitely.
    pub(crate) async fn upload_exchange<T>(
        &mut self,
        request: CallRequest,
        decode: impl FnOnce(&str) -> Result<T, InvalidReply>,
    ) -> Result<T, ClientError> {
        if self.poisoned {
            return Err(self.unknown());
        }
        if !matches!(
            exclusion_reason(request.req.name()),
            Some(ExclusionReason::Upload | ExclusionReason::DependentApply)
        ) {
            return Err(ClientError::InvalidArguments(
                "this operation does not upload or consume a transfer".into(),
            ));
        }
        self.exchange(request, Some(handshake::STOP_COMPLETION_TIMEOUT), |frame| {
            if frame.replayed || frame.result_truncated {
                return Err(InvalidReply);
            }
            decode(frame.ok.get())
        })
        .await
    }

    pub(crate) fn retire_upload(&mut self) {
        self.poisoned = true;
        self.session.retire_upload();
    }

    async fn send_and_decode<T, F>(
        &mut self,
        req: Request,
        options: OrdinaryOptions,
        bounded_timeout: Option<Duration>,
        decode: F,
    ) -> Result<T, ClientError>
    where
        F: FnOnce(&OkFrame3) -> Result<T, InvalidReply>,
    {
        if self.poisoned {
            return Err(self.unknown());
        }
        validate_request(&req, &options)?;
        let requested_cap = match &req {
            Request::ConfigSet(args) if args.key.as_str() == RUN_CAP_KEY => {
                // A number is a cap, an explicit `null` is no cap.
                Some(serde_json::from_str::<Option<u64>>(args.value.as_str()))
            }
            _ => None,
        };
        let call_req = CallRequest {
            req,
            key: options.key,
            expected_revision: options.expected_revision,
            page: None,
            agent_limit: AgentLimitArgs::default(),
        };
        self.exchange(call_req, bounded_timeout, |frame| {
            let value = decode(frame)?;
            if let Some(requested) = requested_cap
                && !frame.replayed
            {
                // Keep the request-specific check inside the poison guard, before
                // recording the commit or passing the reply to the frontend.
                let requested = requested.map_err(|_| InvalidReply)?;
                let ack = ConfigValue3::decode_strict(frame.ok.get())?;
                if ack.key != RUN_CAP_KEY
                    || ack.revision.is_none()
                    // A present `null` is an acknowledged value, unlike an absent one.
                    || ack.value != Some(serde_json::Value::from(requested))
                {
                    return Err(InvalidReply);
                }
            }
            Ok(value)
        })
        .await
    }

    /// Send one already validated request and decode its reply, poisoning the
    /// session when the outcome or the reply cannot be used.
    async fn exchange<T, F>(
        &mut self,
        call_req: CallRequest,
        bounded_timeout: Option<Duration>,
        decode: F,
    ) -> Result<T, ClientError>
    where
        F: FnOnce(&OkFrame3) -> Result<T, InvalidReply>,
    {
        let unknown = self.unknown();
        let guard = PoisonOnDrop::arm(&mut self.poisoned);
        let is_transfer = matches!(
            &call_req.req,
            Request::TransferBegin(_) | Request::TransferChunk(_) | Request::TransferFinish(_)
        );
        let outcome = match bounded_timeout {
            Some(limit) => {
                let call = async {
                    if is_transfer {
                        self.session.transfer(call_req).await
                    } else {
                        self.session.call(call_req).await
                    }
                };
                match tokio::time::timeout(limit, call).await {
                    Ok(result) => result,
                    Err(_) => return Err(unknown),
                }
            }
            None if is_transfer => self.session.transfer(call_req).await,
            None => self.session.call(call_req).await,
        };
        match outcome {
            Ok(ok) => match decode(&ok) {
                Ok(value) => {
                    guard.disarm();
                    self.last_commit_seq = Some(ok.commit_seq);
                    Ok(value)
                }
                Err(InvalidReply) => Err(unknown),
            },
            Err(error @ ClientError::Remote(_)) | Err(error @ ClientError::InvalidArguments(_)) => {
                // Clean daemon refusals (preserving read NotExecuted and write
                // Execution certainty verbatim) and pre-reserve frame-size
                // refusals leave a healthy lane usable.
                guard.disarm();
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn unknown(&self) -> ClientError {
        self.session
            .project()
            .failure(NoDaemonDetail::RequestOutcomeUnknown)
            .into()
    }
}

// ── Exhaustive for_each_op! classification and typed methods ───────────────
//
// Every variant of `orch_proto::for_each_op!` must match an explicit arm below;
// there is no catch-all fallback, so adding a new catalogue operation fails to
// compile until it is explicitly classified as excluded or given its protocol-3
// response contract.

macro_rules! excluded_op {
    ($method:ident, $name:literal, $args:ty, $($rest:tt)*) => {
        impl LaneOp for $args {
            async fn on_v3(
                self,
                _: &mut OrdinarySession,
            ) -> Result<Box<dyn std::any::Any + Send>, ClientError> {
                excluded($name)
            }
        }
    };
}

macro_rules! ordinary_op_entry {
    // ── Excluded: Paging (9) ───────────────────────────────────────────────
    (TaskList, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (GoalList, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (GoalTasks, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (AgentList, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (TeamList, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (RunList, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (MessageList, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (MessageInbox, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (ContextList, $($rest:tt)*) => { excluded_op!($($rest)*); };
    // ── Excluded: Subscriptions (2) ────────────────────────────────────────
    (Subscribe, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (Unsubscribe, $($rest:tt)*) => { excluded_op!($($rest)*); };
    // ── Excluded: Uploads and dependent applies (10) ───────────────────────
    (TransferBegin, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (TransferChunk, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (TransferFinish, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (AttachmentStageImage, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (TaskDefinitionApply, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (AgentDefinitionApply, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (ConfigDefinitionApply, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (OrgTemplateDefinitionApply, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (OrgTemplateAgentAdd, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (OrgTemplateAgentDefinitionApply, $($rest:tt)*) => { excluded_op!($($rest)*); };
    // ── Excluded: Dispatch, event streams (#1649), and cancel control (7) ──
    (LogsFollow, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (DispatchSet, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (DispatchTick, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (DispatchRunTask, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (DispatchRunAll, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (DispatchUntilTerminal, $($rest:tt)*) => { excluded_op!($($rest)*); };
    (RequestCancel, $($rest:tt)*) => { excluded_op!($($rest)*); };
    // ── Excluded: Stop (1) ─────────────────────────────────────────────────
    (DaemonStop, $($rest:tt)*) => { excluded_op!($($rest)*); };

    // ── Bounded daemon status (1) ──────────────────────────────────────────
    (DaemonStatus, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        impl OrdinaryOp for $args {
            type Output3 = DaemonStatus3;
            const KIND: OrdinaryKind = OrdinaryKind::DaemonStatus;
        }
    };

    // ── Ordinary reads with protocol-3 response shapes (11) ────────────────
    (StatusGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, StatusSummary3);
    };
    (UiBootstrap, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            orch_proto::v3::bootstrap::LaunchContext3
        );
    };
    (TaskGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (AgentGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, AgentView3);
    };
    (GoalGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, GoalView3);
    };
    (ContextGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            Option<orch_proto::v3::revision::Versioned<orch_proto::ops::results::ContextEntry>>
        );
    };
    (TeamGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Team>
        );
    };
    (TeamForAgent, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            Option<orch_proto::v3::revision::Versioned<orch_domain::Team>>
        );
    };
    (ConfigGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::ConfigValue3
        );
    };
    (ConfigDefinitionGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            orch_proto::v3::config_definition::DefinitionDocument3
        );
    };
    (RunGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            Option<orch_proto::v3::revision::Versioned<orch_domain::Run>>
        );
    };
    (DoctorRun, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!(
            $method,
            $name,
            $args,
            orch_proto::v3::doctor_run::DoctorReport3
        );
    };

    // ── Ordinary reads keeping existing response types (24) ────────────────
    (StateGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (TaskDefinitionGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (TaskAttachmentRead, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (AgentDefinitionGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (GoalProgress, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (ConfigGlobalGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (ConfigGlobalShow, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (ConfigPromptModeGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (RunEvents, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (RunEventsTail, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (RunHistory, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (RunTimings, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (RemoteList, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (RemoteStatus, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (ModelsCatalog, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (CatalogAgents, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (CatalogTemplates, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (OrgList, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (OrgTemplateList, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (OrgTemplateShow, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (OrgTemplateDefinitionGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (OrgTemplateAgentList, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (OrgTemplateAgentDefinitionGet, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };
    (UpdateCheck, $method:ident, $name:literal, $args:ty, $out:ty, Read) => {
        ordinary_read!($method, $name, $args, $out);
    };

    // ── Keyed mutations without expected_revision (7) ──────────────────────
    (TaskCreate, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (AgentCreate, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed!($method, $name, $args, AuthoredAgent3);
    };
    (GoalCreate, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Goal>
        );
    };
    (MessageSend, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed!(
            $method,
            $name,
            $args,
            Vec<orch_proto::v3::revision::Versioned<orch_domain::Message>>
        );
    };
    (MessageBroadcast, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed!(
            $method,
            $name,
            $args,
            Vec<orch_proto::v3::revision::Versioned<orch_domain::Message>>
        );
    };
    (MessageMarkRead, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed!(
            $method,
            $name,
            $args,
            Vec<orch_proto::v3::revision::Versioned<orch_domain::Message>>
        );
    };
    (TeamCreate, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Team>
        );
    };

    // ── Keyed mutations with optional expected_revision (25) ───────────────
    (TaskAssign, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (TaskCancel, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (TaskApprove, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (TaskReviewComplete, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (TaskReject, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (TaskRetry, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (TaskDelete, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_keyed_versioned!($method, $name, $args, ());
    };
    (TaskUpdateFields, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Task>
        );
    };
    (AgentUpdateFields, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!($method, $name, $args, AuthoredAgent3);
    };
    (AgentRemove, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_keyed_versioned!($method, $name, $args, ());
    };
    (AgentEnable, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Agent>
        );
    };
    (AgentDisable, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Agent>
        );
    };
    (AgentAutonomous, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Agent>
        );
    };
    (GoalUpdate, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Goal>
        );
    };
    (GoalStatus, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Goal>
        );
    };
    (GoalDelete, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_keyed_versioned!($method, $name, $args, ());
    };
    (ContextSet, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            Option<orch_proto::v3::revision::Versioned<orch_proto::ops::results::ContextEntry>>
        );
    };
    (ContextDelete, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_keyed_versioned!($method, $name, $args, ());
    };
    (TeamJoin, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Team>
        );
    };
    (TeamLeave, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Team>
        );
    };
    (TeamAddTask, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Team>
        );
    };
    (TeamRemoveTask, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Team>
        );
    };
    (TeamSetLead, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::Versioned<orch_domain::Team>
        );
    };
    (TeamDisband, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_keyed_versioned!($method, $name, $args, ());
    };
    (ConfigSet, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_keyed_versioned!(
            $method,
            $name,
            $args,
            orch_proto::v3::revision::ConfigValue3
        );
    };

    // ── Unkeyed ordinary mutations (13) ────────────────────────────────────
    (AgentStop, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (MaintenanceExpireContext, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (ConfigGlobalSet, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (UiPreferencesPatch, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (ConfigPromptModeSet, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (ConfigPromptModeToggle, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (StateCompleteOnboarding, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (RemoteAdd, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (RemoteRemove, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (RemoteListen, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (OrgDeploy, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (OrgTemplateInit, $method:ident, $name:literal, $args:ty, $out:ty, Mutate) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
    (OrgTemplateAgentDelete, $method:ident, $name:literal, $args:ty, $out:ty, Destructive) => {
        ordinary_unkeyed!($method, $name, $args, $out);
    };
}

macro_rules! ordinary_read {
    ($method:ident, $name:literal, $args:ty, $out3:ty) => {
        impl OrdinaryOp for $args {
            type Output3 = $out3;
            const KIND: OrdinaryKind = OrdinaryKind::Read;
        }

        impl OrdinarySession {
            #[doc = concat!("Protocol 3 `", $name, "` (ordinary read).")]
            pub async fn $method(&mut self, args: $args) -> Result<$out3, ClientError> {
                self.call_plain(args).await
            }
        }
    };
}

macro_rules! ordinary_keyed {
    ($method:ident, $name:literal, $args:ty, $out3:ty) => {
        impl OrdinaryOp for $args {
            type Output3 = $out3;
            const KIND: OrdinaryKind = OrdinaryKind::KeyedMutation {
                accepts_expected_revision: false,
            };
        }

        impl OrdinarySession {
            #[doc = concat!("Protocol 3 `", $name, "` (keyed change; no `expected_revision`).")]
            pub async fn $method(
                &mut self,
                args: $args,
                key: RequestKey,
            ) -> Result<KeyedReply<$out3>, ClientError> {
                self.call_keyed(args, key, None).await
            }
        }
    };
}

macro_rules! ordinary_keyed_versioned {
    ($method:ident, $name:literal, $args:ty, $out3:ty) => {
        impl OrdinaryOp for $args {
            type Output3 = $out3;
            const KIND: OrdinaryKind = OrdinaryKind::KeyedMutation {
                accepts_expected_revision: true,
            };
        }

        impl OrdinarySession {
            #[doc = concat!("Protocol 3 `", $name, "` (keyed change with optional `expected_revision`).")]
            pub async fn $method(
                &mut self,
                args: $args,
                key: RequestKey,
                expected_revision: Option<Revision>,
            ) -> Result<KeyedReply<$out3>, ClientError> {
                self.call_keyed(args, key, expected_revision).await
            }
        }
    };
}

macro_rules! ordinary_unkeyed {
    ($method:ident, $name:literal, $args:ty, $out3:ty) => {
        impl OrdinaryOp for $args {
            type Output3 = $out3;
            const KIND: OrdinaryKind = OrdinaryKind::UnkeyedMutation;
        }

        impl OrdinarySession {
            #[doc = concat!("Protocol 3 `", $name, "` (unkeyed change; never resent).")]
            pub async fn $method(&mut self, args: $args) -> Result<$out3, ClientError> {
                self.call_plain(args).await
            }
        }
    };
}

macro_rules! register_ordinary_ops {
    ($( ($variant:ident, $method:ident, $name:literal, $args:ty, $out:ty, $class:ident) ),* $(,)?) => {
        $( ordinary_op_entry!($variant, $method, $name, $args, $out, $class); )*
    };
}

orch_proto::for_each_op!(register_ordinary_ops);

#[cfg(test)]
mod tests;
