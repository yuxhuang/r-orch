//! The one place that decides which protocol a frontend speaks. **Frontends
//! open a [`Connection`] and never choose between protocol 2 and 3 themselves.**
//!
//! [`ClientConfig::project`] selects no project by its pointer until the switch
//! (plan T24), so
//! [`Connection::connect`] opens protocol 2 for every project.
//!
//! # The decision
//!
//! [`Protocol::of`] looks at the selected project. One found by its
//! `.orch-project` pointer is served by the SQLite daemon and gets a protocol-3
//! [`OrdinarySession`]; any other gets the protocol-2 [`Client`], unchanged.
//! There is no fallback: a protocol-3 failure is the caller's answer.
//!
//! # Use
//!
//! - Production: [`Connection::connect`] wherever [`Client::connect`] was.
//!   Tests with their own stream: [`Connection::from_stream`].
//! - One request and one reply: [`Connection::request`], which takes the same
//!   argument types and returns the same [`Op::Output`] on both protocols.
//!   [`Connection::call_json`] is its untyped form and [`Connection::status`]
//!   replaces [`Client::status`].
//! - Dispatch switch and observed launches: use the selected lane.
//! - Other protocol-2-only operations: borrow the
//!   protocol-2 lane with [`Connection::v2`] or take it with
//!   [`Connection::into_v2`]. On a SQLite project both refuse before any byte
//!   is written. Do not branch on [`Connection::protocol`] to get around that.
//!
//! On protocol 3 each eligible change carries a fresh request key by default.
//! A frontend can supply one key for its invocation. The lane never resends
//! and never sets `expected_revision`. An operation that protocol 3 does not
//! carry yet is refused before any byte is written.
//!
//! A protocol-3 read that fails is `NotExecuted`, never of unknown outcome.
//! When no reply could be had the error carries exit 7 and the session is
//! spent ([`Connection::is_poisoned`]).
//!
//! The nine lists are read page by page to their end ([`paging`]) and answered
//! whole or not at all. `agent.list` then reads `remote.status` once and adds the
//! agents of remote peers, as protocol 2 does; no caller adds them again.
//! A qualified `agent.get` uses the same cached peer projection.

pub mod dispatch;
pub mod paging;

use paging::Listed;

use crate::protocol3::ordinary::{
    AgentView3, AuthoredAgent3, ExclusionReason, GoalView3, KeyedReply, OrdinaryKind, OrdinaryOp,
    OrdinaryOptions, OrdinaryReply, OrdinarySession, StatusSummary3, exclusion_reason,
};
use crate::{Client, ClientConfig, ClientError, Project, Transport, protocol3};
use orch_domain::{DomainError, PromptModeSource};
use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail};
use orch_proto::handshake::{Caller, SessionMode, Welcome};
use orch_proto::ops::{Op, OpClass, Request, args, results};
use orch_proto::v3::bootstrap::LaunchContext3;
use orch_proto::v3::config_definition::DefinitionDocument3;
use orch_proto::v3::daemon_status::{DaemonStatus3, Dispatch3};
use orch_proto::v3::doctor_run::DoctorReport3;
use orch_proto::v3::key::RequestKey;
use orch_proto::v3::revision::{ConfigValue3, Versioned};
use serde_json::Value;
use std::any::Any;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::time::{Instant, timeout};

/// Which protocol a project is served on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// The file daemon.
    V2,
    /// The SQLite daemon.
    V3,
}

impl Protocol {
    /// The decision, made from the project alone.
    pub fn of(project: &Project) -> Self {
        if project.is_pointed() {
            Self::V3
        } else {
            Self::V2
        }
    }
}

/// One session on the protocol its project is served on.
pub struct Connection(Lane);

/// One validated caller key shared by the connections of a single invocation.
/// Clones share the allowance. The lane spends it before submission so that
/// losing a reply cannot make the key available again within the invocation.
#[derive(Clone)]
pub struct InvocationRequestKey(Arc<Mutex<Option<RequestKey>>>);

impl InvocationRequestKey {
    /// Give one eligible change in this invocation the caller's key.
    pub fn new(key: RequestKey) -> Self {
        Self(Arc::new(Mutex::new(Some(key))))
    }

    fn take(&self) -> Result<RequestKey, ClientError> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .ok_or_else(|| {
                ClientError::InvalidArguments(
                    "a supplied request key can only be used for one change per invocation".into(),
                )
            })
    }
}

enum Lane {
    V2(Box<Client>),
    V3(Box<SqliteLane>),
}

struct SqliteLane {
    ordinary: OrdinarySession,
    config: Option<ClientConfig>,
    dispatch: Option<dispatch::DispatchSession>,
    request_key: Option<InvocationRequestKey>,
}

impl SqliteLane {
    async fn dispatch(&mut self) -> Result<&mut dispatch::DispatchSession, ClientError> {
        if self.ordinary.is_poisoned() {
            return Err(unknown(&self.ordinary));
        }
        if self.dispatch.is_none() {
            let config = self
                .config
                .as_ref()
                .ok_or_else(|| unavailable("dispatch"))?;
            let session = dispatch::DispatchSession::connect(config).await?;
            self.bind_dispatch(session)?;
        }
        Ok(self.dispatch.as_mut().expect("a bound dispatch session"))
    }

    fn bind_dispatch(&mut self, session: dispatch::DispatchSession) -> Result<(), ClientError> {
        check_project_binding(
            self.ordinary.project(),
            session.project(),
            session.welcome(),
        )?;
        check_session_binding(
            session.welcome(),
            self.ordinary.welcome(),
            self.ordinary.project(),
        )?;
        self.dispatch = Some(session);
        Ok(())
    }
}

fn check_project_binding(
    expected: &Project,
    actual: &Project,
    welcome: &Welcome,
) -> Result<(), ClientError> {
    if expected.id != actual.id
        || expected.root != actual.root
        || Protocol::of(expected) != Protocol::of(actual)
    {
        return Err(expected.wrong_project(&welcome.project_root).into());
    }
    Ok(())
}

fn check_session_binding(
    actual: &Welcome,
    expected: &Welcome,
    project: &Project,
) -> Result<(), ClientError> {
    if actual.project_id != expected.project_id || actual.project_root != expected.project_root {
        return Err(project.wrong_project(&actual.project_root).into());
    }
    if actual.instance != expected.instance
        || actual.pid != expected.pid
        || actual.protocol != expected.protocol
    {
        return Err(project.failure(NoDaemonDetail::ConnectionLost).into());
    }
    Ok(())
}

impl Connection {
    /// Discover the project and open its session. Both protocols retry only a
    /// busy daemon, within [`crate::BUSY_WAIT`].
    pub async fn connect(config: &ClientConfig) -> Result<Self, ClientError> {
        Self::connect_with_request_key(config, None).await
    }

    /// Open a session with an optional validated key for one eligible
    /// protocol-3 change. Share the handle if the invocation opens more lanes.
    pub async fn connect_with_request_key(
        config: &ClientConfig,
        request_key: Option<InvocationRequestKey>,
    ) -> Result<Self, ClientError> {
        let project = config.project()?;
        let protocol = Protocol::of(&project);
        let selected = Self(match protocol {
            Protocol::V2 => Lane::V2(Box::new(Client::connect(config).await?)),
            Protocol::V3 => Lane::V3(Box::new(SqliteLane {
                ordinary: OrdinarySession::connect(config).await?,
                config: Some(config.clone()),
                dispatch: None,
                request_key,
            })),
        });
        check_project_binding(&project, selected.project(), selected.welcome())?;
        Ok(selected)
    }

    /// Harness seam, as [`Client::from_stream`]: the same decision over a
    /// stream the caller has authenticated. A protocol-3 dispatch session
    /// requires a separately authenticated transport.
    pub async fn from_stream(
        project: Project,
        stream: impl Transport + 'static,
        caller: Caller,
        mode: SessionMode,
    ) -> Result<Self, ClientError> {
        Self::open_stream(project, stream, caller, mode, None).await
    }

    async fn open_stream(
        project: Project,
        stream: impl Transport + 'static,
        caller: Caller,
        mode: SessionMode,
        request_key: Option<InvocationRequestKey>,
    ) -> Result<Self, ClientError> {
        Ok(Self(match Protocol::of(&project) {
            Protocol::V2 => Lane::V2(Box::new(
                Client::from_stream(project, stream, caller, mode).await?,
            )),
            Protocol::V3 => Lane::V3(Box::new(SqliteLane {
                ordinary: OrdinarySession::from_stream(project, stream, caller, mode).await?,
                config: None,
                dispatch: None,
                request_key,
            })),
        }))
    }

    pub fn protocol(&self) -> Protocol {
        match &self.0 {
            Lane::V2(_) => Protocol::V2,
            Lane::V3(_) => Protocol::V3,
        }
    }

    /// The project this session is bound to.
    pub fn project(&self) -> &Project {
        match &self.0 {
            Lane::V2(client) => client.project(),
            Lane::V3(lane) => lane.ordinary.project(),
        }
    }

    /// One typed operation, as [`Client::request`].
    pub async fn request<A: Op>(&mut self, args: A) -> Result<A::Output, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client.request(args).await,
            Lane::V3(lane) => {
                let session = &mut lane.ordinary;
                let request_key = lane.request_key.as_ref();
                let (output, bad_projection): (Output, _) = match args.into_request() {
                    Request::AgentGet(args) if args.id.contains('@') => (
                        Box::new(qualified_agent_on_v3(session, args).await?),
                        Some("the qualified agent has an unexpected type"),
                    ),
                    request
                        if exclusion_reason(request.name()) == Some(ExclusionReason::Paging) =>
                    {
                        (
                            list_on_v3(session, request).await?,
                            Some("the daemon's list has an unexpected type"),
                        )
                    }
                    request if request.class() == OpClass::Read => (
                        on_v3(session, request, request_key)
                            .await
                            .map_err(failed_read)?,
                        Some("the daemon's result has an unexpected type"),
                    ),
                    request => (on_v3(session, request, request_key).await?, None),
                };
                match output.downcast::<A::Output>() {
                    Ok(output) => Ok(*output),
                    // The catalogue gives one output type per request.
                    Err(_) => Err(bad_projection.map_or_else(|| unknown(session), not_executed)),
                }
            }
        }
    }

    /// [`Connection::request`] with the result as JSON, as
    /// [`Client::call`]`::<Value>`.
    pub async fn call_json<A: Op>(&mut self, args: A) -> Result<Value, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client.call(args.into_request()).await,
            Lane::V3(_) => serde_json::to_value(self.request(args).await?)
                .map_err(|_| not_executed("the daemon's result cannot be written as JSON")),
        }
    }

    /// `daemon.status` within its control deadline, as [`Client::status`].
    pub async fn status(&mut self) -> Result<results::DaemonStatus, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client.status().await,
            // The protocol-3 session bounds this operation itself.
            Lane::V3(_) => self.request(args::DaemonStatusArgs {}).await,
        }
    }

    /// Whether the ordinary request lane can carry nothing more, so that a
    /// long-lived frontend has to open a new session. Protocol 2 reports the
    /// loss on the request that meets it and has nothing to ask here.
    pub fn is_poisoned(&self) -> bool {
        match &self.0 {
            Lane::V2(_) => false,
            Lane::V3(lane) => lane.ordinary.is_poisoned(),
        }
    }

    /// The authenticated daemon identity for this lane.
    pub fn welcome(&self) -> &Welcome {
        match &self.0 {
            Lane::V2(client) => &client.welcome,
            Lane::V3(lane) => lane.ordinary.welcome(),
        }
    }

    /// Require a fresh lane to belong to the same daemon lifetime as an existing one.
    pub fn require_daemon(&self, expected: &Welcome) -> Result<(), ClientError> {
        check_session_binding(self.welcome(), expected, self.project())
    }

    /// The last successful ordinary request on this lane.
    pub fn last_commit_seq(&self) -> Option<u64> {
        match &self.0 {
            Lane::V2(client) => client.last_commit_seq(),
            Lane::V3(lane) => lane.ordinary.last_commit_seq(),
        }
    }

    /// Transfer for an existing protocol-2 caller, on its own request lane.
    pub async fn upload(
        &mut self,
        purpose: args::TransferPurpose,
        bytes: &[u8],
    ) -> Result<args::TransferToken, ClientError> {
        self.v2()?.upload(purpose, bytes).await
    }

    /// Dispatch switch on the selected project, with one submission.
    pub async fn dispatch(
        &mut self,
        switch: args::DispatchSwitch,
    ) -> Result<results::DispatchState, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client.dispatch(switch).await,
            Lane::V3(lane) => {
                lane.dispatch()
                    .await?
                    .dispatch_set(args::DispatchSetArgs { dispatch: switch })
                    .await
            }
        }
    }

    /// Admit the dedicated SQLite dispatch session without submitting an operation.
    /// Callers can stop waiting here and still know no request was written.
    pub async fn admit_dispatch(&mut self) -> Result<(), ClientError> {
        if let Lane::V3(lane) = &mut self.0 {
            lane.dispatch().await?;
        }
        Ok(())
    }

    /// Observe a tick on the selected project.
    pub async fn dispatch_tick(
        &mut self,
    ) -> Result<dispatch::SelectedCall<'_, results::TickResult>, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client
                .start(args::DispatchTickArgs {})
                .await
                .map(dispatch::SelectedCall::File),
            Lane::V3(lane) => lane
                .dispatch()
                .await?
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .map(dispatch::SelectedCall::Sqlite),
        }
    }

    /// Observe one task on the selected project.
    pub async fn dispatch_run_task(
        &mut self,
        args: args::DispatchRunTaskArgs,
    ) -> Result<dispatch::SelectedCall<'_, results::RunOutcome>, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client.start(args).await.map(dispatch::SelectedCall::File),
            Lane::V3(lane) => lane
                .dispatch()
                .await?
                .dispatch_run_task(args)
                .await
                .map(dispatch::SelectedCall::Sqlite),
        }
    }

    /// Observe run-all on the selected project.
    pub async fn dispatch_run_all(
        &mut self,
    ) -> Result<dispatch::SelectedCall<'_, results::RunOutcome>, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client
                .start(args::DispatchRunAllArgs {})
                .await
                .map(dispatch::SelectedCall::File),
            Lane::V3(lane) => lane
                .dispatch()
                .await?
                .dispatch_run_all()
                .await
                .map(dispatch::SelectedCall::Sqlite),
        }
    }

    /// Observe a batch until terminal on the selected project.
    pub async fn dispatch_until_terminal(
        &mut self,
    ) -> Result<dispatch::SelectedCall<'_, results::BatchResult>, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => client
                .start(args::DispatchUntilTerminalArgs {})
                .await
                .map(dispatch::SelectedCall::File),
            Lane::V3(lane) => lane
                .dispatch()
                .await?
                .dispatch_until_terminal()
                .await
                .map(dispatch::SelectedCall::Sqlite),
        }
    }

    /// Turn a freshly opened selected session into a dedicated observation.
    pub async fn into_subscription(
        self,
        args: args::SubscribeArgs,
    ) -> Result<crate::Subscription, ClientError> {
        match self.0 {
            Lane::V2(client) => client.into_subscription(args).await,
            Lane::V3(lane) => lane.ordinary.into_subscription(args).await,
        }
    }

    /// Wrap a protocol-2 client on its existing lane.
    pub fn from_v2(client: Client) -> Self {
        Self(Lane::V2(Box::new(client)))
    }

    /// Wrap a protocol-3 session on its existing lane, as
    /// [`Connection::from_v2`]. It has no settings to open a dispatch session.
    pub fn from_v3(session: OrdinarySession) -> Self {
        Self(Lane::V3(Box::new(SqliteLane {
            ordinary: session,
            config: None,
            dispatch: None,
            request_key: None,
        })))
    }

    /// The protocol-2 lane, for what has no protocol-3 path yet.
    pub fn v2(&mut self) -> Result<&mut Client, ClientError> {
        match &mut self.0 {
            Lane::V2(client) => Ok(client),
            Lane::V3(_) => Err(unavailable("this command")),
        }
    }

    /// [`Connection::v2`] by value, for [`Client::into_subscription`].
    pub fn into_v2(self) -> Result<Client, ClientError> {
        match self.0 {
            Lane::V2(client) => Ok(*client),
            Lane::V3(_) => Err(unavailable("live updates")),
        }
    }
}

/// A refusal made before anything is written.
fn unavailable(what: &str) -> ClientError {
    ClientError::InvalidArguments(format!("{what} is not available on SQLite storage yet"))
}

/// A read whose reply protocol 2 cannot express. Nothing was changed.
fn not_executed(why: &str) -> ClientError {
    ClientError::Remote(ErrorBody::new(
        ErrorCode::General,
        why,
        Execution::NotExecuted,
    ))
}

fn read_error(error: ClientError, connection_failure: &str) -> ClientError {
    match error {
        ClientError::Remote(mut body) => {
            body.execution = Execution::NotExecuted;
            ClientError::Remote(body)
        }
        ClientError::Connection(_) => not_executed(connection_failure),
        ClientError::InvalidArguments(message) => ClientError::Remote(ErrorBody::new(
            ErrorCode::InvalidArguments,
            &message,
            Execution::NotExecuted,
        )),
    }
}

/// A failed ordinary read ran nothing, whatever stopped its answer. A daemon
/// refusal keeps its code, message and exit. A reply that could not be had
/// keeps exit 7, by which a frontend knows that the session is gone.
fn failed_read(error: ClientError) -> ClientError {
    match error {
        ClientError::Connection(_) => {
            let mut body = ErrorBody::new(
                ErrorCode::General,
                "the daemon connection failed or its reply could not be read",
                Execution::NotExecuted,
            );
            body.exit_code = 7;
            ClientError::Remote(body)
        }
        ClientError::Remote(mut body) => {
            body.execution = Execution::NotExecuted;
            ClientError::Remote(body)
        }
        // Refused before it was written.
        other => other,
    }
}

fn unknown(session: &OrdinarySession) -> ClientError {
    session
        .project()
        .failure(NoDaemonDetail::RequestOutcomeUnknown)
        .into()
}

/// A protocol-2 result, of the type the request's [`Op::Output`] names.
type Output = Box<dyn Any + Send>;

/// How one operation travels on protocol 3. Every [`OrdinaryOp`] has the
/// implementation below; `protocol3::ordinary` gives each operation it
/// excludes a refusing one, so a new operation cannot be left without either.
pub(crate) trait LaneOp: Op {
    fn on_v3(
        self,
        session: &mut OrdinarySession,
        request_key: Option<&InvocationRequestKey>,
    ) -> impl Future<Output = Result<Output, ClientError>> + Send;
}

impl<A> LaneOp for A
where
    A: OrdinaryOp,
    A::Output3: IntoV2<A::Output>,
{
    async fn on_v3(
        self,
        session: &mut OrdinarySession,
        request_key: Option<&InvocationRequestKey>,
    ) -> Result<Output, ClientError> {
        let keyed = matches!(A::KIND, OrdinaryKind::KeyedMutation { .. });
        let supplied = keyed && request_key.is_some();
        let options = OrdinaryOptions {
            key: keyed
                .then(|| match request_key {
                    Some(key) => key.take(),
                    None => protocol3::new_key(),
                })
                .transpose()?,
            expected_revision: None,
        };
        let reply = match session.request(self, options).await? {
            OrdinaryReply::Plain(reply) | OrdinaryReply::Keyed(KeyedReply::Applied(reply)) => reply,
            OrdinaryReply::Keyed(KeyedReply::Replayed(reply)) if supplied => reply,
            OrdinaryReply::Keyed(KeyedReply::ReplayedTruncated) if supplied => {
                return Err(ClientError::Remote(ErrorBody::new(
                    ErrorCode::General,
                    "the change was applied, but its result was not kept",
                    Execution::Completed,
                )));
            }
            // The key was made for this one send, so nothing can be replayed.
            OrdinaryReply::Keyed(_) => return Err(unknown(session)),
        };
        Ok(Box::new(reply.into_v2()?))
    }
}

/// The refusal for an operation protocol 3 does not carry yet.
pub(crate) fn excluded(name: &str) -> Result<Output, ClientError> {
    Err(unavailable(name))
}

macro_rules! define_on_v3 {
    ($( ($variant:ident, $method:ident, $name:literal, $args:ty, $out:ty, $class:ident) ),* $(,)?) => {
        async fn on_v3(
            session: &mut OrdinarySession,
            request: Request,
            request_key: Option<&InvocationRequestKey>,
        ) -> Result<Output, ClientError> {
            match request {
                $( Request::$variant(args) => LaneOp::on_v3(args, session, request_key).await, )*
            }
        }
    };
}

orch_proto::for_each_op!(define_on_v3);

async fn qualified_agent_on_v3(
    session: &mut OrdinarySession,
    args: args::AgentGetArgs,
) -> Result<results::AgentView, ClientError> {
    let read = async {
        let report = session.remote_status(args::RemoteStatusArgs {}).await?;
        // The daemon has already applied the public snapshot allowlist. Use
        // the same projection as the list, with 1.0's ID-before-name lookup.
        let agents = paging::append_remote_agents(Vec::new(), report.remotes);
        let agent = agents
            .iter()
            .find(|agent| agent.id == args.id.as_str())
            .or_else(|| agents.iter().find(|agent| agent.name == args.id.as_str()))
            .cloned()
            .ok_or_else(|| {
                ClientError::Remote(ErrorBody::from_domain(
                    &DomainError::AgentNotFound(args.id.to_string()),
                    Execution::NotExecuted,
                ))
            })?;
        let effective_config = if args.effective {
            let (prompt_mode, prompt_mode_source) = match agent.config.prompt_mode {
                Some(mode) => (mode, PromptModeSource::Agent),
                None => (
                    session
                        .config_prompt_mode_get(args::ConfigPromptModeGetArgs {})
                        .await?,
                    PromptModeSource::Project,
                ),
            };
            Some(results::EffectiveConfig {
                prompt_mode,
                prompt_mode_source,
            })
        } else {
            None
        };
        Ok(results::AgentView {
            agent,
            effective_config,
        })
    };
    timeout(orch_proto::handshake::STOP_COMPLETION_TIMEOUT, read)
        .await
        .map_err(|_| not_executed("the qualified agent read did not finish before its deadline"))?
        .map_err(|error| {
            read_error(
                error,
                "the daemon connection failed or its qualified agent reply could not be read",
            )
        })
}

/// One of the nine paged lists, whole. `agent.list` pages the stored agents
/// only, so the remote ones are added here, once, after the walk.
async fn list_on_v3(
    session: &mut OrdinarySession,
    request: Request,
) -> Result<Output, ClientError> {
    let deadline = Instant::now() + paging::LIST_COMPLETION_TIMEOUT;
    paging::finish_list(deadline, async {
        let output: Output = match paging::list_from(request, session, deadline).await? {
            Listed::Tasks(rows) => Box::new(rows),
            Listed::Goals(rows) => Box::new(rows),
            Listed::Agents(rows) => {
                paging::check_deadline(deadline)?;
                let report = session
                    .remote_status(args::RemoteStatusArgs {})
                    .await
                    .map_err(paging::read_error)?;
                Box::new(paging::append_remote_agents(rows, report.remotes))
            }
            Listed::Teams(rows) => Box::new(rows),
            Listed::Runs(rows) => Box::new(rows),
            Listed::Messages(rows) => Box::new(rows),
            Listed::Context(rows) => Box::new(rows),
        };
        Ok(output)
    })
    .await
}

/// A protocol-3 reply as the protocol-2 result `T`. Revisions and the storage
/// members have no place there and are left out.
pub(crate) trait IntoV2<T> {
    fn into_v2(self) -> Result<T, ClientError>;
}

impl<T> IntoV2<T> for T {
    fn into_v2(self) -> Result<T, ClientError> {
        Ok(self)
    }
}

impl<T> IntoV2<T> for Versioned<T> {
    fn into_v2(self) -> Result<T, ClientError> {
        Ok(self.entity)
    }
}

impl<T> IntoV2<Option<T>> for Option<Versioned<T>> {
    fn into_v2(self) -> Result<Option<T>, ClientError> {
        Ok(self.map(|versioned| versioned.entity))
    }
}

impl<T> IntoV2<Vec<T>> for Vec<Versioned<T>> {
    fn into_v2(self) -> Result<Vec<T>, ClientError> {
        Ok(entities(self))
    }
}

fn entities<T>(versioned: Vec<Versioned<T>>) -> Vec<T> {
    versioned.into_iter().map(|item| item.entity).collect()
}

impl IntoV2<results::StatusSummary> for StatusSummary3 {
    fn into_v2(self) -> Result<results::StatusSummary, ClientError> {
        Ok(results::StatusSummary {
            project_name: self.project_name,
            tasks: entities(self.tasks),
            agents: entities(self.agents),
            state: self.state,
            open_attention: self.open_attention,
        })
    }
}

impl IntoV2<results::AgentView> for AgentView3 {
    fn into_v2(self) -> Result<results::AgentView, ClientError> {
        Ok(results::AgentView {
            agent: self.agent.entity,
            effective_config: self.effective_config,
        })
    }
}

impl IntoV2<results::AuthoredAgent> for AuthoredAgent3 {
    fn into_v2(self) -> Result<results::AuthoredAgent, ClientError> {
        Ok(results::AuthoredAgent {
            agent: self.agent.entity,
            diagnostics: self.diagnostics,
        })
    }
}

impl IntoV2<results::GoalView> for GoalView3 {
    fn into_v2(self) -> Result<results::GoalView, ClientError> {
        Ok(results::GoalView {
            goal: self.goal.entity,
            tasks: entities(self.tasks),
            progress: self.progress,
        })
    }
}

impl IntoV2<results::ConfigValue> for ConfigValue3 {
    fn into_v2(self) -> Result<results::ConfigValue, ClientError> {
        Ok(results::ConfigValue {
            key: self.key,
            value: self.value,
        })
    }
}

impl IntoV2<results::DefinitionDocument> for DefinitionDocument3 {
    fn into_v2(self) -> Result<results::DefinitionDocument, ClientError> {
        Ok(results::DefinitionDocument {
            document: self.document,
            digest: self.digest,
        })
    }
}

impl IntoV2<results::DoctorReport> for DoctorReport3 {
    fn into_v2(self) -> Result<results::DoctorReport, ClientError> {
        Ok(self.report)
    }
}

impl IntoV2<results::LaunchContext> for LaunchContext3 {
    fn into_v2(self) -> Result<results::LaunchContext, ClientError> {
        let max_concurrent = self.max_concurrent.ok_or_else(|| {
            not_executed("this client cannot show a project without a run cap yet")
        })?;
        Ok(results::LaunchContext {
            project_name: self.project_name,
            version: self.version,
            default_adapter: self.default_adapter,
            palette: self.palette,
            activity_filter: self.activity_filter,
            notifications: self.notifications,
            max_concurrent,
            dispatch_on: self.dispatch_on,
            prompt_mode: self.prompt_mode,
            startup_warnings: self.startup_warnings,
        })
    }
}

impl IntoV2<results::DaemonStatus> for DaemonStatus3 {
    fn into_v2(self) -> Result<results::DaemonStatus, ClientError> {
        let (Dispatch3::Read(dispatch), Some(running_tasks)) = (self.dispatch, self.running_tasks)
        else {
            return Err(not_executed("the daemon could not read its storage"));
        };
        Ok(results::DaemonStatus {
            pid: self.pid,
            project_root: self.project_root,
            socket: self.socket,
            protocol: self.protocol,
            binary: self.binary,
            instance: self.instance,
            executable: self.executable,
            started_at: self.started_at,
            dispatch,
            running_tasks,
            sessions: self.sessions,
            session_cap: self.session_cap,
            busy_rejections: self.busy_rejections,
            ownership: self.ownership,
            removed_env: self.removed_env,
        })
    }
}

#[cfg(test)]
mod tests;
