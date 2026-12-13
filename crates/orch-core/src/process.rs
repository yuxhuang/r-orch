//! Process management port (the interface only; the
//! `readLines` implementation and POSIX details belong to `orch-infra`).

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};

use crate::error::Result;

/// The signals the orchestrator actually sends.
///
/// A local enum rather than `nix::sys::signal::Signal` so `orch-core` stays
/// platform-free; `orch-infra` maps it to `nix` behind a `cfg(unix)`
/// boundary (ARCHITECTURE §2 A3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Signal {
    Term,
    Kill,
    Int,
    Hup,
}

impl Signal {
    pub fn as_str(&self) -> &'static str {
        match self {
            Signal::Term => "SIGTERM",
            Signal::Kill => "SIGKILL",
            Signal::Int => "SIGINT",
            Signal::Hup => "SIGHUP",
        }
    }
}

impl std::fmt::Display for Signal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How a child's stdin is wired. `stdio: ['ignore', 'pipe', 'pipe']` is the
/// default — stdin is ignored, which is why every adapter passes a
/// permission-bypass flag. `codex` and `pi` override it to a pipe.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StdioMode {
    #[default]
    Ignore,
    Pipe,
}

/// Which part of the orch process's own environment a child inherits.
///
/// Local runs inherit everything. Work submitted by a remote
/// peer must not receive the worker user's credentials, so it inherits
/// [`EnvInheritance::WithoutSecrets`] (security review F2). The explicit
/// overlay ([`SpawnOptions::env`]: the agent's own `config.env` plus the
/// `ORCH_*` keys) is applied after filtering and always reaches the child.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EnvInheritance {
    #[default]
    Full,
    /// Drops every inherited variable whose name [`is_secret_env_name`]
    /// matches, unless the worker owner lists it in
    /// [`REMOTE_ENV_PASSTHROUGH`].
    WithoutSecrets,
}

/// Set on the worker's `orch` process to a comma/whitespace separated list of
/// exact variable names that remote-submitted runs may still inherit, e.g.
/// `ORCH_REMOTE_ENV_PASSTHROUGH=ANTHROPIC_API_KEY`. Read at spawn time.
pub const REMOTE_ENV_PASSTHROUGH: &str = "ORCH_REMOTE_ENV_PASSTHROUGH";

/// Name segments (split on `_`, case-insensitive) that mark a credential.
const SECRET_SEGMENTS: &[&str] = &[
    "KEY",
    "KEYS",
    "APIKEY",
    "TOKEN",
    "TOKENS",
    "SECRET",
    "SECRETS",
    "PASSWORD",
    "PASSWD",
    "PASS",
    "PAT",
    "AUTH",
    "OAUTH",
    "CREDENTIAL",
    "CREDENTIALS",
    "COOKIE",
];

/// Substrings that mark a credential even inside a single segment
/// (`PGPASSWORD`, `GITHUBTOKEN`, `MYSECRET`).
const SECRET_SUBSTRINGS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "APIKEY",
    "CREDENTIAL",
    "PRIVATEKEY",
];

/// Whether an inherited variable looks like a credential: `*_KEY`, `*_TOKEN`,
/// `*_SECRET`, `*PASSWORD*`, `SSH_AUTH_SOCK`, `AWS_ACCESS_KEY_ID`, ….
///
/// Name-based, so it is a denylist: a secret stored under an innocuous name
/// (`DATABASE_URL=postgres://u:p@…`) is not caught. `GIT_AUTHOR_*` and
/// similar are deliberately *not* matched (`AUTHOR` is not the `AUTH`
/// segment).
pub fn is_secret_env_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    upper
        .split('_')
        .any(|segment| SECRET_SEGMENTS.contains(&segment))
        || SECRET_SUBSTRINGS
            .iter()
            .any(|needle| upper.contains(needle))
}

/// The inherited variables a [`EnvInheritance::WithoutSecrets`] child must
/// not see: every secret-looking name in `inherited`, minus the exact names
/// listed in `passthrough` (the value of [`REMOTE_ENV_PASSTHROUGH`]).
/// A name that is not valid UTF-8 cannot be vetted, so it is dropped too.
pub fn secret_env_names<I>(inherited: I, passthrough: Option<&OsStr>) -> Vec<OsString>
where
    I: IntoIterator<Item = (OsString, OsString)>,
{
    let allowed: Vec<String> = passthrough
        .map(|list| {
            list.to_string_lossy()
                .split(|c: char| c == ',' || c.is_whitespace())
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    inherited
        .into_iter()
        .map(|(name, _)| name)
        .filter(|name| match name.to_str() {
            Some(name) => is_secret_env_name(name) && !allowed.iter().any(|a| a == name),
            None => true,
        })
        .collect()
}

/// Trusted local workspace tools. The process owner selects the executable
/// and constructs the closed environment; callers supply only individual argv.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceTool {
    Git,
    Rsync,
}

#[derive(Debug, Clone, Default)]
pub struct SpawnOptions {
    pub cwd: PathBuf,
    /// Overlaid on the inherited environment.
    pub env: BTreeMap<String, String>,
    pub stdin: StdioMode,
    /// Filter applied to the inherited environment before `env` is overlaid.
    pub inherit_env: EnvInheritance,
}

/// How a child ended, as reported to node's `close` handler.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExitOutcome {
    pub code: Option<i32>,
    pub signal: Option<i32>,
}

impl ExitOutcome {
    pub fn success(&self) -> bool {
        self.code == Some(0)
    }

    /// Whether this says how the child ended: an exit code or a terminating
    /// signal. An outcome with neither (a failed reap, an abandoned notifier)
    /// is not evidence that the child exited.
    pub fn is_affirmed(&self) -> bool {
        self.code.is_some() || self.signal.is_some()
    }
}

/// Resolves once the child exits.
///
/// Cloneable and awaitable any number of times, because both the collector
/// loop and the error path subscribe to it — a plain `oneshot` cannot be
/// awaited twice (ARCHITECTURE §5.5).
#[derive(Debug, Clone)]
pub struct ExitSignal {
    rx: tokio::sync::watch::Receiver<Option<ExitOutcome>>,
    /// Present only when the child's owner serves signal requests; see
    /// [`ExitSignal::owned_channel`].
    owner: Option<tokio::sync::mpsc::UnboundedSender<SignalRequest>>,
}

/// What is known of a child's exit, read without waiting. It is a snapshot: a
/// `Pending` child may exit the instant after it is read, so it is never
/// authority to signal. Only [`ExitSignal::signal_group`] may do that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitState {
    /// No outcome yet, and the reaper is still there to publish one.
    Pending,
    /// The reaper published an outcome. It may still be unaffirmed
    /// ([`ExitOutcome::is_affirmed`]).
    Published(ExitOutcome),
    /// The notifier is gone and published nothing: the exit evidence is unknown.
    Lost,
}

/// How the owner of a child answered a request to signal its process group.
///
/// One rule covers every request that nothing answers: there is no owner, the
/// owner is gone, or the owner dropped the request unserved. Nothing was
/// signalled, and the published exit evidence alone decides the answer. An
/// affirmed outcome ([`ExitOutcome::is_affirmed`]) gives [`GroupSignal::Reaped`].
/// Anything else (nothing published yet, a notifier dropped without publishing,
/// or an unaffirmed outcome such as a failed reap) gives [`GroupSignal::Unowned`].
/// Whether the request was never sent or was sent and dropped makes no
/// difference to that answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupSignal {
    /// A signal was sent while the child was unreaped. Either the system
    /// accepted it for the child's process group (Linux reports success once at
    /// least one member was signalled), or the group signal failed and, for
    /// [`Signal::Kill`] only, the owner's own handle killed the child alone.
    /// Neither case proves that every member of the group was signalled or has
    /// exited: this answer never settles a stop. See [`ExitSignal::signal_group`].
    Delivered,
    /// The owner held the unreaped child but no signal could be sent: the group
    /// signal was refused and the handle's own kill was refused or not
    /// applicable (the signal was not a kill).
    Failed,
    /// Nothing was signalled because the child was already reaped: the owner
    /// found its handle already finished, or nothing answered the request (no
    /// owner, an owner that is gone, or a request dropped unserved) and an
    /// affirmed exit was published. Nothing is learned about members of the
    /// group other than the leader, and the leader only through the published
    /// outcome, not through this answer.
    Reaped,
    /// Nothing was signalled and nothing answered: there is no owner, the owner
    /// is gone or dropped the request unserved, and no affirmed exit has been
    /// published (none yet, a notifier dropped without publishing, or an
    /// unaffirmed outcome). Not evidence that the child is gone.
    Unowned,
}

/// A request to signal one child's process group, answered by its owner.
#[derive(Debug)]
pub struct SignalRequest {
    signal: Signal,
    reply: tokio::sync::oneshot::Sender<GroupSignal>,
}

impl SignalRequest {
    pub fn signal(&self) -> Signal {
        self.signal
    }

    /// Report what the owner did. Dropping the request unanswered sends no
    /// answer, so the requester reads the published exit evidence instead:
    /// [`GroupSignal::Reaped`] for an affirmed exit, [`GroupSignal::Unowned`]
    /// otherwise. Nothing was signalled either way.
    pub fn answer(self, outcome: GroupSignal) {
        let _ = self.reply.send(outcome);
    }
}

/// The owner's end of an [`ExitSignal::owned_channel`]: the exit notifier and
/// the signal requests, held together by the one task that owns the unreaped
/// child, so that publishing the exit and signalling are never separate
/// observations.
#[derive(Debug)]
pub struct ChildOwner {
    notifier: ExitNotifier,
    requests: tokio::sync::mpsc::UnboundedReceiver<SignalRequest>,
}

impl ChildOwner {
    /// The next request, or `None` once no [`ExitSignal`] can send one.
    pub async fn next_request(&mut self) -> Option<SignalRequest> {
        self.requests.recv().await
    }

    /// Publish the outcome. Later calls are ignored: the first exit wins.
    pub fn notify(&self, outcome: ExitOutcome) {
        self.notifier.notify(outcome);
    }
}

/// A requested group signal that may not have been answered yet.
#[derive(Debug)]
pub struct PendingSignal {
    answer: PendingAnswer,
    exit: ExitSignal,
}

#[derive(Debug)]
enum PendingAnswer {
    Sent(tokio::sync::oneshot::Receiver<GroupSignal>),
    Refused,
}

impl PendingSignal {
    /// What the owner did. When nothing answers (no owner, an owner that is
    /// gone, or a request dropped unserved), nothing was signalled and the
    /// published exit evidence decides: an affirmed outcome is
    /// [`GroupSignal::Reaped`], and anything else (none yet, lost, or
    /// unaffirmed) is [`GroupSignal::Unowned`]. A published outcome that is not
    /// affirmed is never read as a reap.
    pub async fn outcome(self) -> GroupSignal {
        if let PendingAnswer::Sent(answer) = self.answer
            && let Ok(outcome) = answer.await
        {
            return outcome;
        }
        self.exit.unserved()
    }
}

/// The write half of an [`ExitSignal`], held by whoever reaps the child.
#[derive(Debug)]
pub struct ExitNotifier {
    tx: tokio::sync::watch::Sender<Option<ExitOutcome>>,
}

impl ExitNotifier {
    /// Publish the outcome. Later calls are ignored: the first exit wins.
    pub fn notify(&self, outcome: ExitOutcome) {
        self.tx.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = Some(outcome);
                true
            } else {
                false
            }
        });
    }
}

impl ExitSignal {
    pub fn channel() -> (ExitNotifier, ExitSignal) {
        let (tx, rx) = tokio::sync::watch::channel(None);
        (ExitNotifier { tx }, ExitSignal { rx, owner: None })
    }

    /// A channel whose owner can also be asked to signal the child's process
    /// group. The owner is the one task that holds the child and reaps it, so a
    /// request it serves is addressed to a group whose leader is still unreaped
    /// and whose id therefore still belongs to it. Whether any member receives
    /// the signal is the system's answer, not this channel's. Nothing else may
    /// signal a workspace tool.
    ///
    /// The system process managers create one of these for every child they
    /// spawn, ordinary children included. The channel only makes a request
    /// possible. Claude's stdout frame-limit overflow stop is the first
    /// production caller of [`ExitSignal::signal_group`] for an ordinary child
    /// (ADR 0030, decision 5 amendment); every other ordinary-child stop keeps
    /// its pid-keyed path.
    pub fn owned_channel() -> (ChildOwner, ExitSignal) {
        let (notifier, mut exit) = Self::channel();
        let (owner, requests) = tokio::sync::mpsc::unbounded_channel();
        exit.owner = Some(owner);
        (ChildOwner { notifier, requests }, exit)
    }

    /// An already-resolved signal, for fakes and for a child that failed to
    /// spawn.
    pub fn resolved(outcome: ExitOutcome) -> ExitSignal {
        // The value is already set, so `wait` returns on the first borrow and
        // never observes the dropped sender.
        let (_tx, rx) = tokio::sync::watch::channel(Some(outcome));
        ExitSignal { rx, owner: None }
    }

    /// Wait for the exit. Returns immediately once it has happened, however
    /// many times it is called.
    pub async fn wait(&self) -> ExitOutcome {
        let mut rx = self.rx.clone();
        loop {
            if let Some(outcome) = *rx.borrow_and_update() {
                return outcome;
            }
            if rx.changed().await.is_err() {
                // The notifier was dropped without an outcome — treat it as a
                // signal-less abnormal exit rather than hanging forever.
                return ExitOutcome {
                    code: None,
                    signal: None,
                };
            }
        }
    }

    /// The outcome if the child has already exited.
    pub fn try_get(&self) -> Option<ExitOutcome> {
        *self.rx.borrow()
    }

    /// The exit evidence as it stands, read synchronously: it never waits, so
    /// no task budget or scheduling decides it. A closed channel with no outcome
    /// is [`ExitState::Lost`], never `Pending`.
    pub fn state(&self) -> ExitState {
        // Closed first: a notifier that publishes and then drops between the
        // two reads is seen as published, never as lost.
        let closed = self.rx.has_changed().is_err();
        match *self.rx.borrow() {
            Some(outcome) => ExitState::Published(outcome),
            None if closed => ExitState::Lost,
            None => ExitState::Pending,
        }
    }

    /// Ask the child's owner to signal its process group. Whether the signal
    /// is sent is decided by the owner, which alone can know that the child is
    /// still unreaped; this never signals by pid. Without an owner, when it is
    /// gone, or when it drops the request unserved, nothing is sent and the
    /// published exit evidence decides: [`GroupSignal::Reaped`] when an affirmed
    /// exit was published (an exit signal from [`ExitSignal::resolved`] or
    /// [`ExitSignal::channel`] with an affirmed outcome included) and
    /// [`GroupSignal::Unowned`] otherwise (no outcome, a notifier dropped
    /// without publishing, or an outcome that is not affirmed).
    ///
    /// An answer is not a settlement. [`GroupSignal::Delivered`] means a signal
    /// was sent, not that every member of the group received it or has exited.
    /// A caller that must know a tool is gone needs two separate facts: an
    /// affirmed exit of the leader ([`ExitSignal::wait`], or
    /// [`ExitState::Published`] with [`ExitOutcome::is_affirmed`]) and
    /// independent proof that the group has no members left. `Delivered`
    /// establishes neither. `Reaped` does not establish the second, and the
    /// first only through the published outcome, never through the answer.
    pub fn signal_group(&self, signal: Signal) -> PendingSignal {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let sent = self
            .owner
            .as_ref()
            .is_some_and(|owner| owner.send(SignalRequest { signal, reply }).is_ok());
        PendingSignal {
            answer: if sent {
                PendingAnswer::Sent(answer)
            } else {
                PendingAnswer::Refused
            },
            exit: self.clone(),
        }
    }

    fn unserved(&self) -> GroupSignal {
        match self.state() {
            ExitState::Published(outcome) if outcome.is_affirmed() => GroupSignal::Reaped,
            _ => GroupSignal::Unowned,
        }
    }
}

/// A child's stdout or stderr.
pub type ChildReader = Box<dyn AsyncRead + Send + Unpin>;

/// A child's stdin.
pub type ChildWriter = Box<dyn AsyncWrite + Send + Unpin>;

/// A spawned child, with its pipes as trait objects rather than
/// `tokio::process::Child*` handles.
///
/// **Amendment 1** (see `docs/TRAITS-FROZEN.md`): the concrete handles cannot
/// be fabricated without a process, so a fake could only ever hand back
/// `None` — which left every adapter's event stream and the two stdin
/// protocols (codex, pi) untestable with an in-memory double.
/// [`crate::test_support::FakeProcessManager`] now scripts both output streams
/// and captures stdin.
pub struct SpawnedChild {
    pub pid: u32,
    pub stdout: Option<ChildReader>,
    pub stderr: Option<ChildReader>,
    pub stdin: Option<ChildWriter>,
    pub exit: ExitSignal,
}

impl SpawnedChild {
    /// Wrap the real handles a `tokio::process::Child` hands out.
    pub fn from_tokio(
        pid: u32,
        stdout: Option<ChildStdout>,
        stderr: Option<ChildStderr>,
        stdin: Option<ChildStdin>,
        exit: ExitSignal,
    ) -> Self {
        SpawnedChild {
            pid,
            stdout: stdout.map(|out| Box::new(out) as ChildReader),
            stderr: stderr.map(|err| Box::new(err) as ChildReader),
            stdin: stdin.map(|input| Box::new(input) as ChildWriter),
            exit,
        }
    }
}

impl std::fmt::Debug for SpawnedChild {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpawnedChild")
            .field("pid", &self.pid)
            .field("has_stdout", &self.stdout.is_some())
            .field("has_stderr", &self.stderr.is_some())
            .field("has_stdin", &self.stdin.is_some())
            .finish()
    }
}

#[async_trait]
pub trait ProcessManager: Send + Sync {
    /// `kill(pid, 0)` is `Ok`, **or** fails with `EPERM` — the process exists
    /// but we may not signal it.
    fn is_alive(&self, pid: u32) -> bool;

    /// Signals the whole process **group** first (`kill(-pid, sig)`), falling
    /// back to the bare PID, swallowing errors either way. The group kill is
    /// what reaps a child's own children (vitest, playwright, …).
    fn kill(&self, pid: u32, signal: Signal);

    /// Return if already dead; `SIGTERM`; poll [`ProcessManager::is_alive`]
    /// every 200 ms until the deadline; then `SIGKILL`.
    ///
    /// Grace by call site: `cancel_task`/`force_stop_agent` 3 s, stall/abort
    /// 5 s, `stop()` 10 s (ARCHITECTURE §6.4).
    async fn kill_with_grace(&self, pid: u32, grace: Duration);

    /// Spawns in a new process group (`setsid`), so the group kill above
    /// reaches the whole tree.
    ///
    /// Cancellation is **not** handled here; it
    /// lives in `orch-infra`'s shared adapter spawn path, which every adapter
    /// goes through. The orchestrator's own grace-period kills are still
    /// required — see the spec issue in `docs/TRAITS-FROZEN.md`.
    fn spawn(&self, command: &str, args: &[String], opts: SpawnOptions) -> Result<SpawnedChild>;

    /// Launch a trusted workspace tool directly, with a closed environment
    /// constructed after all base, overlay and forced composition. Options
    /// cannot broaden that environment. Implementations share their existing
    /// process owner, admission and supervision; ordinary spawn is unchanged.
    ///
    /// Unsupported implementations refuse before creating a child. They must
    /// never obtain support by forwarding to [`ProcessManager::spawn`].
    ///
    /// A workspace tool is cancelled and shut down only through
    /// [`ExitSignal::signal_group`] on the returned child's exit, which the
    /// task that owns the unreaped child serves. It is never signalled by a
    /// bare pid or group id, so [`ProcessManager::kill`] is not part of its
    /// lifecycle. The answer to a request starts a stop and does not settle
    /// it; see [`ExitSignal::signal_group`].
    fn spawn_workspace_tool(
        &self,
        tool: WorkspaceTool,
        args: &[String],
        opts: SpawnOptions,
    ) -> Result<SpawnedChild> {
        let _ = (tool, args, opts);
        Err(crate::error::Error::other(
            "workspace tool launch unsupported",
        ))
    }
}

/// Kernel-observed identity; unlike a PID, this distinguishes process reuse.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProcessIdentity {
    pub pid: u32,
    pub start: ProcessStart,
}

/// Opaque process start token. Equality is meaningful; ordering and time are not.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProcessStart(String);

impl ProcessStart {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Read bounded opaque text without interpreting an infrastructure format.
    /// Live identities must come from the kernel, never from this parser alone.
    pub fn from_recorded(text: &str) -> Result<Self> {
        if !orch_domain::run::is_valid_process_start(text) {
            return Err(crate::Error::invalid_arguments(
                "invalid process start token",
            ));
        }
        Ok(Self(text.to_owned()))
    }
}

/// Authority for the child's working directory, separate from display paths.
pub enum HeldEntry<'a> {
    Directory(&'a crate::workspace::WorkspaceDirectory),
    SharedRoot(&'a Path),
}

/// Additive held launch request; the immediate port's options stay unchanged.
pub struct HeldSpawn<'a> {
    pub command: &'a str,
    pub args: &'a [String],
    pub entry: HeldEntry<'a>,
    pub env: BTreeMap<String, String>,
    pub stdin: StdioMode,
    pub inherit_env: EnvInheritance,
}

/// One held child. Only a successful durable launch receipt authorizes release.
///
/// Dropping its owner aborts and arranges reap. No pipes are exposed while held.
///
/// ```compile_fail
/// fn twice(child: orch_core::process::HeldChild) {
///     child.release().unwrap();
///     child.release().unwrap();
/// }
/// ```
/// ```compile_fail
/// async fn abort_then_release(child: orch_core::process::HeldChild) {
///     child.abort().await.unwrap();
///     child.release().unwrap();
/// }
/// ```
/// ```compile_fail
/// fn clone(child: orch_core::process::HeldChild) { child.clone(); }
/// ```
/// ```compile_fail
/// fn persist(child: orch_core::process::HeldChild) { serde_json::to_string(&child).unwrap(); }
/// ```
pub struct HeldChild {
    owner: Box<dyn HeldOwner>,
}

impl HeldChild {
    pub fn new(owner: Box<dyn HeldOwner>) -> Self {
        Self { owner }
    }

    pub fn identity(&self) -> &ProcessIdentity {
        self.owner.identity()
    }

    pub fn try_exit(&self) -> Option<ExitOutcome> {
        self.owner.try_exit()
    }

    pub fn release(self) -> Result<SpawnedChild> {
        self.owner.release()
    }

    /// Success confirms the child is gone and reaped, not merely signalled.
    pub async fn abort(self) -> Result<()> {
        self.owner.abort().await
    }
}

/// Infrastructure's owned child and cleanup responsibility.
///
/// Implementations must abort and arrange definite reap on Drop, including a
/// failed release or a cancelled abort future. Keep admission charged until reap
/// or transfer to ordinary supervision. `release` must fail if the child exited
/// while held, and must never launch a replacement. This trait has no fallback
/// to the immediate process port.
#[async_trait]
pub trait HeldOwner: Send {
    fn identity(&self) -> &ProcessIdentity;
    fn try_exit(&self) -> Option<ExitOutcome>;
    fn release(self: Box<Self>) -> Result<SpawnedChild>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentifiedStop {
    NotRunning,
    /// The PID belongs to another process; no signal was sent.
    Replaced,
    Stopped,
}

/// Held launch and identity-aware recovery, beside the unchanged immediate port.
#[async_trait]
pub trait HeldProcessManager: Send + Sync {
    /// Consume admitted launch ownership. Cancellation must retain cleanup and
    /// resource accounting even if preparation outlives its awaiting future.
    /// Recheck a directory handle at handoff and install cwd from its descriptor;
    /// never reopen a task path. No selected executable runs before release.
    async fn spawn_held(
        &self,
        admission: Box<dyn SpawnReservation>,
        request: HeldSpawn<'_>,
    ) -> Result<HeldChild>;

    /// Observe without signalling. Recording this token cannot grant release.
    fn observe(&self, pid: u32) -> Result<Option<ProcessStart>>;

    /// Signal only the matching process identity, then confirm exit and reap.
    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> Result<IdentifiedStop>;
}

/// Yielding admission for a final local launch. Separate from the frozen
/// process port, so assembly can inject it without changing process fakes.
#[async_trait]
pub trait SpawnAdmission: Send + Sync {
    async fn reserve(&self) -> Box<dyn SpawnReservation>;

    /// Whether shutdown has permanently closed this provider's tracker.
    fn is_closed(&self) -> bool {
        false
    }
}

/// Send while queued/reserved. Enter only around a synchronous adapter call.
pub trait SpawnReservation: Send {
    /// Decide tracker admission before durable launch writes. On success the
    /// reservation owns the admission until spawn consumes it or it is dropped.
    fn try_admit(&mut self) -> bool {
        true
    }

    fn enter(self: Box<Self>) -> Box<dyn SpawnScope>;
}

/// A synchronous RAII handoff. Deliberately not Send: never retain across await.
pub trait SpawnScope {}

/// Compatibility default for manually composed engines and process fakes.
#[derive(Default)]
pub struct NoopSpawnAdmission;
struct NoopSpawnReservation;
struct NoopSpawnScope;
impl SpawnScope for NoopSpawnScope {}
#[async_trait]
impl SpawnAdmission for NoopSpawnAdmission {
    async fn reserve(&self) -> Box<dyn SpawnReservation> {
        Box::new(NoopSpawnReservation)
    }
}
impl SpawnReservation for NoopSpawnReservation {
    fn enter(self: Box<Self>) -> Box<dyn SpawnScope> {
        Box::new(NoopSpawnScope)
    }
}

/// The default grace period of `kill_with_grace`.
pub const DEFAULT_KILL_GRACE: Duration = Duration::from_millis(10_000);

/// The interval at which `kill_with_grace` re-checks liveness.
pub const KILL_POLL_INTERVAL: Duration = Duration::from_millis(200);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signal_names() {
        assert_eq!(Signal::Term.to_string(), "SIGTERM");
        assert_eq!(Signal::Kill.to_string(), "SIGKILL");
        assert_eq!(Signal::Int.to_string(), "SIGINT");
        assert_eq!(Signal::Hup.to_string(), "SIGHUP");
    }

    #[test]
    fn stdin_defaults_to_ignore() {
        assert_eq!(SpawnOptions::default().stdin, StdioMode::Ignore);
    }

    const EXITED: ExitOutcome = ExitOutcome {
        code: Some(0),
        signal: None,
    };

    #[test]
    fn exit_state_reads_without_waiting_and_a_lost_notifier_is_never_pending() {
        let (notifier, exit) = ExitSignal::channel();
        assert_eq!(exit.state(), ExitState::Pending);
        // An abandoned notifier, with no outcome ever published, is lost: the
        // read is synchronous, so no budget or schedule can turn it into
        // `Pending`.
        let abandoned = ExitSignal::channel().1;
        assert_eq!(abandoned.state(), ExitState::Lost);
        notifier.notify(EXITED);
        assert_eq!(exit.state(), ExitState::Published(EXITED));
        // Published and then dropped is published, not lost.
        let (notifier, exit) = ExitSignal::channel();
        notifier.notify(EXITED);
        drop(notifier);
        assert_eq!(exit.state(), ExitState::Published(EXITED));
        // An unaffirmed outcome (failed reap) is published but not an exit.
        let unknown = ExitSignal::resolved(ExitOutcome::default());
        assert!(matches!(unknown.state(), ExitState::Published(o) if !o.is_affirmed()));
    }

    #[tokio::test]
    async fn a_group_signal_without_an_owner_sends_nothing() {
        // No owner at all, or an owner that is gone without an exit: unowned.
        let (_notifier, exit) = ExitSignal::channel();
        assert_eq!(
            exit.signal_group(Signal::Kill).outcome().await,
            GroupSignal::Unowned
        );
        let (owner, exit) = ExitSignal::owned_channel();
        drop(owner);
        assert_eq!(
            exit.signal_group(Signal::Kill).outcome().await,
            GroupSignal::Unowned
        );
        // A failed reap is published but proves nothing: still not "reaped".
        let unknown = ExitSignal::resolved(ExitOutcome::default());
        assert_eq!(
            unknown.signal_group(Signal::Kill).outcome().await,
            GroupSignal::Unowned
        );
        // An affirmed exit says the child is gone: nothing to signal.
        assert_eq!(
            ExitSignal::resolved(EXITED)
                .signal_group(Signal::Kill)
                .outcome()
                .await,
            GroupSignal::Reaped
        );
    }

    #[tokio::test]
    async fn the_owner_decides_a_request_after_it_was_made() {
        // The observe/act interval: the request is made while the child looks
        // unreaped; what happens next is decided by the owner, not by the
        // requester's earlier read.
        let (mut owner, exit) = ExitSignal::owned_channel();
        assert_eq!(exit.state(), ExitState::Pending);
        let pending = exit.signal_group(Signal::Kill);
        let request = owner.next_request().await.unwrap();
        assert_eq!(request.signal(), Signal::Kill);
        // The child is reaped before the owner serves the request.
        owner.notify(EXITED);
        drop(request);
        drop(owner);
        assert_eq!(pending.outcome().await, GroupSignal::Reaped);
        // A served request reports what the owner did.
        let (mut owner, exit) = ExitSignal::owned_channel();
        let pending = exit.signal_group(Signal::Kill);
        owner
            .next_request()
            .await
            .unwrap()
            .answer(GroupSignal::Delivered);
        assert_eq!(pending.outcome().await, GroupSignal::Delivered);
    }

    // This manager implements only the four legacy methods. In particular,
    // workspace tools must never obtain authority by reaching `spawn`.
    struct LegacyProcessManager;

    #[async_trait]
    impl ProcessManager for LegacyProcessManager {
        fn is_alive(&self, _pid: u32) -> bool {
            panic!("unsupported tool launch must not inspect a process")
        }

        fn kill(&self, _pid: u32, _signal: Signal) {
            panic!("unsupported tool launch must not signal a process")
        }

        async fn kill_with_grace(&self, _pid: u32, _grace: Duration) {
            panic!("unsupported tool launch must not signal a process")
        }

        fn spawn(
            &self,
            _command: &str,
            _args: &[String],
            _opts: SpawnOptions,
        ) -> Result<SpawnedChild> {
            panic!("unsupported tool launch must not forward to ordinary spawn")
        }
    }

    #[test]
    fn workspace_tools_refuse_before_spawn_on_a_legacy_manager() {
        let pm: &dyn ProcessManager = &LegacyProcessManager;
        for tool in [WorkspaceTool::Git, WorkspaceTool::Rsync] {
            let error = pm
                .spawn_workspace_tool(
                    tool,
                    &["individual argument".into()],
                    SpawnOptions::default(),
                )
                .unwrap_err();
            assert_eq!(error.to_string(), "workspace tool launch unsupported");
        }
    }

    #[test]
    fn spawn_inherits_the_full_environment_by_default() {
        assert_eq!(SpawnOptions::default().inherit_env, EnvInheritance::Full);
    }

    #[test]
    fn credential_shaped_names_are_secret() {
        for name in [
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "OPENROUTER_API_KEY",
            "HF_TOKEN",
            "OMNIROUTE_API_KEY",
            "CLAUDE_CODE_MESSAGING_TOKEN",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "GITHUB_PAT",
            "GH_TOKEN",
            "PGPASSWORD",
            "SMTP_PASS",
            "SSH_AUTH_SOCK",
            "ORCH_WEB_PASSWORD",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "client_secret",
        ] {
            assert!(is_secret_env_name(name), "{name} must be treated as secret");
        }
    }

    #[test]
    fn ordinary_environment_names_are_not_secret() {
        for name in [
            "PATH",
            "HOME",
            "USER",
            "SHELL",
            "LANG",
            "LC_ALL",
            "TERM",
            "TMPDIR",
            "PWD",
            "XDG_CONFIG_HOME",
            "CARGO_HOME",
            "GIT_AUTHOR_NAME",
            "GIT_AUTHOR_EMAIL",
            "GIT_ASKPASS",
            "ANTHROPIC_BASE_URL",
            "NO_PROXY",
            "ORCH_AGENT_ID",
            "KEYCHAIN_PATH",
        ] {
            assert!(!is_secret_env_name(name), "{name} must be inherited");
        }
    }

    #[test]
    fn secret_env_names_honours_exact_passthrough() {
        let inherited = [
            ("ANTHROPIC_API_KEY", "a"),
            ("HF_TOKEN", "b"),
            ("PATH", "/bin"),
            ("hf_token", "c"),
        ]
        .map(|(k, v)| (OsString::from(k), OsString::from(v)));
        let removed = secret_env_names(
            inherited.clone(),
            Some(OsStr::new("ANTHROPIC_API_KEY, OTHER")),
        );
        assert_eq!(
            removed,
            vec![OsString::from("HF_TOKEN"), OsString::from("hf_token")]
        );
        let removed = secret_env_names(inherited, None);
        assert_eq!(removed.len(), 3);
    }

    #[test]
    fn exit_outcome_success_is_code_zero_only() {
        assert!(
            ExitOutcome {
                code: Some(0),
                signal: None
            }
            .success()
        );
        assert!(
            !ExitOutcome {
                code: Some(1),
                signal: None
            }
            .success()
        );
        assert!(
            !ExitOutcome {
                code: None,
                signal: Some(9)
            }
            .success()
        );
    }

    #[tokio::test]
    async fn exit_signal_can_be_awaited_more_than_once() {
        let (notifier, signal) = ExitSignal::channel();
        assert_eq!(signal.try_get(), None);
        notifier.notify(ExitOutcome {
            code: Some(0),
            signal: None,
        });

        for _ in 0..3 {
            assert_eq!(
                signal.wait().await,
                ExitOutcome {
                    code: Some(0),
                    signal: None
                }
            );
        }
        assert_eq!(
            signal.try_get(),
            Some(ExitOutcome {
                code: Some(0),
                signal: None
            })
        );
    }

    #[tokio::test]
    async fn the_first_exit_wins() {
        let (notifier, signal) = ExitSignal::channel();
        notifier.notify(ExitOutcome {
            code: Some(0),
            signal: None,
        });
        notifier.notify(ExitOutcome {
            code: Some(1),
            signal: None,
        });
        assert_eq!(signal.wait().await.code, Some(0));
    }

    #[tokio::test]
    async fn a_subscriber_waiting_before_the_exit_is_woken() {
        let (notifier, signal) = ExitSignal::channel();
        let waiter = tokio::spawn({
            let signal = signal.clone();
            async move { signal.wait().await }
        });
        tokio::task::yield_now().await;
        notifier.notify(ExitOutcome {
            code: Some(7),
            signal: None,
        });
        assert_eq!(waiter.await.unwrap().code, Some(7));
    }

    #[tokio::test]
    async fn dropping_the_notifier_without_an_outcome_does_not_hang() {
        let (notifier, signal) = ExitSignal::channel();
        drop(notifier);
        assert_eq!(
            signal.wait().await,
            ExitOutcome {
                code: None,
                signal: None
            }
        );
    }

    #[tokio::test]
    async fn a_resolved_signal_is_ready_immediately() {
        let signal = ExitSignal::resolved(ExitOutcome {
            code: Some(3),
            signal: None,
        });
        assert_eq!(signal.try_get().unwrap().code, Some(3));
        assert_eq!(signal.wait().await.code, Some(3));
    }
}

/// Immutable correlation supplied by the runtime; never a custody proof.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustodyBinding {
    pub project: String,
    pub run: String,
    pub nonce: String,
}

/// Discovery only. Its bytes do not authorize observation or signalling.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReference(String);
impl RecoveryReference {
    pub fn from_recorded(name: &str) -> Result<Self> {
        if name.len() != 69
            || !name.ends_with(".json")
            || !name.as_bytes()[..64]
                .iter()
                .copied()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(crate::Error::invalid_arguments("invalid custody reference"));
        }
        Ok(Self(name.into()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Missing authority and incomplete evidence remain distinct from exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CustodyRefusal {
    Legacy,
    Missing,
    Inaccessible,
    InvalidRecord,
    BootMismatch,
    IdentityMismatch,
    Authentication,
    StaleOwner,
    AuthorityLost,
    Expired,
    IncompleteLineage,
    UnresolvedWait,
}

/// Each positive value retains a live, authenticated authority implementation.
/// No positive proof is serializable or constructible from a recorded PID.
/// ```compile_fail
/// fn forge(identity: orch_core::process::ProcessIdentity) {
///     let _: Box<dyn orch_core::process::RecoveredCustody> = Box::new(identity);
/// }
/// ```
/// ```compile_fail
/// fn persist(proof: &dyn orch_core::process::TerminalClosure) {
///     serde_json::to_string(proof).unwrap();
/// }
/// ```
pub enum Recovery {
    Continuing(Box<dyn RecoveredCustody>),
    Terminal(Box<dyn TerminalClosure>),
    Unavailable(CustodyRefusal),
    Unproven(CustodyRefusal),
}

#[async_trait]
pub trait RecoveredCustody: Send + Sync {
    fn binding(&self) -> &CustodyBinding;
    fn identity(&self) -> &ProcessIdentity;
    async fn query(&self) -> Result<Recovery>;
    async fn terminate(&self, grace: Duration) -> Result<Recovery>;
}

#[async_trait]
pub trait TerminalClosure: Send + Sync {
    fn binding(&self) -> &CustodyBinding;
    fn identity(&self) -> &ProcessIdentity;
    fn outcome(&self) -> ExitOutcome;
    fn closure_id(&self) -> &str;
    /// Runtime has already committed its own correlated settlement. No SQL here.
    async fn acknowledge(
        &self,
        settlement: &str,
    ) -> Result<std::result::Result<(), CustodyRefusal>>;
}

/// The recoverable port has an asynchronous release because authentication may
/// wait for a bounded remote reply. The legacy HeldChild API stays synchronous.
pub struct RecoverableHeldChild {
    owner: Box<dyn RecoverableHeldOwner>,
}
impl RecoverableHeldChild {
    pub fn new(owner: Box<dyn RecoverableHeldOwner>) -> Self {
        Self { owner }
    }
    pub fn identity(&self) -> &ProcessIdentity {
        self.owner.identity()
    }
    pub fn try_exit(&self) -> Option<ExitOutcome> {
        self.owner.try_exit()
    }
    pub async fn release(self) -> Result<SpawnedChild> {
        self.owner.release().await
    }
    pub async fn abort(self) -> Result<()> {
        self.owner.abort().await
    }
}
#[async_trait]
pub trait RecoverableHeldOwner: Send {
    fn identity(&self) -> &ProcessIdentity;
    fn try_exit(&self) -> Option<ExitOutcome>;
    async fn release(self: Box<Self>) -> Result<SpawnedChild>;
    async fn abort(self: Box<Self>) -> Result<()>;
}

/// An additive inactive port. The implementation's owner is an opaque acquired
/// lock, never a path, boolean assertion, or a deserialized capability.
#[async_trait]
pub trait RecoverableProcessManager: Send + Sync {
    type Owner: Send + Sync;
    async fn spawn_recoverable(
        &self,
        _admission: Box<dyn SpawnReservation>,
        _request: HeldSpawn<'_>,
        _binding: CustodyBinding,
        _owner: &Self::Owner,
    ) -> Result<(RecoverableHeldChild, RecoveryReference)> {
        Err(crate::Error::other("recoverable launch unsupported"))
    }
    async fn recover(
        &self,
        _owner: &Self::Owner,
        _binding: &CustodyBinding,
        _identity: &ProcessIdentity,
        _reference: &RecoveryReference,
    ) -> Result<Recovery> {
        Ok(Recovery::Unavailable(CustodyRefusal::Legacy))
    }
}
