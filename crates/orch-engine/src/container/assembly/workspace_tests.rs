//! The inactive native owner through its actual constructor with a real Git
//! project, the checked workspace and the held process supervisor. Every agent
//! is a synthetic shell command in a private 0700 root; nothing here reaches a
//! real agent CLI, network, daemon or the developer's home.

use super::tests::{environment, fixture_root, holder, image, reacquire, seams};
use super::*;
use crate::container::held_launch::{HoldAck, HoldGate};
use crate::orchestrator::lifecycle_v2::assembly::typed::{
    self, Failure, Finish, Phase as Reached, Settled, Start, Store,
};
use orch_core::process::{
    ExitOutcome, ExitSignal, HeldProcessManager, ProcessIdentity, ProcessManager, Signal,
    SpawnOptions,
};
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, StorageExt,
    intents::{Intent, IntentPayload},
    leases::{ClaimOutcome, Lease, NewLease},
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus, WorkspaceMode};
use std::{
    future::Future,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

const TASK: &str = "tsk_wks0001";
const AGENT: &str = "wks-agent";
const WAIT: Duration = Duration::from_secs(30);
/// How long a held write waits for its controller before failing closed.
const WATCHDOG: Duration = Duration::from_secs(60);

fn caller() -> Caller {
    Caller {
        project: "synthetic-assembly".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

/// Saves the dispatch state as `dispatch.set` will.
async fn save_dispatch(runtime: &NativeRuntime, on: bool) {
    runtime
        .inner
        .storage
        .saved_dispatch(caller())
        .expect("the owner's switch")
        .save(on)
        .await
        .expect("the state is saved");
}

/// The one Git construction of this file: a closed environment, a private
/// HOME and no global or system configuration.
fn git_output(root: &Path, args: &[&str]) -> std::process::Output {
    std::process::Command::new("/usr/bin/git")
        .args(args)
        .current_dir(root)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap()
}

fn git(root: &Path, args: &[&str]) {
    let result = git_output(root, args);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

/// The three rows a start's receipt is written against.
struct Fields {
    intent: Option<orch_core::store::intents::Intent>,
    task: orch_core::store::Record,
    agent: orch_core::store::Record,
}

/// One private project with a real repository and the native owner built by
/// the production constructor. `canary` lives in the project, outside every
/// workspace, and must never change.
struct Fixture {
    /// The owned root. `None` for an owner that adopts a root some other
    /// process created, whose controller removes it.
    root: Option<tempfile::TempDir>,
    path: PathBuf,
    runtime: NativeRuntime,
}

impl Fixture {
    async fn new() -> Self {
        Self::open(None).await.0
    }

    /// The same owner with a barrier at each launched helper and a scripted
    /// elapsed source that can hold the writer at the start's two writes. A
    /// held write is bounded so that a stray run ends; an expiry fails the
    /// write closed and invalidates whatever the controller did with it.
    async fn hooked() -> (Self, Hooks) {
        Self::hooked_for(Some(WATCHDOG)).await
    }

    /// As `hooked`, with the hold's own bound: `None` holds until the
    /// controller acts or is gone, and has no expiry at all.
    async fn hooked_for(bound: Option<Duration>) -> (Self, Hooks) {
        let (fixture, hooks) = Self::open(Some(bound)).await;
        (fixture, hooks.unwrap())
    }

    async fn open(hooked: Option<Option<Duration>>) -> (Self, Option<Hooks>) {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        // The agent's private record of itself, outside any task workspace.
        std::fs::create_dir(root.path().join("obs")).unwrap();
        std::fs::write(root.path().join("base"), b"synthetic").unwrap();
        std::fs::write(root.path().join("canary"), b"outside-canary").unwrap();
        git(root.path(), &["init", "-b", "main"]);
        git(root.path(), &["config", "user.name", "Synthetic"]);
        git(
            root.path(),
            &["config", "user.email", "synthetic@example.invalid"],
        );
        git(root.path(), &["add", "base", "canary"]);
        git(root.path(), &["commit", "-m", "base"]);
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder()).unwrap());
        let mut seams = seams(root.path());
        seams.ids = Arc::new(orch_core::test_support::SeqIdGenerator::new());
        let (runtime, hooks) = if let Some(bound) = hooked {
            let (gate, holds) = HoldGate::new();
            let (script, reads) = Script::new(bound);
            let (sink, faults) = std::sync::mpsc::channel();
            let inactive = build_with_seam(
                root.path().to_path_buf(),
                data,
                caller(),
                image(root.path()),
                environment(root.path()),
                seams,
                script.source(),
                TestSeam {
                    gate: Some(gate),
                    faults: Some(sink),
                },
            )
            .await
            .unwrap();
            let runtime = NativeRuntime {
                inner: Arc::new(inactive),
                retained_drain: Default::default(),
            };
            (
                runtime,
                Some(Hooks {
                    holds,
                    reads,
                    script,
                    faults: faults.recv().expect("the storage's fault control"),
                }),
            )
        } else {
            let runtime = NativeRuntime::build(
                root.path().to_path_buf(),
                data,
                caller(),
                image(root.path()),
                environment(root.path()),
                seams,
            )
            .await
            .unwrap();
            // The served runtime asks the saved switch (R44).
            save_dispatch(&runtime, true).await;
            (runtime, None)
        };
        let path = root.path().to_path_buf();
        (
            Self {
                root: Some(root),
                path,
                runtime,
            },
            hooks,
        )
    }

    /// Leaves the project to whoever made the directory around it, so that
    /// nothing this process does, an unwind included, removes it. The fixture
    /// parent's controller removes it only once it has confirmed the parent's
    /// wait and the helper's absence.
    fn keep_root(&mut self) {
        if let Some(root) = self.root.take() {
            let _ = root.keep();
        }
    }

    /// An owner built over a root that an earlier, now lost, owner left.
    async fn adopt(path: &Path) -> Self {
        let data = Arc::new(
            DataDir::acquire(&path.join("data"), &holder())
                .unwrap_or_else(|e| panic!("the lost owner kept its lock: {e:?}")),
        );
        let mut recovered = seams(path);
        recovered.ids = Arc::new(orch_core::test_support::SeqIdGenerator::new());
        let runtime = NativeRuntime::build(
            path.to_path_buf(),
            data,
            caller(),
            path.join("held-image"),
            environment(path),
            recovered,
        )
        .await
        .unwrap();
        save_dispatch(&runtime, true).await;
        Self {
            root: None,
            path: path.to_path_buf(),
            runtime,
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }

    /// The directory the run executes in once its record is committed.
    fn workspace(&self) -> PathBuf {
        self.path().join(".orchestry/workspaces").join(TASK)
    }

    async fn seed(&self, mode: WorkspaceMode, command: &str) {
        self.seed_task(TASK, AGENT, mode, command).await;
    }

    async fn seed_task(&self, task: &str, agent: &str, mode: WorkspaceMode, command: &str) {
        let (task, agent, command) = (task.to_owned(), agent.to_owned(), command.to_owned());
        self.runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let mut row = orch_core::test_support::make_task();
                row.id = task;
                row.status = TaskStatus::Todo;
                row.attempts = 0;
                row.assignee = None;
                row.workspace_mode = Some(mode);
                u.create(Entity::Task(Box::new(row)))?;
                let mut row = orch_core::test_support::make_agent();
                row.id = agent;
                row.adapter = "shell".into();
                row.status = AgentStatus::Idle;
                row.current_task = None;
                row.config.command = Some(command);
                u.create(Entity::Agent(Box::new(row)))?;
                Ok(())
            })
            .await
            .unwrap();
    }

    fn request(&self, task: &str, agent: &str, key: &str) -> NativeDispatch {
        NativeDispatch {
            task: task.into(),
            agent: agent.into(),
            key: format!("synthetic-workspace-{key}"),
            explicit: false,
        }
    }

    async fn dispatch(&self, key: &str) -> NativeJob {
        self.runtime
            .dispatch(self.request(TASK, AGENT, key))
            .await
            .unwrap()
    }

    async fn run(&self, id: &str) -> Option<orch_domain::Run> {
        let view = self.runtime.inner.storage.read(caller()).await.unwrap();
        match view.get(EntityKind::Run, id).await.unwrap()?.entity {
            Entity::Run(run) => Some(*run),
            other => panic!("{other:?}"),
        }
    }

    async fn task(&self, id: &str) -> orch_domain::Task {
        let view = self.runtime.inner.storage.read(caller()).await.unwrap();
        match view
            .get(EntityKind::Task, id)
            .await
            .unwrap()
            .unwrap()
            .entity
        {
            Entity::Task(task) => *task,
            other => panic!("{other:?}"),
        }
    }

    async fn agent(&self, id: &str) -> orch_domain::Agent {
        let view = self.runtime.inner.storage.read(caller()).await.unwrap();
        match view
            .get(EntityKind::Agent, id)
            .await
            .unwrap()
            .unwrap()
            .entity
        {
            Entity::Agent(agent) => *agent,
            other => panic!("{other:?}"),
        }
    }

    async fn leases(&self) -> usize {
        let view = self.runtime.inner.storage.read(caller()).await.unwrap();
        view.read_leases().await.unwrap().len()
    }

    /// The stored intent, task and agent of the start, as rows.
    async fn fields(&self) -> Fields {
        let view = self.runtime.inner.storage.read(caller()).await.unwrap();
        Fields {
            intent: view.read_intent(1).await.unwrap(),
            task: view.get(EntityKind::Task, TASK).await.unwrap().unwrap(),
            agent: view.get(EntityKind::Agent, AGENT).await.unwrap().unwrap(),
        }
    }

    /// The project's own files outside `.orchestry` and `data`, by name and
    /// bytes. A hostile or confused agent must not change this set.
    fn outside(&self) -> Vec<(String, Vec<u8>)> {
        let mut seen = Vec::new();
        for entry in std::fs::read_dir(self.path()).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if matches!(
                name.as_str(),
                ".orchestry"
                    | "obs"
                    | "data"
                    | "held-image"
                    | "bash"
                    | "claude-prompts"
                    | "global.yml"
            ) || environment_shim(&name)
            {
                continue;
            }
            let bytes = if entry.file_type().unwrap().is_file() {
                std::fs::read(entry.path()).unwrap()
            } else {
                Vec::new()
            };
            seen.push((name, bytes));
        }
        seen.sort();
        seen
    }
}

fn environment_shim(name: &str) -> bool {
    matches!(
        name,
        "claude"
            | "codex"
            | "cursor"
            | "cursor-agent"
            | "agent"
            | "opencode"
            | "pi"
            | "grok"
            | "agy"
    )
}

async fn appeared(path: &Path) {
    tokio::time::timeout(WAIT, async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{} never appeared", path.display()));
}

async fn until<F: Future<Output = bool>>(what: &str, mut check: impl FnMut() -> F) {
    tokio::time::timeout(WAIT, async {
        while !check().await {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never arrived: {what}"));
}

/// Which of a start's two writer jobs a held read belongs to, counted from the
/// moment the controller armed the script for one helper.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Write {
    /// The receipt, before it commits.
    Receipt,
    /// The check that must precede the release, after the receipt committed.
    ReleaseCheck,
    /// Any later write: nothing the start does is expected to reach it.
    Unexpected(usize),
}

/// The hold ended before the controller could act on it.
#[derive(Debug, PartialEq, Eq)]
struct Expired;

/// How a held write ended, if it has: the one decision of the hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    /// Nobody has decided: the write is the writer's held job.
    Held,
    /// The controller answered while the hold was open: go on (`true`) or stop.
    Answered(bool),
    /// The hold ran out, or its controller went, before any answer.
    Expired,
}

/// The one place a held write is decided, under one lock. The controller's
/// action and the writer's expiry both go through it: whichever arrives first
/// after the deadline records `Expired`, and an answer recorded before that is
/// honoured by the writer even if it only arrives after the deadline. The
/// controller's `Ok` therefore means exactly that the write will observe its
/// answer, and an expiry the writer has decided can never be acted on.
struct Decision {
    state: Mutex<Verdict>,
    changed: std::sync::Condvar,
    /// When the hold runs out; `None` holds until it is answered or dropped.
    deadline: Option<std::time::Instant>,
}

/// A point in the writer's wait where a test can hold the writer still.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Point {
    /// The writer has announced the write and not yet begun to wait.
    BeforeWait,
    /// The writer's own timeout fired and it has not yet recorded the expiry.
    AfterTimeout,
}

impl Decision {
    fn new(bound: Option<Duration>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(Verdict::Held),
            changed: std::sync::Condvar::new(),
            deadline: bound.map(|bound| std::time::Instant::now() + bound),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Verdict> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whoever looks at an undecided hold after its deadline decides it.
    fn lapse(&self, state: &mut Verdict) {
        if *state == Verdict::Held
            && self
                .deadline
                .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            *state = Verdict::Expired;
        }
    }

    fn held(&self) -> std::result::Result<(), Expired> {
        let mut state = self.lock();
        self.lapse(&mut state);
        match *state {
            Verdict::Expired => Err(Expired),
            _ => Ok(()),
        }
    }

    fn answer(&self, go: bool) -> std::result::Result<(), Expired> {
        let mut state = self.lock();
        self.lapse(&mut state);
        match *state {
            Verdict::Held => {
                *state = Verdict::Answered(go);
                self.changed.notify_all();
                Ok(())
            }
            _ => Err(Expired),
        }
    }

    /// The controller is gone: nothing may answer this hold any more.
    fn abandon(&self) {
        let mut state = self.lock();
        if *state == Verdict::Held {
            *state = Verdict::Expired;
            self.changed.notify_all();
        }
    }

    /// The writer's side: waits for the decision and returns it. `at` is told
    /// of each point where a test may hold the writer, outside the lock.
    fn wait(&self, at: &dyn Fn(Point)) -> Verdict {
        at(Point::BeforeWait);
        let mut state = self.lock();
        loop {
            if *state != Verdict::Held {
                return *state;
            }
            match self.deadline {
                None => {
                    state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
                }
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(std::time::Instant::now());
                    if left.is_zero() {
                        // Timed out, and nothing has decided yet: the controller
                        // may still arrive before the expiry is recorded.
                        drop(state);
                        at(Point::AfterTimeout);
                        state = self.lock();
                        self.lapse(&mut state);
                    } else {
                        state = self
                            .changed
                            .wait_timeout(state, left)
                            .unwrap_or_else(|e| e.into_inner())
                            .0;
                    }
                }
            }
        }
    }
}

/// What a held writer job announces to the controller. The job is the start's
/// own write, running on the storage writer thread, and it stays exactly where
/// it is until the controller answers: `pass` lets it go on, `stop` makes the
/// elapsed observation fail so that the guard refuses it. It names the helper
/// the script was armed for and which write it is, and shares the one decision
/// with the write: acting on, or judging by, an expired hold is a failure.
struct ReadAck {
    helper: ProcessIdentity,
    write: Write,
    /// Measured at the read itself, on the thread that ran it.
    on_writer: bool,
    decision: Arc<Decision>,
}

impl ReadAck {
    /// Whether the write is still the writer's held job: it has not run out.
    fn held(&self) -> std::result::Result<(), Expired> {
        self.decision.held()
    }

    fn act(self, go: bool) -> std::result::Result<(), Expired> {
        self.decision.answer(go)
    }

    fn pass(self) -> std::result::Result<(), Expired> {
        self.act(true)
    }

    fn stop(self) -> std::result::Result<(), Expired> {
        self.act(false)
    }
}

impl Drop for ReadAck {
    /// A controller that drops its acknowledgement unanswered has gone.
    fn drop(&mut self) {
        self.decision.abandon();
    }
}

/// Holds the writer still at one point of one write's wait until released.
struct Gate {
    write: Write,
    point: Point,
    reached: std::sync::mpsc::Sender<()>,
    resume: Mutex<std::sync::mpsc::Receiver<()>>,
}

/// The test's side of a [`Gate`].
struct GateControl {
    reached: std::sync::mpsc::Receiver<()>,
    resume: std::sync::mpsc::Sender<()>,
}

impl GateControl {
    /// Waits until the writer is held at the gate.
    async fn reached(&self) {
        until("the writer reached the gate", || async {
            self.reached.try_recv().is_ok()
        })
        .await;
    }

    fn release(&self) {
        let _ = self.resume.send(());
    }
}

/// A scripted elapsed source below the real guard. While armed for a helper, a
/// read that runs on the storage writer thread is announced and held; every
/// other read is counted and answered at once.
#[derive(Clone)]
struct Script {
    armed: Arc<Mutex<Option<Armed>>>,
    reads: Arc<AtomicUsize>,
    acks: tokio::sync::mpsc::UnboundedSender<ReadAck>,
    bound: Option<Duration>,
    /// A shorter bound for one write only.
    short: Arc<Mutex<Option<(Write, Duration)>>>,
    gate: Arc<Mutex<Option<Gate>>>,
}

struct Armed {
    helper: ProcessIdentity,
    seen: usize,
}

impl Script {
    fn new(bound: Option<Duration>) -> (Self, tokio::sync::mpsc::UnboundedReceiver<ReadAck>) {
        let (acks, receiver) = tokio::sync::mpsc::unbounded_channel();
        let script = Self {
            armed: Arc::new(Mutex::new(None)),
            reads: Arc::new(AtomicUsize::new(0)),
            acks,
            bound,
            short: Arc::new(Mutex::new(None)),
            gate: Arc::new(Mutex::new(None)),
        };
        (script, receiver)
    }

    fn source(&self) -> ElapsedSeam {
        let me = self.clone();
        ElapsedSeam::scripted(move |session| {
            let index = me.reads.fetch_add(1, Ordering::SeqCst) + 1;
            let on_writer = std::thread::current().name() == Some("sqlite-writer");
            let held = if on_writer {
                let mut armed = me.armed.lock().unwrap_or_else(|e| e.into_inner());
                armed.as_mut().map(|armed| {
                    let write = match armed.seen {
                        0 => Write::Receipt,
                        1 => Write::ReleaseCheck,
                        n => Write::Unexpected(n),
                    };
                    armed.seen += 1;
                    (armed.helper.clone(), write)
                })
            } else {
                None
            };
            if let Some((helper, write)) = held {
                let bound = match *me.short.lock().unwrap_or_else(|e| e.into_inner()) {
                    Some((short, bound)) if short == write => Some(bound),
                    _ => me.bound,
                };
                let decision = Decision::new(bound);
                let ack = ReadAck {
                    helper,
                    write,
                    on_writer,
                    decision: decision.clone(),
                };
                // A write nobody can be told of is one nobody can decide: the
                // controller is gone, and the write is refused as it is for a
                // hold that ran out. It never goes on unannounced.
                if me.acks.send(ack).is_err() {
                    return Err(std::io::Error::other("controller gone"));
                }
                let at = |point: Point| me.hold_at(write, point);
                match decision.wait(&at) {
                    Verdict::Answered(true) => {}
                    Verdict::Answered(false) => {
                        return Err(std::io::Error::other("scripted stop"));
                    }
                    // Closed, never open: the write is refused, and the
                    // controller can see that it ran out.
                    Verdict::Expired | Verdict::Held => {
                        return Err(std::io::Error::other("controller gone"));
                    }
                }
            }
            Ok(orch_core::clock::ElapsedSample {
                origin: orch_core::clock::ElapsedOrigin {
                    boot_id: "00000000-0000-4000-8000-000000000001".into(),
                    session: session.into(),
                },
                millis: 1_000 + index as u64,
            })
        })
    }

    /// Holds the writer at `point` of `write` if a gate asks for it, once.
    fn hold_at(&self, write: Write, point: Point) {
        let gate = {
            let mut slot = self.gate.lock().unwrap_or_else(|e| e.into_inner());
            match slot.as_ref() {
                Some(gate) if (gate.write, gate.point) == (write, point) => slot.take(),
                _ => None,
            }
        };
        if let Some(gate) = gate {
            let _ = gate.reached.send(());
            let _ = gate
                .resume
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .recv_timeout(WATCHDOG);
        }
    }

    /// Hold the writer still, once, at `point` of `write`.
    fn gate(&self, write: Write, point: Point) -> GateControl {
        let (reached, seen) = std::sync::mpsc::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        *self.gate.lock().unwrap_or_else(|e| e.into_inner()) = Some(Gate {
            write,
            point,
            reached,
            resume: Mutex::new(wait),
        });
        GateControl {
            reached: seen,
            resume,
        }
    }

    /// Make the hold of one write run out after `bound`, whatever the default.
    fn expire(&self, write: Write, bound: Duration) {
        *self.short.lock().unwrap_or_else(|e| e.into_inner()) = Some((write, bound));
    }

    /// Hold the next two writer reads, for this helper and no other.
    fn arm(&self, helper: &ProcessIdentity) {
        *self.armed.lock().unwrap_or_else(|e| e.into_inner()) = Some(Armed {
            helper: helper.clone(),
            seen: 0,
        });
    }

    fn disarm(&self) {
        *self.armed.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

/// The controller's two inboxes: each launched helper, announced before its
/// start can observe, commit or release it, and each held writer read.
struct Hooks {
    holds: tokio::sync::mpsc::UnboundedReceiver<HoldAck>,
    reads: tokio::sync::mpsc::UnboundedReceiver<ReadAck>,
    script: Script,
    /// Arms a synthetic fault at the writer's next COMMIT.
    faults: CommitControl,
}

impl Hooks {
    async fn helper(&mut self) -> HoldAck {
        tokio::time::timeout(WAIT, self.holds.recv())
            .await
            .expect("a helper must be launched")
            .expect("the owner outlives its helper")
    }

    async fn writer_read(&mut self) -> ReadAck {
        tokio::time::timeout(WAIT, self.reads.recv())
            .await
            .expect("the start must reach its next write")
            .expect("the owner outlives its start")
    }
}

/// Whether a helper is still the process it was launched as: the same PID with
/// the same kernel start identity. A zombie or a reused PID is not.
struct Observer(LinuxHeldProcessManager);

impl Observer {
    fn of(project: &Path) -> Self {
        let manager = LinuxHeldProcessManager::new(
            &project.join("held-image"),
            None,
            Arc::new(SpawnWork::default()),
            1,
        )
        .unwrap();
        Self(manager)
    }

    fn alive(&self, identity: &ProcessIdentity) -> bool {
        self.0.observe(identity.pid).unwrap().as_ref() == Some(&identity.start)
    }

    async fn gone(&self, identity: &ProcessIdentity) {
        until("the helper identity ended", || async {
            !self.alive(identity)
        })
        .await;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The receipt is the writer's current job and nothing of it is committed.
    BeforeReceiptCommit,
    /// The receipt is committed and the release check is the writer's job.
    AfterCommitBeforeRelease,
}

impl Phase {
    /// The one write that is the writer's held job in this phase.
    fn write(self) -> Write {
        match self {
            Phase::BeforeReceiptCommit => Write::Receipt,
            Phase::AfterCommitBeforeRelease => Write::ReleaseCheck,
        }
    }
}

/// Everything the controller itself looked at while a writer job was held,
/// with what the held write itself announced.
#[derive(Clone, Debug)]
struct Seen {
    /// What the acknowledgement of the held write said of itself.
    on_writer: bool,
    ack_helper: ProcessIdentity,
    ack_write: Write,
    /// The hold had not run out when the look was over.
    held_through: bool,
    status: RunStatus,
    run_pid: Option<u32>,
    run_start: Option<String>,
    /// The helper the controller was shown by the launch barrier.
    helper: ProcessIdentity,
    helper_alive: bool,
    marker: Option<String>,
}

impl Seen {
    /// What a controller sees in the owner's own project, through its own
    /// read of the claim's run, its own check of the helper's identity and
    /// the agent's own record, with the held write it is looking beside.
    async fn look(
        f: &Fixture,
        observer: &Observer,
        helper: &ProcessIdentity,
        ack: &ReadAck,
    ) -> Self {
        let run = f.run("run_0000001").await.expect("the claim's run");
        let seen = Self {
            on_writer: ack.on_writer,
            ack_helper: ack.helper.clone(),
            ack_write: ack.write,
            held_through: false,
            status: run.status,
            run_pid: run.pid,
            run_start: run.process_start,
            helper: helper.clone(),
            helper_alive: observer.alive(helper),
            marker: marker(f),
        };
        // The look is over: the write has been held for all of it.
        Self {
            held_through: ack.held().is_ok(),
            ..seen
        }
    }
}

/// The one judgement of a phase. It fails for a phase that was missed, for a
/// write that is not that phase's, for an acknowledgement of another helper,
/// for a hold that ran out, for a helper that is not the one the run names and
/// for a helper that is gone or that has already run the agent. The held
/// writer job, not the stored row, is what places the phase; the row only has
/// to agree with it.
fn witness(phase: Phase, seen: &Seen) -> std::result::Result<(), String> {
    if !seen.on_writer {
        return Err("the read was not held on the storage writer".into());
    }
    if seen.ack_helper != seen.helper {
        return Err(format!(
            "the held write is armed for another helper: {:?} is not {:?}",
            seen.ack_helper, seen.helper
        ));
    }
    if seen.ack_write != phase.write() {
        return Err(format!(
            "the held write is {:?}, not the {phase:?} write",
            seen.ack_write
        ));
    }
    if !seen.held_through {
        return Err("the hold ran out before the look was over".into());
    }
    if !seen.helper_alive {
        return Err(format!("helper {:?} is not alive", seen.helper));
    }
    if let Some(marker) = &seen.marker {
        return Err(format!("the agent already ran: {marker}"));
    }
    match phase {
        Phase::BeforeReceiptCommit => {
            if seen.status != RunStatus::Preparing
                || seen.run_pid.is_some()
                || seen.run_start.is_some()
            {
                return Err(format!("the receipt is already committed: {seen:?}"));
            }
        }
        Phase::AfterCommitBeforeRelease => {
            if seen.status != RunStatus::Running {
                return Err(format!("the receipt is not committed: {seen:?}"));
            }
            if seen.run_pid != Some(seen.helper.pid)
                || seen.run_start.as_deref() != Some(seen.helper.start.as_str())
            {
                return Err(format!(
                    "the committed receipt names another process than the helper: {seen:?}"
                ));
            }
        }
    }
    Ok(())
}

/// The typed outcome of a completion, whole. Nothing here reads a rendering.
fn settled(completion: &NativeCompletion) -> Settled {
    let typed = completion.typed();
    // The coarse views of the same value agree with its typed shape.
    assert_eq!(completion.failed(), matches!(typed, Settled::Failed(_)));
    assert_eq!(completion.replayed(), typed == Settled::Replay);
    typed
}

/// A start refused after its claim: the phase it had reached and the exact
/// typed cause. The two cleanup slots are empty.
fn refused_after_claim(phase: Reached, cause: Start) -> Settled {
    Settled::Failed(Failure::Start(Start::AfterClaim {
        phase,
        cause: Box::new(cause),
        cleanup: None,
        delivery_cleanup: None,
    }))
}

/// The exact typed outcome, or why it is not.
fn expect(completion: &NativeCompletion, expected: &Settled) -> std::result::Result<(), String> {
    let actual = settled(completion);
    if &actual == expected {
        Ok(())
    } else {
        Err(format!("expected {expected:?}, not {actual:?}"))
    }
}

/// The refusal of a stop at the receipt: nothing was written, and the failed
/// run is settled by its finish. Before E753 O-1 the typed start failure was
/// the worker's own error here.
fn receipt_stopped() -> Settled {
    Settled::Finished(Finish::Committed)
}

async fn assert_receipt_refusal(fixture: &Fixture, completion: &NativeCompletion) {
    expect(completion, &receipt_stopped()).expect("the refused receipt settled");
    let run = fixture
        .run("run_0000001")
        .await
        .expect("the refused receipt has a run");
    assert_eq!((run.status, run.pid), (RunStatus::Failed, None));
    assert!(
        run.error
            .as_deref()
            .is_some_and(|error| error.ends_with("stale lease lineage or epoch")),
        "{run:?}"
    );
    assert_eq!(fixture.leases().await, 0);
}

/// The refusal of a stop at the release check: the committed receipt stands,
/// the stop outranked the start's own failure and settled nothing.
fn release_stopped() -> Settled {
    Settled::Failed(Failure::ElapsedStopped {
        adapter: None,
        cleanup: None,
        start: Some(Box::new(Start::AfterClaim {
            phase: Reached::RunningConfirmed,
            cause: Box::new(Start::Store(Store::StaleEpoch)),
            cleanup: None,
            delivery_cleanup: None,
        })),
    })
}

/// A failed receipt or release check whose answer was lost.
fn storage_failed() -> Store {
    Store::Backend(typed::Core::DomainOther(
        "SQLite storage operation failed".into(),
    ))
}

/// What a daemon-owned write answers when its COMMIT was unknown and its
/// evidence shows nothing durable.
fn not_committed() -> Store {
    Store::Backend(typed::Core::DomainOther(
        "daemon write did not commit".into(),
    ))
}

/// Why a dispatch was not admitted, from the error's own typed failure.
fn refused(error: &NativeDispatchError) -> Failure {
    error.typed()
}

fn key_conflict() -> Failure {
    Failure::Start(Start::RequestKeyConflict)
}

async fn finished(job: NativeJob) -> NativeCompletion {
    tokio::time::timeout(WAIT, job.wait())
        .await
        .expect("the run must settle")
        .expect("the lifecycle must answer")
}

/// A child that holds still until `stop` exists.
const HOLD: &str = "O=$HOME/obs; printf '%s' $$ > $O/pid; printf up > $O/ready; \
    while [ ! -f $O/stop ]; do /bin/sleep 0.02; done";

/// The exact process a run recorded: its PID with its kernel start identity.
fn recorded(run: &orch_domain::Run) -> ProcessIdentity {
    ProcessIdentity {
        pid: run.pid.expect("the run recorded its process"),
        start: orch_core::process::ProcessStart::from_recorded(
            run.process_start
                .as_deref()
                .expect("the run recorded its start identity"),
        )
        .unwrap(),
    }
}

#[tokio::test]
async fn a_task_workspace_confines_the_held_agent_and_leaves_the_outside_alone() {
    for mode in [WorkspaceMode::Worktree, WorkspaceMode::Isolated] {
        let f = Fixture::new().await;
        // Only the child's own descriptor table and directory are observed.
        f.seed(
            mode,
            "pwd -P > cwd-record; /bin/ls /proc/self/fd > fd-record; printf x >> marker",
        )
        .await;
        let before = f.outside();
        assert!(
            before.iter().any(|(name, _)| name == "canary"),
            "{before:?}"
        );
        let completion = finished(f.dispatch("confined").await).await;
        assert!(!completion.failed(), "{mode}: {completion:?}");

        let workspace = f.workspace();
        let cwd = std::fs::read_to_string(workspace.join("cwd-record")).unwrap();
        assert_eq!(
            Path::new(cwd.trim()),
            std::fs::canonicalize(&workspace).unwrap(),
            "{mode}: the agent runs in its own task workspace"
        );
        assert_eq!(
            std::fs::read_to_string(workspace.join("fd-record"))
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["0", "1", "2", "3"],
            "{mode}: no control descriptor reaches the agent beyond its three standard \
             streams and the listing's own directory handle"
        );
        assert_eq!(
            std::fs::read_to_string(workspace.join("marker")).unwrap(),
            "x",
            "{mode}: the agent body ran exactly once"
        );
        assert_eq!(
            f.outside(),
            before,
            "{mode}: the project outside is untouched"
        );

        let run = f.run("run_0000001").await.expect("one run");
        assert!(
            f.run("run_0000002").await.is_none(),
            "{mode}: no second run"
        );
        assert_eq!(run.status, RunStatus::Succeeded, "{mode}");
        assert_eq!(
            Path::new(&run.workspace_path),
            workspace,
            "{mode}: the run records the confined path it executed in"
        );
        assert!(run.pid.is_some() && run.process_start.is_some(), "{mode}");
        let report = f.runtime.shutdown().await;
        assert_eq!((report.failed, report.workspace_outstanding), (0, vec![]));
        let data = f.path().join("data");
        drop(f.runtime);
        reacquire(&data).await;
    }
}

#[tokio::test]
async fn claim_and_identity_are_visible_while_the_child_runs_and_a_term_ignoring_child_is_reaped_on_cancel()
 {
    let f = Fixture::new().await;
    let observer = Observer::of(f.path());
    f.seed(
        WorkspaceMode::Worktree,
        &format!("trap '' TERM; {HOLD}; printf done > $HOME/obs/after-stop"),
    )
    .await;
    let job = f.dispatch("cancel").await;
    let obs = f.path().join("obs");
    appeared(&obs.join("ready")).await;

    // The claim is durable and names the same process the agent reports as itself.
    let pid: u32 = std::fs::read_to_string(obs.join("pid"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let task = f.task(TASK).await;
    assert_eq!(task.status, TaskStatus::InProgress);
    assert_eq!(task.assignee.as_deref(), Some(AGENT));
    assert_eq!(f.agent(AGENT).await.current_task.as_deref(), Some(TASK));
    assert_eq!(f.leases().await, 1);
    let run = f.run("run_0000001").await.unwrap();
    assert_eq!(run.status, RunStatus::Running);
    assert_eq!(run.pid, Some(pid));
    let identity = recorded(&run);
    assert!(
        observer.alive(&identity),
        "the recorded identity is the live child"
    );
    assert!(
        !f.runtime.inner.work.is_idle(),
        "the tracked drain holds the live child"
    );

    assert!(f.runtime.cancel(TASK).await, "cancel is accepted");
    let completion = finished(job).await;
    assert_eq!(
        settled(&completion),
        Settled::Finished(Finish::Committed),
        "{completion:?}"
    );
    assert!(!obs.join("after-stop").exists());
    assert!(
        !observer.alive(&identity),
        "the TERM-ignoring child is gone once its run has settled"
    );
    assert!(f.runtime.inner.work.is_idle(), "the tracked drain is empty");
    assert_eq!(f.leases().await, 0);
    let run = f.run("run_0000001").await.unwrap();
    assert_eq!(run.status, RunStatus::Cancelled);
    assert_eq!(f.agent(AGENT).await.current_task, None);
    let report = f.runtime.shutdown().await;
    assert_eq!((report.failed, report.workspace_outstanding), (0, vec![]));
}

/// What the child leaves when it runs: its own pid, appended, so a second
/// launch or a second write is visible as a longer file.
const MARK: &str = "printf '%s' $$ >> $HOME/obs/marker";

fn marker(f: &Fixture) -> Option<String> {
    std::fs::read_to_string(f.path().join("obs/marker")).ok()
}

#[tokio::test]
async fn an_early_exit_settles_once_with_one_marker_and_no_residue() {
    let f = Fixture::new().await;
    f.seed(WorkspaceMode::Worktree, &format!("{MARK}; exit 7"))
        .await;
    let completion = finished(f.dispatch("early").await).await;
    assert!(!completion.blocked(), "{completion:?}");
    let run = f.run("run_0000001").await.unwrap();
    assert_eq!(run.status, RunStatus::Failed);
    assert_eq!(marker(&f), Some(run.pid.unwrap().to_string()));
    assert!(f.run("run_0000002").await.is_none());
    assert_eq!(f.leases().await, 0);
    assert_eq!(f.agent(AGENT).await.current_task, None);
    assert!(f.runtime.inner.work.is_idle());
    let again = finished(f.dispatch("early").await).await;
    assert!(again.replayed(), "{again:?}");
    assert_eq!(
        marker(&f),
        Some(run.pid.unwrap().to_string()),
        "replay never relaunches"
    );
    let report = f.runtime.shutdown().await;
    assert_eq!((report.failed, report.workspace_outstanding), (0, vec![]));
}

/// Every file below `dir`, by relative name and bytes; links are named only.
fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut all = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            let name = entry
                .path()
                .strip_prefix(dir)
                .unwrap()
                .display()
                .to_string();
            if kind.is_dir() {
                all.push((name, Vec::new()));
                pending.push(entry.path());
            } else if kind.is_file() {
                all.push((name, std::fs::read(entry.path()).unwrap()));
            } else {
                all.push((name, b"<link>".to_vec()));
            }
        }
    }
    all.sort();
    all
}

fn branch_head(project: &Path) -> String {
    String::from_utf8(git_output(project, &["rev-parse", "main"]).stdout).unwrap()
}

/// The agent swaps its own directory name for something else, with a link or a
/// decoy directory aimed at a repository outside the workspaces. Finishing
/// must never operate through that name, and the outside stays byte-identical.
#[tokio::test]
async fn a_replaced_workspace_name_never_reaches_the_outside_canary() {
    let replacements = [
        (
            "link",
            "/bin/ln -s \"$HOME/outside\" \"$W\"",
            "symbolic link refused",
        ),
        (
            "decoy",
            "/bin/mkdir \"$W\"; printf 'gitdir: %s\\n' \"$HOME/outside/.git\" > \"$W/.git\"",
            "directory entry identity changed",
        ),
    ];
    for mode in [WorkspaceMode::Worktree, WorkspaceMode::Isolated] {
        for (kind, replace, refusal) in replacements {
            let label = format!("{mode}/{kind}");
            let f = Fixture::new().await;
            let outside = f.path().join("outside");
            std::fs::create_dir(&outside).unwrap();
            git(&outside, &["init", "-b", "main"]);
            std::fs::write(outside.join("keep"), b"outside-canary").unwrap();
            f.seed(
                mode,
                &format!(
                    "{MARK}; W=$(pwd -P); P=${{W%/*}}; cd \"$P\"; /bin/mv \"$W\" \"$P/moved-away\"; \
                     {replace}; printf y > \"$HOME/obs/replaced\""
                ),
            )
            .await;
            let before = (snapshot(&outside), f.outside());
            let main_before = branch_head(f.path());
            let completion = finished(f.dispatch("replaced").await).await;
            assert!(
                f.path().join("obs/replaced").exists(),
                "{label}: the agent really replaced its workspace name"
            );
            assert_eq!(
                (snapshot(&outside), f.outside()),
                before,
                "{label}: nothing outside changed ({completion:?})"
            );
            assert_eq!(
                branch_head(f.path()),
                main_before,
                "{label}: the branch never moved"
            );
            assert_eq!(
                refused_replaced(&settled(&completion)),
                Some(refusal),
                "{label}: the finish refuses the replaced name instead of following it: {completion:?}"
            );
            // The finish is part of the typed refusal: the same failure with
            // any other disposition, or a refusal with another primary, is a
            // different outcome.
            let Settled::Failed(Failure::Completion {
                primary, cleanup, ..
            }) = settled(&completion)
            else {
                panic!("{label}: {completion:?}");
            };
            for other in [
                Finish::Closed,
                Finish::RestoreClosed,
                Finish::CounterExhausted,
                Finish::RecoveryRequired,
                Finish::NotSupervisor,
            ] {
                let wrong = Settled::Failed(Failure::Completion {
                    primary: primary.clone(),
                    finish: other,
                    cleanup: cleanup.clone(),
                });
                assert!(expect(&completion, &wrong).is_err(), "{label}: {other:?}");
            }
            let wrong = Settled::Failed(Failure::Completion {
                primary: Box::new(Failure::Stopped),
                finish: Finish::Committed,
                cleanup,
            });
            assert!(expect(&completion, &wrong).is_err(), "{label}");
            let task = f.task(TASK).await;
            assert_ne!(task.status, TaskStatus::Done, "{label}: {task:?}");
            let workspaces = f.path().join(".orchestry/workspaces");
            assert!(
                workspaces.join("moved-away").is_dir(),
                "{label}: the agent's original directory stayed where it moved it"
            );
            let report = f.runtime.shutdown().await;
            assert!(report.workspace_outstanding.is_empty(), "{label}");
        }
    }
}

#[tokio::test]
async fn shutdown_reaps_a_running_child_before_reporting_and_refuses_new_admission() {
    let f = Fixture::new().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, &format!("trap '' TERM; {HOLD}"))
        .await;
    let job = f.dispatch("shutdown").await;
    appeared(&f.path().join("obs/ready")).await;
    let identity = recorded(&f.run("run_0000001").await.unwrap());
    assert!(observer.alive(&identity));
    let report = tokio::time::timeout(WAIT, f.runtime.shutdown())
        .await
        .unwrap();
    assert!(report.workspace_outstanding.is_empty(), "{report:?}");
    assert!(
        !observer.alive(&identity),
        "the report is only delivered once the child is gone"
    );
    assert!(f.runtime.inner.work.is_idle());
    assert_eq!(
        settled(&finished(job).await),
        Settled::Finished(Finish::Committed)
    );
    let after = f
        .runtime
        .dispatch(f.request(TASK, AGENT, "after-shutdown"))
        .await
        .err()
        .expect("a stopped owner admits nothing");
    assert_eq!(refused(&after), Failure::Stopped);
    assert_eq!(f.leases().await, 0);
    let data = f.path().join("data");
    drop(f.runtime);
    reacquire(&data).await;
}

/// The workspace refusal a failed completion carries as its primary cause, from
/// its typed shape: a completion that failed after its finish was committed,
/// naming the replaced entry. Anything else is `None`.
fn refused_replaced(settled: &Settled) -> Option<&str> {
    match settled {
        Settled::Failed(Failure::Completion {
            primary,
            finish: Finish::Committed,
            cleanup: None,
        }) => match primary.as_ref() {
            Failure::Process(typed::Core::DomainWorkspace(message)) => {
                REPLACED.iter().find(|r| message.contains(**r)).copied()
            }
            _ => None,
        },
        _ => None,
    }
}

const REPLACED: [&str; 2] = ["symbolic link refused", "directory entry identity changed"];

const COMMIT: &str = "printf x > feature; /usr/bin/git add feature; \
    /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid \
    commit -m agent >/dev/null";

/// A finished checkout lands only when the owner's stored pre-approval is on
/// and the agent's own policy is automatic. Anything less waits in review with
/// its checkout; landing merges the branch and releases checkout and claim.
#[tokio::test]
async fn only_stored_preapproval_with_an_automatic_agent_lands_a_checkout_and_releases_its_claim() {
    use orch_domain::ApprovalPolicy;
    for (stored, policy, lands) in [
        (false, ApprovalPolicy::Auto, false),
        (true, ApprovalPolicy::Manual, false),
        (true, ApprovalPolicy::Suggest, false),
        (true, ApprovalPolicy::Auto, true),
    ] {
        let f = Fixture::new().await;
        if stored {
            f.runtime
                .inner
                .storage
                .transaction(caller(), Lane::Entities, |u| {
                    u.create(Entity::Config(orch_core::store::ConfigEntry {
                        key: "preapproval".into(),
                        value: "true".into(),
                    }))?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        f.seed(WorkspaceMode::Worktree, COMMIT).await;
        f.runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let row = u.get(EntityKind::Agent, AGENT)?.unwrap();
                let mut entity = row.entity;
                if let Entity::Agent(agent) = &mut entity {
                    agent.config.approval_policy = Some(policy);
                }
                u.update(entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let head = branch_head(f.path());
        let completion = finished(f.dispatch("land").await).await;
        let label = format!("stored={stored} policy={policy:?}");
        assert!(!completion.failed(), "{label}: {completion:?}");
        let task = f.task(TASK).await;
        assert_eq!(
            (
                task.status,
                branch_head(f.path()) != head,
                f.workspace().exists(),
                f.path().join("feature").exists(),
            ),
            if lands {
                (TaskStatus::Done, true, false, true)
            } else {
                (TaskStatus::Review, false, true, false)
            },
            "{label}"
        );
        assert_eq!(f.leases().await, 0);
        assert_eq!(f.agent(AGENT).await.current_task, None);
        let report = f.runtime.shutdown().await;
        assert_eq!((report.failed, report.workspace_outstanding), (0, vec![]));
    }
}

/// One start held at the writer: its helper, the held write and what the
/// controller saw of it.
struct Held {
    helper: ProcessIdentity,
    read: ReadAck,
    seen: Seen,
}

/// Drives one dispatch to the point where its helper exists and the held write
/// of `phase` is the writer's current job: the receipt before it commits, or
/// the release check after it has. The script is armed for that one helper.
async fn hold_start(
    f: &Fixture,
    hooks: &mut Hooks,
    observer: &Observer,
    key: &str,
    phase: Phase,
) -> (NativeJob, Held) {
    let job = f.dispatch(key).await;
    let hold = hooks.helper().await;
    let helper = hold.identity.clone();
    assert!(
        observer.alive(&helper),
        "the announced helper is a live process of that identity"
    );
    hooks.script.arm(&helper);
    hold.proceed();
    let mut read = hooks.writer_read().await;
    if phase == Phase::AfterCommitBeforeRelease {
        // The receipt itself is first; this controller lets it commit and
        // takes the next held write, which is the release check.
        let first = Seen::look(f, observer, &helper, &read).await;
        witness(Phase::BeforeReceiptCommit, &first).expect("the receipt came first");
        read.pass()
            .expect("the receipt hold is still the controller's");
        read = hooks.writer_read().await;
    }
    let seen = Seen::look(f, observer, &helper, &read).await;
    (job, Held { helper, read, seen })
}

/// Both acknowledgements are bound to the one helper the owner launched, and
/// the start goes on only when the controller lets it.
#[tokio::test]
async fn both_phase_acknowledgements_bind_the_original_helper_and_release_waits_for_the_controller()
{
    let (f, mut hooks) = Fixture::hooked().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let job = f.dispatch("phases").await;

    // The helper exists, and nothing of the start has reached the writer.
    let hold = hooks.helper().await;
    let helper = hold.identity.clone();
    assert!(observer.alive(&helper));
    assert_eq!(marker(&f), None);
    let claimed = f.run("run_0000001").await.unwrap();
    assert_eq!(
        (claimed.status, claimed.pid, claimed.process_start),
        (RunStatus::Preparing, None, None)
    );
    hooks.script.arm(&helper);
    hold.proceed();

    // Before the receipt commits: the receipt is the writer's own job, held,
    // armed for that helper.
    let receipt = hooks.writer_read().await;
    let seen = Seen::look(&f, &observer, &helper, &receipt).await;
    witness(Phase::BeforeReceiptCommit, &seen).unwrap();
    assert_eq!(
        (receipt.write, receipt.helper.clone()),
        (Write::Receipt, helper.clone())
    );
    receipt.pass().unwrap();

    // After the commit and before the release: the check that must precede
    // the release is the writer's job, held, the very next write of that
    // helper, and the committed receipt names the helper that was announced.
    let check = hooks.writer_read().await;
    assert_eq!(
        (check.write, check.helper.clone()),
        (Write::ReleaseCheck, helper.clone())
    );
    let seen = Seen::look(&f, &observer, &helper, &check).await;
    witness(Phase::AfterCommitBeforeRelease, &seen).unwrap();
    assert_eq!(
        (seen.run_pid, seen.run_start.as_deref()),
        (Some(helper.pid), Some(helper.start.as_str()))
    );
    assert_eq!(marker(&f), None, "the agent waits for the release");
    check.pass().unwrap();
    hooks.script.disarm();

    // Only now can the agent run, once, as that helper.
    let completion = finished(job).await;
    assert_eq!(
        settled(&completion),
        Settled::Finished(Finish::Committed),
        "{completion:?}"
    );
    assert_eq!(marker(&f), Some(helper.pid.to_string()));
    assert!(f.run("run_0000002").await.is_none());
    let report = f.runtime.shutdown().await;
    assert_eq!((report.completed, report.failed), (1, 0));
}

/// A refused receipt and a refused release check are different refusals of
/// different writer requests; each aborts the original helper, which never ran
/// the agent. The release check retains its typed refusal. The failed run
/// records the exact refusal of the receipt.
#[tokio::test]
async fn each_writer_request_of_the_start_is_refused_by_type_and_the_original_helper_never_runs() {
    for phase in [Phase::BeforeReceiptCommit, Phase::AfterCommitBeforeRelease] {
        let (f, mut hooks) = Fixture::hooked().await;
        let observer = Observer::of(f.path());
        f.seed(WorkspaceMode::Worktree, MARK).await;
        let (job, held) = hold_start(&f, &mut hooks, &observer, "refused", phase).await;
        witness(phase, &held.seen).unwrap();
        // The controller refuses this write: the guard latches the stop and
        // the writer's step is refused.
        hooks.script.disarm();
        held.read.stop().unwrap();
        let completion = finished(job).await;
        match phase {
            Phase::BeforeReceiptCommit => assert_receipt_refusal(&f, &completion).await,
            Phase::AfterCommitBeforeRelease => expect(&completion, &release_stopped()).unwrap(),
        }
        assert!(
            !observer.alive(&held.helper),
            "{phase:?}: the refused start aborted the original helper"
        );
        assert_eq!(marker(&f), None, "{phase:?}: the agent never ran");
        let run = f.run("run_0000001").await.unwrap();
        if phase == Phase::AfterCommitBeforeRelease {
            // The committed row and its lease stay for restart recovery.
            assert_eq!(recorded(&run), held.helper);
            assert_eq!((run.status, f.leases().await), (RunStatus::Running, 1));
        }
        assert!(f.run("run_0000002").await.is_none());
        f.runtime.shutdown().await;
    }
}

/// A helper that is gone before its start looks at it is refused by identity,
/// at the start's own observation and before any write. Which of the two
/// identity refusals answers is a race between two observers; neither is a
/// phase, and the failed run's error is what records the one that did.
#[tokio::test]
async fn a_helper_that_vanishes_before_the_receipt_is_refused_by_identity_before_any_write() {
    let (f, mut hooks) = Fixture::hooked().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let job = f.dispatch("vanish").await;
    let hold = hooks.helper().await;
    let helper = hold.identity.clone();
    assert!(observer.alive(&helper));
    // The owner's own control stops its held helper by identity, and answers
    // when the helper is confirmed gone: the stop is not a PID signal.
    assert_eq!(
        hold.stop_helper().await.unwrap(),
        orch_core::process::IdentifiedStop::Stopped
    );
    observer.gone(&helper).await;
    hooks.script.arm(&helper);
    hold.proceed();
    let completion = finished(job).await;
    hooks.script.disarm();
    // Two identity refusals, both before any write: the start's own
    // observation finds the identity absent (the stale-epoch shape), or the
    // supervisor, having reaped the stopped helper first, no longer owns it.
    // Either is settled by its finish (E753 O-1).
    expect(&completion, &receipt_stopped()).unwrap();
    let run = f.run("run_0000001").await.unwrap();
    assert_eq!(run.status, RunStatus::Failed);
    assert!(
        run.error.as_deref().is_some_and(|error| {
            error.ends_with("stale lease lineage or epoch")
                || error.ends_with("held child is not owned")
        }),
        "{run:?}"
    );
    assert!(
        hooks.reads.try_recv().is_err(),
        "the refusal came before the receipt reached the writer"
    );
    assert_eq!(marker(&f), None);
    assert_eq!(f.leases().await, 0);
    f.runtime.shutdown().await;
}

/// The controls: the judgement refuses a phase that was missed, a write that
/// is not the phase's, an acknowledgement of another helper, a hold that ran
/// out, a helper the run does not name and a refusal of another kind, each
/// shown on the real observations of real starts, one defect at a time.
#[tokio::test]
async fn controls_reject_a_missed_phase_a_wrong_helper_and_a_wrong_refusal() {
    // Real observations at both phases of one start, and of another start.
    let mut at = Vec::new();
    for key in ["first", "second"] {
        let (f, mut hooks) = Fixture::hooked().await;
        let observer = Observer::of(f.path());
        f.seed(WorkspaceMode::Worktree, MARK).await;
        let job = f.dispatch(key).await;
        let hold = hooks.helper().await;
        let helper = hold.identity.clone();
        hooks.script.arm(&helper);
        hold.proceed();
        let receipt = hooks.writer_read().await;
        let before = Seen::look(&f, &observer, &helper, &receipt).await;
        receipt.pass().unwrap();
        let check = hooks.writer_read().await;
        let after = Seen::look(&f, &observer, &helper, &check).await;
        witness(Phase::BeforeReceiptCommit, &before).unwrap();
        witness(Phase::AfterCommitBeforeRelease, &after).unwrap();
        check.pass().unwrap();
        hooks.script.disarm();
        finished(job).await;
        f.runtime.shutdown().await;
        at.push((before, after));
    }
    let [(first_before, first_after), (second_before, second_after)] = &at[..] else {
        unreachable!()
    };

    // A missed phase: each phase judged against the other's observation. The
    // held write's tag is made right so that it is the row that refuses.
    let mut stale = first_before.clone();
    stale.ack_write = Write::ReleaseCheck;
    let missed = witness(Phase::AfterCommitBeforeRelease, &stale).unwrap_err();
    assert!(missed.contains("not committed"), "{missed}");
    let mut late = first_after.clone();
    late.ack_write = Write::Receipt;
    let missed = witness(Phase::BeforeReceiptCommit, &late).unwrap_err();
    assert!(missed.contains("already committed"), "{missed}");
    // And by the write alone: the other phase's whole observation.
    let missed = witness(Phase::AfterCommitBeforeRelease, first_before).unwrap_err();
    assert!(
        missed.contains("not the AfterCommitBeforeRelease write"),
        "{missed}"
    );
    let missed = witness(Phase::BeforeReceiptCommit, first_after).unwrap_err();
    assert!(
        missed.contains("not the BeforeReceiptCommit write"),
        "{missed}"
    );
    // A write beyond the second is no phase of the start.
    let mut beyond = first_after.clone();
    beyond.ack_write = Write::Unexpected(2);
    assert!(witness(Phase::AfterCommitBeforeRelease, &beyond).is_err());

    // A wrong helper, twice over: the held write armed for another helper, and
    // a committed receipt that names another process than the one judged.
    assert_ne!(first_after.helper, second_after.helper);
    let mut armed_elsewhere = first_after.clone();
    armed_elsewhere.ack_helper = second_after.helper.clone();
    let named = witness(Phase::AfterCommitBeforeRelease, &armed_elsewhere).unwrap_err();
    assert!(named.contains("another helper"), "{named}");
    let mut wrong = first_after.clone();
    wrong.helper = second_after.helper.clone();
    wrong.ack_helper = second_after.helper.clone();
    let named = witness(Phase::AfterCommitBeforeRelease, &wrong).unwrap_err();
    assert!(named.contains("another process"), "{named}");
    // A hold that ran out during the look is no witness.
    let mut lapsed = second_before.clone();
    lapsed.held_through = false;
    let lapsed = witness(Phase::BeforeReceiptCommit, &lapsed).unwrap_err();
    assert!(lapsed.contains("ran out"), "{lapsed}");
    // A read that was not the writer's.
    let mut elsewhere = second_before.clone();
    elsewhere.on_writer = false;
    assert!(witness(Phase::BeforeReceiptCommit, &elsewhere).is_err());
    // A helper that has ended is no witness either.
    let gone = witness(
        Phase::BeforeReceiptCommit,
        &Seen {
            helper_alive: false,
            ..second_before.clone()
        },
    )
    .unwrap_err();
    assert!(gone.contains("not alive"), "{gone}");
    // An agent that already ran is no witness of a held start.
    let ran = witness(
        Phase::BeforeReceiptCommit,
        &Seen {
            marker: Some("1".into()),
            ..second_before.clone()
        },
    )
    .unwrap_err();
    assert!(ran.contains("already ran"), "{ran}");

    // A wrong refusal: a cancellation at the same held write is not the
    // refusal of that write.
    let (f, mut hooks) = Fixture::hooked().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let (job, held) = hold_start(
        &f,
        &mut hooks,
        &observer,
        "cancelled",
        Phase::BeforeReceiptCommit,
    )
    .await;
    assert!(f.runtime.cancel(TASK).await);
    hooks.script.disarm();
    held.read.pass().unwrap();
    let completion = finished(job).await;
    // A cancellation settles as a cancelled job, a different typed outcome
    // from the typed refusal of the write it was held at.
    expect(&completion, &Settled::Cancelled).unwrap();
    assert!(
        expect(&completion, &receipt_stopped()).is_err(),
        "a cancellation is not the refusal of the receipt write"
    );
    // Every typed position matters: the right phase with another cause, and
    // another phase with the right cause, are other refusals than a start's
    // own cancellation, and other outcomes are none.
    for wrong in [
        refused_after_claim(Reached::CommitUnknown, Start::Store(Store::StaleEpoch)),
        refused_after_claim(Reached::Preparing, Start::Cancelled),
        refused_after_claim(Reached::CommitUnknown, Start::Cancelled),
        Settled::Finished(Finish::Committed),
        Settled::Failed(Failure::Start(Start::Cancelled)),
        Settled::Failed(Failure::Stopped),
    ] {
        assert!(expect(&completion, &wrong).is_err(), "{wrong:?}");
    }
    f.runtime.shutdown().await;

    // A request key conflict is not an admission refused as stopped, nor is a
    // stopped owner a key conflict: the two are different typed failures.
    let f = Fixture::new().await;
    f.seed_task("tsk_key0001", "key-agent-1", WorkspaceMode::Worktree, MARK)
        .await;
    f.seed_task("tsk_key0002", "key-agent-2", WorkspaceMode::Worktree, MARK)
        .await;
    let job = f
        .runtime
        .dispatch(f.request("tsk_key0001", "key-agent-1", "same-key"))
        .await
        .unwrap();
    finished(job).await;
    let conflict = f
        .runtime
        .dispatch(f.request("tsk_key0002", "key-agent-2", "same-key"))
        .await
        .err()
        .expect("a different body under a used key is refused");
    assert_eq!(refused(&conflict), key_conflict());
    assert_ne!(refused(&conflict), Failure::Stopped);
    f.runtime.shutdown().await;
    let stopped = f
        .runtime
        .dispatch(f.request("tsk_key0002", "key-agent-2", "after"))
        .await
        .err()
        .expect("a stopped owner admits nothing");
    assert_eq!(refused(&stopped), Failure::Stopped);
    assert_ne!(refused(&stopped), key_conflict());
}

/// A hold that ran out fails closed and cannot be acted on: the write is
/// refused, the controller's later pass or stop is refused as expired, no look
/// beside it counts as a witness, and the original helper never runs.
#[tokio::test]
async fn an_expired_hold_fails_closed_and_cannot_be_looked_at_or_acted_on() {
    let (f, mut hooks) = Fixture::hooked_for(Some(Duration::from_millis(150))).await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let job = f.dispatch("expired").await;
    let hold = hooks.helper().await;
    let helper = hold.identity.clone();
    hooks.script.arm(&helper);
    hold.proceed();
    let read = hooks.writer_read().await;
    // The controller is late: the hold is over before it looks or acts.
    let completion = finished(job).await;
    assert_eq!(read.held(), Err(Expired));
    let seen = Seen::look(&f, &observer, &helper, &read).await;
    assert!(!seen.held_through);
    let refused = witness(Phase::BeforeReceiptCommit, &seen).unwrap_err();
    assert!(refused.contains("ran out"), "{refused}");
    assert_eq!(read.pass(), Err(Expired));
    // The write itself was refused, as a stop is, and nothing launched.
    assert_receipt_refusal(&f, &completion).await;
    assert!(!observer.alive(&helper));
    assert_eq!(marker(&f), None);
    f.runtime.shutdown().await;
}

/// A controller that drops its acknowledgement without answering has gone:
/// the write fails closed at once, rather than at the end of its bound, and
/// the original helper never runs.
#[tokio::test]
async fn a_dropped_acknowledgement_fails_the_held_write_closed() {
    let (f, mut hooks) = Fixture::hooked().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let (job, held) = hold_start(
        &f,
        &mut hooks,
        &observer,
        "dropped",
        Phase::BeforeReceiptCommit,
    )
    .await;
    let (helper, decision) = (held.helper.clone(), held.read.decision.clone());
    drop(held);
    assert_eq!(*decision.lock(), Verdict::Expired);
    hooks.script.disarm();
    let completion = finished(job).await;
    assert_receipt_refusal(&f, &completion).await;
    assert!(!observer.alive(&helper));
    assert_eq!(marker(&f), None);
    f.runtime.shutdown().await;
}

/// The controller's receiver is closed after the writer was armed for the
/// helper and before the write is published to it, at each of the start's two
/// writes. A write that cannot be announced is a write nobody can decide: the
/// writer refuses it at once, as for a hold that ran out, and the original
/// helper never runs. (A receiver that closes after the delivery is the
/// dropped acknowledgement above, a different path.)
#[tokio::test]
async fn a_receiver_closed_before_publication_makes_the_writer_refuse_at_both_writes() {
    for phase in [Phase::BeforeReceiptCommit, Phase::AfterCommitBeforeRelease] {
        let (f, mut hooks) = Fixture::hooked().await;
        let observer = Observer::of(f.path());
        f.seed(WorkspaceMode::Worktree, MARK).await;
        let job = f.dispatch("closed").await;
        let hold = hooks.helper().await;
        let helper = hold.identity.clone();
        hooks.script.arm(&helper);
        match phase {
            Phase::BeforeReceiptCommit => {
                // Armed, and closed before the helper is let go to its receipt.
                hooks.reads.close();
                hold.proceed();
            }
            Phase::AfterCommitBeforeRelease => {
                hold.proceed();
                let receipt = hooks.writer_read().await;
                assert_eq!(receipt.write, Write::Receipt);
                // The receipt's own hold was delivered; the next write is not.
                hooks.reads.close();
                receipt.pass().expect("the receipt hold is still open");
            }
        }
        let completion = finished(job).await;
        match phase {
            Phase::BeforeReceiptCommit => assert_receipt_refusal(&f, &completion).await,
            Phase::AfterCommitBeforeRelease => expect(&completion, &release_stopped()).unwrap(),
        }
        assert!(
            !observer.alive(&helper),
            "{phase:?}: the helper was aborted"
        );
        assert_eq!(marker(&f), None, "{phase:?}: the agent never ran");
        f.runtime.shutdown().await;
    }
}

/// The interval between a hold's own timeout and the expiry being recorded,
/// forced with the writer held still on each side of the decision, at each of
/// the start's two writes. The controller's action and the expiry are one
/// decision: an action that arrives after the timeout is refused as expired
/// and the write is refused with it; an action accepted while the hold was
/// open is honoured by a writer that only reaches its wait after the deadline.
#[tokio::test]
async fn the_timeout_before_expiry_is_recorded_is_one_decision_at_both_writes() {
    /// Long enough for the controller to act at once, short enough to outlast.
    const BOUND: Duration = Duration::from_millis(1500);
    for phase in [Phase::BeforeReceiptCommit, Phase::AfterCommitBeforeRelease] {
        let write = phase.write();

        // After the timeout, before the expiry is recorded: refused as expired,
        // whether the controller acts at once or looks at the hold first.
        for looked_first in [false, true] {
            let (f, mut hooks) = Fixture::hooked().await;
            let observer = Observer::of(f.path());
            f.seed(WorkspaceMode::Worktree, MARK).await;
            hooks.script.expire(write, Duration::from_millis(250));
            let gate = hooks.script.gate(write, Point::AfterTimeout);
            let job = f.dispatch("late").await;
            let hold = hooks.helper().await;
            let helper = hold.identity.clone();
            hooks.script.arm(&helper);
            hold.proceed();
            let mut read = hooks.writer_read().await;
            if phase == Phase::AfterCommitBeforeRelease {
                read.pass()
                    .expect("the receipt hold is still the controller's");
                read = hooks.writer_read().await;
            }
            gate.reached().await;
            // The writer's own timeout has fired and it has recorded nothing.
            assert_eq!(read.write, write);
            if looked_first {
                assert_eq!(read.held(), Err(Expired), "{phase:?}: a late look");
            }
            assert_eq!(read.pass(), Err(Expired), "{phase:?}: a late action");
            gate.release();
            hooks.script.disarm();
            let completion = finished(job).await;
            match phase {
                Phase::BeforeReceiptCommit => assert_receipt_refusal(&f, &completion).await,
                Phase::AfterCommitBeforeRelease => expect(&completion, &release_stopped()).unwrap(),
            }
            assert!(
                !observer.alive(&helper),
                "{phase:?}: the helper was aborted"
            );
            assert_eq!(marker(&f), None, "{phase:?}: the agent never ran");
            f.runtime.shutdown().await;
        }

        // Accepted while the hold was open, the writer arriving after the
        // deadline: honoured, and the start goes on as that helper.
        let (f, mut hooks) = Fixture::hooked().await;
        let observer = Observer::of(f.path());
        f.seed(WorkspaceMode::Worktree, MARK).await;
        hooks.script.expire(write, BOUND);
        let gate = hooks.script.gate(write, Point::BeforeWait);
        let job = f.dispatch("early").await;
        let hold = hooks.helper().await;
        let helper = hold.identity.clone();
        assert!(observer.alive(&helper));
        hooks.script.arm(&helper);
        hold.proceed();
        let mut read = hooks.writer_read().await;
        if phase == Phase::AfterCommitBeforeRelease {
            read.pass()
                .expect("the receipt hold is still the controller's");
            read = hooks.writer_read().await;
        }
        gate.reached().await;
        assert_eq!(read.write, write);
        let decision = read.decision.clone();
        assert_eq!(read.pass(), Ok(()), "{phase:?}: an early action");
        // Let the deadline pass with the writer still outside its wait.
        tokio::time::sleep(BOUND + Duration::from_millis(200)).await;
        assert_eq!(*decision.lock(), Verdict::Answered(true));
        hooks.script.disarm();
        gate.release();
        let completion = finished(job).await;
        assert_eq!(
            settled(&completion),
            Settled::Finished(Finish::Committed),
            "{phase:?}: {completion:?}"
        );
        assert_eq!(marker(&f), Some(helper.pid.to_string()), "{phase:?}");
        f.runtime.shutdown().await;
    }
}

/// The stored intent, task or agent differs from what the receipt was written
/// against, one at a time, from the moment the helper is held until its
/// receipt is the writer's job: the receipt is refused, nothing of it commits,
/// and the original helper is aborted unreleased. (The writer is the one task
/// that writes; while it holds the receipt the controller cannot write, so the
/// change is made before the receipt reaches it.)
#[tokio::test]
async fn a_changed_intent_task_or_agent_refuses_the_held_receipt_one_field_at_a_time() {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Changed {
        Nothing,
        Intent,
        Task,
        Agent,
    }
    for changed in [
        Changed::Nothing,
        Changed::Intent,
        Changed::Task,
        Changed::Agent,
    ] {
        let (f, mut hooks) = Fixture::hooked().await;
        let observer = Observer::of(f.path());
        f.seed(WorkspaceMode::Worktree, MARK).await;
        let job = f.dispatch("mismatch").await;
        // The helper is held and nothing of the start has reached the writer,
        // which is free: the controller changes the stored row now, as the one
        // writer, and the receipt is then written against a changed store.
        let hold = hooks.helper().await;
        let helper = hold.identity.clone();
        let before = f.fields().await;
        f.runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                match changed {
                    Changed::Nothing => {}
                    Changed::Intent => {
                        let intent = u.get_intent(1)?.expect("the start's own process intent");
                        assert!(intent.done_at.is_none());
                        u.finish_intent(intent.id, intent.created_at)?;
                    }
                    Changed::Task => {
                        let row = u.get(EntityKind::Task, TASK)?.unwrap();
                        let mut entity = row.entity;
                        if let Entity::Task(task) = &mut entity {
                            task.description = format!("{} (edited)", task.description);
                        }
                        u.update(entity, row.revision)?;
                    }
                    Changed::Agent => {
                        let row = u.get(EntityKind::Agent, AGENT)?.unwrap();
                        let mut entity = row.entity;
                        if let Entity::Agent(agent) = &mut entity {
                            agent.config.model = Some("edited".into());
                        }
                        u.update(entity, row.revision)?;
                    }
                }
                Ok(())
            })
            .await
            .unwrap();
        let during = f.fields().await;
        assert_eq!(
            [
                before.intent != during.intent,
                before.task != during.task,
                before.agent != during.agent,
            ],
            match changed {
                Changed::Nothing => [false, false, false],
                Changed::Intent => [true, false, false],
                Changed::Task => [false, true, false],
                Changed::Agent => [false, false, true],
            },
            "{changed:?}: exactly one stored field differs"
        );
        hooks.script.arm(&helper);
        hold.proceed();
        let receipt = hooks.writer_read().await;
        let seen = Seen::look(&f, &observer, &helper, &receipt).await;
        witness(Phase::BeforeReceiptCommit, &seen).unwrap();
        receipt.pass().unwrap();
        if changed == Changed::Nothing {
            let check = hooks.writer_read().await;
            check.pass().unwrap();
        }
        hooks.script.disarm();
        let completion = finished(job).await;
        let run = f.run("run_0000001").await.unwrap();
        if changed == Changed::Nothing {
            assert_eq!(
                settled(&completion),
                Settled::Finished(Finish::Committed),
                "{completion:?}"
            );
            assert_eq!(marker(&f), Some(helper.pid.to_string()));
            assert_eq!(run.status, RunStatus::Succeeded);
        } else {
            // The intent is refused as a replaced fence; a task or an agent as
            // a revision that is no longer the one the claim selected. The
            // refusal is settled by its finish (E753 O-1): the run is Failed
            // with that refusal.
            let cause = match changed {
                Changed::Intent => "stale lease lineage or epoch",
                _ => "stale revision",
            };
            expect(&completion, &receipt_stopped()).unwrap_or_else(|e| panic!("{changed:?}: {e}"));
            assert!(
                run.error
                    .as_deref()
                    .is_some_and(|error| error.contains(cause)),
                "{changed:?}: {run:?}"
            );
            assert!(
                !observer.alive(&helper),
                "{changed:?}: the original helper was aborted"
            );
            assert_eq!(marker(&f), None, "{changed:?}: the agent never ran");
            assert_eq!(
                (run.status, run.pid),
                (RunStatus::Failed, None),
                "{changed:?}: no receipt committed"
            );
            assert!(f.run("run_0000002").await.is_none());
        }
        f.runtime.shutdown().await;
    }
}

/// Where a held start stands when the owner is told to stop.
#[derive(Debug, Clone, Copy)]
enum Boundary {
    /// The helper exists; nothing has been observed, committed or released.
    HelperHeld,
    Receipt(Phase),
}

/// Admission first, shutdown second, forced at each boundary of the start by
/// the controller's own barriers. Shutdown seals admission, stops the helper
/// it finds held and cancels the admitted job: nothing launches, a later
/// request is refused as stopped (never as a conflict), and the drain and the
/// lease table are empty.
#[tokio::test]
async fn shutdown_after_admission_cancels_the_held_start_at_every_boundary_and_launches_nothing() {
    const OTHER: (&str, &str) = ("tsk_wks0002", "wks-agent-2");
    for boundary in [
        Boundary::HelperHeld,
        Boundary::Receipt(Phase::BeforeReceiptCommit),
        Boundary::Receipt(Phase::AfterCommitBeforeRelease),
    ] {
        let (f, mut hooks) = Fixture::hooked().await;
        let observer = Observer::of(f.path());
        f.seed(WorkspaceMode::Worktree, MARK).await;
        f.seed_task(OTHER.0, OTHER.1, WorkspaceMode::Worktree, MARK)
            .await;
        let (job, hold, read, helper) = match boundary {
            Boundary::HelperHeld => {
                let job = f.dispatch("shutdown-held").await;
                let hold = hooks.helper().await;
                let helper = hold.identity.clone();
                (job, Some(hold), None, helper)
            }
            Boundary::Receipt(phase) => {
                let (job, held) =
                    hold_start(&f, &mut hooks, &observer, "shutdown-write", phase).await;
                witness(phase, &held.seen).unwrap();
                (job, None, Some(held.read), held.helper)
            }
        };
        assert!(observer.alive(&helper), "{boundary:?}");
        let work = f.runtime.inner.work.clone();
        let stopping = f.runtime.shutdown();
        let control = async {
            until("shutdown sealed admission", || async { work.is_sealed() }).await;
            // Sealing stops the helper this start holds, before the start has
            // been let go on.
            observer.gone(&helper).await;
            // The controller now lets the admitted start go on.
            hooks.script.disarm();
            if let Some(hold) = hold {
                hold.proceed();
            }
            if let Some(read) = read {
                read.pass().unwrap();
            }
            let completion = finished(job).await;
            // A request for a task that does not exist claims nothing, so it
            // can be sent until the lifecycle answers that it has stopped.
            let mut probes = 0;
            until("the lifecycle closed", || {
                probes += 1;
                let probe = f.request("tsk_none0000", "no-agent", &format!("probe-{probes}"));
                async {
                    match f.runtime.dispatch(probe).await {
                        Ok(job) => {
                            assert_eq!(
                                settled(&finished(job).await),
                                Settled::Blocked("unavailable")
                            );
                            false
                        }
                        Err(error) => {
                            assert_eq!(refused(&error), Failure::Stopped);
                            true
                        }
                    }
                }
            })
            .await;
            let error = f
                .runtime
                .dispatch(f.request(OTHER.0, OTHER.1, "shutdown-second"))
                .await
                .err()
                .expect("a stopped owner admits nothing");
            assert_eq!(refused(&error), Failure::Stopped, "{boundary:?}");
            completion
        };
        let (completion, report) = tokio::join!(control, stopping);
        assert_eq!(settled(&completion), Settled::Cancelled, "{boundary:?}");
        assert_eq!(
            report,
            NativeShutdown {
                completed: 1,
                failed: 0,
                restart_remaining: 0,
                workspace_outstanding: vec![],
            },
            "{boundary:?}"
        );
        assert_eq!(marker(&f), None, "{boundary:?}: nothing launched");
        assert!(!observer.alive(&helper), "{boundary:?}");
        assert!(f.runtime.inner.work.is_idle(), "{boundary:?}");
        assert_eq!(f.leases().await, 0, "{boundary:?}");
        assert_eq!(f.run("run_0000002").await.map(|r| r.id), None);
        assert_eq!(f.task(OTHER.0).await.status, TaskStatus::Todo);
        assert_eq!(f.task(TASK).await.status, TaskStatus::Cancelled);
        let data = f.path().join("data");
        drop(f.runtime);
        reacquire(&data).await;
    }
}

/// Shutdown first, admission second: the owner refuses as stopped, claims
/// nothing and launches nothing, whatever key the request carries.
#[tokio::test]
async fn admission_after_shutdown_is_refused_as_stopped_and_claims_nothing() {
    let f = Fixture::new().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let report = f.runtime.shutdown().await;
    assert_eq!(
        report,
        NativeShutdown {
            completed: 0,
            failed: 0,
            restart_remaining: 0,
            workspace_outstanding: vec![],
        }
    );
    for key in ["after-1", "after-2"] {
        let error = f
            .runtime
            .dispatch(f.request(TASK, AGENT, key))
            .await
            .err()
            .expect("a stopped owner admits nothing");
        assert_eq!(refused(&error), Failure::Stopped, "{key}");
    }
    assert_eq!(marker(&f), None);
    assert_eq!(f.leases().await, 0);
    assert!(f.run("run_0000001").await.is_none());
    assert_eq!(f.task(TASK).await.status, TaskStatus::Todo);
    assert!(f.runtime.inner.work.is_idle());
    let _ = observer;
}

/// Stress only, not the proof of either order: dispatches race an owner's
/// shutdown at several offsets, each under its own request key. Whatever
/// ordering the scheduler picks, a refusal is the stopped refusal and never a
/// key conflict, each launch happens at most once, a refused dispatch never
/// launches, and nothing is left running once the report is delivered.
#[tokio::test]
async fn stress_concurrent_admission_and_shutdown_never_leave_a_child_or_a_second_launch() {
    const N: usize = 6;
    // Offsets are fractions of this host's own dispatch-to-first-output time,
    // so a loaded host sweeps the same interleavings a quiet one does.
    let latency = {
        let f = Fixture::new().await;
        f.seed(WorkspaceMode::Worktree, MARK).await;
        let began = std::time::Instant::now();
        let job = f.dispatch("calibrate").await;
        appeared(&f.path().join("obs/marker")).await;
        let latency = began.elapsed();
        finished(job).await;
        f.runtime.shutdown().await;
        latency
    };
    for tenths in [0u32, 5, 8, 10, 12, 15, 20] {
        let delay_ms = (latency * tenths / 10).as_millis() as u64;
        let f = Fixture::new().await;
        for n in 0..N {
            f.seed_task(
                &format!("tsk_wkc{n:04}"),
                &format!("wkc-agent-{n}"),
                WorkspaceMode::Worktree,
                &format!(
                    "printf '%s\\n' $$ >> $HOME/obs/m{n}; /bin/sleep 0.3; \
                     printf d >> $HOME/obs/d{n}"
                ),
            )
            .await;
        }
        let before = repo_state(f.path());
        assert_eq!(before.branch.as_deref(), Some("refs/heads/main"));
        let mut admitted = Vec::new();
        let mut stopped = Vec::new();
        let dispatches = async {
            for n in 0..N {
                let request = f.request(
                    &format!("tsk_wkc{n:04}"),
                    &format!("wkc-agent-{n}"),
                    &format!("sweep-{tenths}-{n}"),
                );
                match f.runtime.dispatch(request).await {
                    Ok(job) => admitted.push((n, job)),
                    Err(error) => {
                        assert_eq!(
                            refused(&error),
                            Failure::Stopped,
                            "delay {delay_ms}: task {n} was refused for another reason"
                        );
                        stopped.push(n);
                    }
                }
                tokio::task::yield_now().await;
            }
        };
        let stopping = async {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            f.runtime.shutdown().await
        };
        let ((), report) = tokio::join!(dispatches, stopping);
        assert!(
            report.workspace_outstanding.is_empty(),
            "delay {delay_ms}: {report:?}"
        );
        let seen = |n: usize| {
            (
                std::fs::read_to_string(f.path().join(format!("obs/m{n}"))).ok(),
                std::fs::read_to_string(f.path().join(format!("obs/d{n}"))).ok(),
            )
        };
        for (n, job) in admitted {
            let completion = tokio::time::timeout(WAIT, job.wait())
                .await
                .expect("an admitted job settles")
                .expect("the lifecycle answers");
            // Exactly the typed shapes a shutdown can give an admitted job, in
            // a repository that is unchanged and fit.
            assert!(
                sweep_accepts(&settled(&completion), &before, &repo_state(f.path())),
                "delay {delay_ms}: task {n}: {:?} in {before:?} then {:?}",
                settled(&completion),
                repo_state(f.path())
            );
            let (started, _) = seen(n);
            assert!(
                started
                    .as_deref()
                    // A launch the shutdown killed between opening the file and
                    // writing its pid leaves it empty: one launch at most.
                    .is_none_or(|pids| pids.lines().count() <= 1),
                "delay {delay_ms}: task {n} launched more than once: {started:?}"
            );
        }
        for n in stopped {
            assert_eq!(
                seen(n),
                (None, None),
                "delay {delay_ms}: a refused dispatch never launches"
            );
        }
        let settled: Vec<_> = (0..N).map(seen).collect();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            (0..N).map(seen).collect::<Vec<_>>(),
            settled,
            "delay {delay_ms}: nothing runs after the report"
        );
        assert!(f.runtime.inner.work.is_idle(), "delay {delay_ms}");
        assert_eq!(f.leases().await, 0, "delay {delay_ms}");
    }
}

/// What a job admitted before the owner's shutdown may end as, judged by its
/// typed shape alone: the outer variant, the phase and both cleanup slots,
/// compared as values. A start the shutdown cancelled is the cancellation of
/// its own start in the phase it had reached, with nothing left uncleaned; one
/// whose workspace fill the shutdown cut is a workspace refusal before the
/// launch, with nothing left uncleaned; one already running when the custody
/// sealed fails its own project mutation as a workspace refusal with its
/// finish committed. Anything else, a request key conflict, a refusal of
/// another kind, a phase that is not that cut's, a cleanup that failed or a
/// finish of another disposition, is none of these. No message is read: a
/// workspace refusal reaches this boundary as one string, so the typed shape
/// cannot tell the shutdown's refusal from an unrelated preflight refusal.
/// [`sweep_accepts`] rules the latter out by the repository's own state.
fn shutdown_outcome(settled: &Settled) -> bool {
    fn cut_start(start: &Start) -> bool {
        match start {
            Start::AfterClaim {
                phase,
                cause,
                cleanup: None,
                delivery_cleanup: None,
            } => match cause.as_ref() {
                Start::Cancelled => matches!(phase, Reached::Preparing | Reached::RunningConfirmed),
                Start::Process(typed::Core::DomainWorkspace(_)) => *phase == Reached::Preparing,
                _ => false,
            },
            // Cancelled while the start's retry diagnostics were being read.
            Start::Diagnostics(typed::Diagnostics::Cancelled) => true,
            _ => false,
        }
    }
    match settled {
        Settled::Finished(Finish::Committed) | Settled::Cancelled => true,
        Settled::Failed(Failure::Start(start)) => cut_start(start),
        Settled::Failed(Failure::Completion {
            primary,
            finish: Finish::Committed,
            cleanup: None,
        }) => matches!(
            primary.as_ref(),
            Failure::Process(typed::Core::DomainWorkspace(_))
        ),
        _ => false,
    }
}

/// What a workspace preflight reads of the repository, from Git itself.
#[derive(Debug, PartialEq, Eq)]
struct Repo {
    branch: Option<String>,
    head: Option<String>,
}

fn repo_state(project: &Path) -> Repo {
    let read = |args: &[&str]| {
        let output = git_output(project, args);
        output
            .status
            .success()
            .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
    };
    Repo {
        branch: read(&["symbolic-ref", "-q", "HEAD"]),
        head: read(&["rev-parse", "--verify", "HEAD"]),
    }
}

/// The verdict on one job of the sweep: a typed shutdown shape, in a
/// repository whose branch and head are exactly what they were before, so that
/// a workspace refusal in it cannot be the refusal of a repository that was
/// itself unfit (a detached or invalid HEAD).
fn sweep_accepts(settled: &Settled, before: &Repo, after: &Repo) -> bool {
    shutdown_outcome(settled)
        && before == after
        && before.branch.as_deref() == Some("refs/heads/main")
        && before.head.is_some()
}

/// The classifier of the sweep, on deterministic typed inputs: every shape a
/// shutdown can give is accepted, and a wrong phase, a failed cleanup, another
/// cause, another finish and another outcome are each refused. A workspace
/// refusal that is not the shutdown's, made for real by detaching the HEAD of
/// the repository, has the same typed shape as the shutdown's: the repository
/// state, not the type, is what refuses it.
#[tokio::test]
async fn the_sweep_classifier_accepts_only_typed_shutdown_shapes_and_the_repository_refuses_a_preflight()
 {
    let workspace = || Start::Process(typed::Core::DomainWorkspace("a workspace refusal".into()));
    let other = || typed::Core::DomainOther("another failure".into());
    let cut = |phase: Reached, cause: Start| {
        Settled::Failed(Failure::Start(Start::AfterClaim {
            phase,
            cause: Box::new(cause),
            cleanup: None,
            delivery_cleanup: None,
        }))
    };
    let completion = |primary: Failure, finish: Finish, cleanup: Option<Failure>| {
        Settled::Failed(Failure::Completion {
            primary: Box::new(primary),
            finish,
            cleanup: cleanup.map(Box::new),
        })
    };
    let custody = || Failure::Process(typed::Core::DomainWorkspace("custody refusal".into()));
    let accepted = [
        Settled::Finished(Finish::Committed),
        Settled::Cancelled,
        cut(Reached::Preparing, Start::Cancelled),
        cut(Reached::RunningConfirmed, Start::Cancelled),
        cut(Reached::Preparing, workspace()),
        Settled::Failed(Failure::Start(Start::Diagnostics(
            typed::Diagnostics::Cancelled,
        ))),
        completion(custody(), Finish::Committed, None),
    ];
    for shape in &accepted {
        assert!(shutdown_outcome(shape), "{shape:?}");
    }
    let uncleaned = |cleanup: Option<typed::Core>, delivery_cleanup: Option<typed::Core>| {
        Settled::Failed(Failure::Start(Start::AfterClaim {
            phase: Reached::Preparing,
            cause: Box::new(Start::Cancelled),
            cleanup,
            delivery_cleanup,
        }))
    };
    let refused = [
        // The wrong phase for the cause.
        cut(Reached::CommitUnknown, Start::Cancelled),
        cut(Reached::CommitUnknown, workspace()),
        cut(Reached::RunningConfirmed, workspace()),
        // A cleanup that failed, in either slot.
        uncleaned(Some(other()), None),
        uncleaned(None, Some(other())),
        // Another cause of the same start.
        cut(Reached::Preparing, Start::Store(Store::StaleEpoch)),
        cut(Reached::Preparing, Start::Process(other())),
        cut(Reached::Preparing, Start::RequestKeyConflict),
        cut(Reached::Preparing, Start::Admission),
        Settled::Failed(Failure::Start(Start::RequestKeyConflict)),
        Settled::Failed(Failure::Start(Start::Store(Store::StaleEpoch))),
        Settled::Failed(Failure::Start(Start::Diagnostics(
            typed::Diagnostics::Corrupt,
        ))),
        // A completion of another finish, with a cleanup, or of another cause.
        completion(custody(), Finish::Closed, None),
        completion(custody(), Finish::Committed, Some(custody())),
        completion(Failure::Process(other()), Finish::Committed, None),
        completion(Failure::Stopped, Finish::Committed, None),
        // Other outcomes.
        Settled::Finished(Finish::Closed),
        Settled::Blocked("unavailable"),
        Settled::Replay,
        Settled::AtCapacity,
        Settled::Failed(Failure::Stopped),
        Settled::Failed(Failure::Store(Store::StaleEpoch)),
    ];
    for shape in &refused {
        assert!(!shutdown_outcome(shape), "{shape:?}");
    }

    // An unrelated preflight refusal, made for real: a repository whose HEAD
    // is detached refuses the workspace before any launch.
    let f = Fixture::new().await;
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let before = repo_state(f.path());
    assert_eq!(before.branch.as_deref(), Some("refs/heads/main"));
    git(f.path(), &["checkout", "--detach"]);
    let unrelated = settled(&finished(f.dispatch("detached").await).await);
    let after = repo_state(f.path());
    assert_eq!(after.branch, None, "the HEAD is detached");
    assert!(
        shutdown_outcome(&unrelated),
        "{unrelated:?}: the type alone takes it for a shutdown's refusal"
    );
    assert!(
        !sweep_accepts(&unrelated, &before, &after),
        "{unrelated:?}: the repository's state refuses it"
    );
    // The same repository restored: the verdict is the type's.
    git(f.path(), &["checkout", "main"]);
    let restored = repo_state(f.path());
    assert_eq!(restored, before);
    assert!(sweep_accepts(&unrelated, &before, &restored));
    assert!(!sweep_accepts(
        &Settled::Failed(Failure::Stopped),
        &before,
        &restored
    ));
    f.runtime.shutdown().await;
}

/// What the fixture parent's exit status says. Anything else is a signal.
const ENDED_EARLY: i32 = 3;
const HOLD_EXPIRED: i32 = 4;
const CONTROLLER_GONE: i32 = 5;
const STOPPED_BY_ITS_OWNER: i32 = 0;

/// Publishes `value` as `name` in the control directory, atomically.
fn publish(control: &Path, name: &str, value: serde_json::Value) {
    let tmp = control.join(format!("{name}.tmp"));
    std::fs::write(&tmp, value.to_string()).unwrap();
    std::fs::rename(tmp, control.join(name)).unwrap();
}

fn identity_json(identity: &ProcessIdentity) -> serde_json::Value {
    serde_json::json!({ "pid": identity.pid, "start": identity.start.as_str() })
}

/// An identity from untrusted JSON, or what is wrong with it. Cleanup reads
/// announcements through this and nothing else: structurally valid JSON that
/// is not an identity is a failure to name, never a panic. A process id is a
/// positive signed Linux pid: the observer reports zero and anything above
/// `i32::MAX` as no such process (held.rs `kernel_start`), so accepting one
/// here would turn an impossible identity into evidence that a helper is gone.
fn try_identity_of(value: &serde_json::Value) -> std::result::Result<ProcessIdentity, String> {
    let pid = value["pid"]
        .as_u64()
        .and_then(|pid| i32::try_from(pid).ok())
        .filter(|pid| *pid > 0)
        .map(i32::unsigned_abs)
        .ok_or("the pid is missing or not a positive signed process id")?;
    let start = value["start"]
        .as_str()
        .ok_or("the start token is missing or not text")?;
    let start = orch_core::process::ProcessStart::from_recorded(start)
        .map_err(|e| format!("the start token is invalid: {e:?}"))?;
    Ok(ProcessIdentity { pid, start })
}

/// As `try_identity_of`, for a test body that has just published the value
/// itself: a bad one is the test's own failure.
fn identity_of(value: &serde_json::Value) -> ProcessIdentity {
    try_identity_of(value).unwrap_or_else(|why| panic!("not an identity: {why}"))
}

/// Every path under `root`, relative to it, sorted.
fn listing(root: &Path) -> Vec<String> {
    fn walk(dir: &Path, root: &Path, into: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            into.push(path.strip_prefix(root).unwrap().display().to_string());
            if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                walk(&path, root, into);
            }
        }
    }
    let mut into = Vec::new();
    walk(root, root, &mut into);
    into.sort();
    into
}

/// What the parent records, for its controller's own observation only, once
/// its owner has launched a helper: the helper, the project and its contents.
fn acquired_json(helper: &ProcessIdentity, project: &Path) -> serde_json::Value {
    let mut value = identity_json(helper);
    value["root"] = project.display().to_string().into();
    value["entries"] = listing(project).into();
    value
}

fn write_name(write: Write) -> String {
    match write {
        Write::Receipt => "receipt".into(),
        Write::ReleaseCheck => "release-check".into(),
        Write::Unexpected(n) => format!("unexpected-{n}"),
    }
}

fn write_of(name: &str) -> Write {
    match name {
        "receipt" => Write::Receipt,
        "release-check" => Write::ReleaseCheck,
        other => Write::Unexpected(other.trim_start_matches("unexpected-").parse().unwrap()),
    }
}

/// What the fixture parent says it looked at, beside the held write it
/// belongs to; the controller judges it and never takes it on trust.
fn seen_json(seen: &Seen, nonce: &str) -> serde_json::Value {
    serde_json::json!({
        "nonce": nonce,
        "on_writer": seen.on_writer,
        "ack_helper": identity_json(&seen.ack_helper),
        "ack_write": write_name(seen.ack_write),
        "held_through": seen.held_through,
        "status": format!("{:?}", seen.status),
        "run_pid": seen.run_pid,
        "run_start": seen.run_start,
    })
}

/// The fixture parent: inert unless its controller names a control directory,
/// so it passes when nextest lists it on its own. Otherwise it builds the
/// production owner, announces the helper the owner launched, holds one of the
/// start's two writer jobs and publishes what it found. It then serves its
/// controller until it is killed or asked to stop: a held write never ends on
/// a timer of this process, only by the controller's action, its own
/// orderly stop or the loss of its controller. The `ORCH_WKS_PARENT_FAULT`
/// modes make it misbehave in one named way so that the controller's judgement
/// and cleanup are shown on the real path.
#[tokio::test]
async fn parent_loss_fixture() {
    let Some(control) = std::env::var_os("ORCH_WKS_PARENT_CONTROL") else {
        return;
    };
    let control = PathBuf::from(control);
    // The controller keeps this process's standard input open. When that
    // ends the controller is gone: nothing may then release a held write.
    std::thread::spawn(|| {
        let mut byte = [0u8; 1];
        while matches!(std::io::Read::read(&mut std::io::stdin(), &mut byte), Ok(n) if n > 0) {}
        std::process::exit(CONTROLLER_GONE);
    });
    let fault = std::env::var("ORCH_WKS_PARENT_FAULT").unwrap_or_default();
    match fault.as_str() {
        "end-before-publication" => std::process::exit(ENDED_EARLY),
        "never-publish" => loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
        },
        _ => {}
    }
    let phase = match std::env::var("ORCH_WKS_PARENT_PHASE").unwrap().as_str() {
        "before_receipt_commit" => Phase::BeforeReceiptCommit,
        "after_commit_before_release" => Phase::AfterCommitBeforeRelease,
        other => panic!("unknown phase {other}"),
    };
    let bound = (fault == "expire-hold").then_some(Duration::from_millis(200));
    let (mut f, mut hooks) = Fixture::hooked_for(bound).await;
    // The project is the controller's to remove, not this process's: a panic
    // anywhere below unwinds the fixture and must leave every file where it is.
    f.keep_root();
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    // From here the dispatch may launch a helper nobody has been told of.
    std::fs::write(control.join("dispatching"), "1").unwrap();
    let job = f.dispatch("parent-loss").await;
    let hold = hooks.helper().await;
    let helper = hold.identity.clone();
    if matches!(fault.as_str(), "acquired-then-lost" | "publication-fails") {
        // The helper exists and is held; its announcement is never published.
        // This marker is for the test's own observation: the helper, the
        // project and every path in it. The guard never reads it.
        publish(&control, "acquired", acquired_json(&helper, f.path()));
        if fault == "publication-fails" {
            // A publication that cannot be written, after acquisition: the
            // announcement's own temporary name is a directory, so the write
            // fails and the publication below panics, unwinding this process.
            std::fs::create_dir(control.join("helper.json.tmp")).unwrap();
        } else {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
    publish(
        &control,
        "helper.json",
        serde_json::json!({ "root": f.path(), "helper": identity_json(&helper) }),
    );
    let mut served = Served {
        control,
        f,
        hooks,
        observer,
        helper: helper.clone(),
        hold: Some(hold),
        read: None,
        job: Some(job),
    };
    if fault == "acquire-then-stall" {
        // Resources are acquired: the helper exists and is held. Nothing else
        // is ever published.
        served.serve().await;
    }
    let hold = served.hold.take().unwrap();
    served.hooks.script.arm(&helper);
    hold.proceed();
    let mut read = served.hooks.writer_read().await;
    let mut first = None;
    if phase == Phase::AfterCommitBeforeRelease {
        let look = Seen::look(&served.f, &served.observer, &helper, &read).await;
        read.pass().unwrap();
        read = served.hooks.writer_read().await;
        first = Some(look);
    }
    if fault == "expire-hold" {
        // Later than the hold's own bound.
        tokio::time::sleep(Duration::from_millis(600)).await;
    }
    let mut seen = Seen::look(&served.f, &served.observer, &helper, &read).await;
    if !seen.held_through {
        // A hold that ran out is never published as held.
        std::process::exit(HOLD_EXPIRED);
    }
    match fault.as_str() {
        // The evidence of the earlier write, published for the later one.
        "stale-phase" => seen = first.clone().expect("a stale phase needs an earlier one"),
        // A write armed for a process that is not the helper.
        "wrong-helper" => {
            seen.ack_helper = ProcessIdentity {
                pid: std::process::id(),
                start: served
                    .observer
                    .0
                    .observe(std::process::id())
                    .unwrap()
                    .unwrap(),
            };
        }
        _ => {}
    }
    publish(&served.control, "state.json", seen_json(&seen, "first"));
    if fault == "missed-phase" {
        // The held write moves on after it was published, to the next one:
        // the publication is stale before the controller acts.
        read.pass().unwrap();
        read = served.hooks.writer_read().await;
    }
    served.read = Some(read);
    served.serve().await;
}

/// The serving side of the fixture parent.
struct Served {
    control: PathBuf,
    f: Fixture,
    hooks: Hooks,
    observer: Observer,
    helper: ProcessIdentity,
    hold: Option<HoldAck>,
    read: Option<ReadAck>,
    job: Option<NativeJob>,
}

impl Served {
    /// Answers the controller until it kills this process. A refresh is a
    /// fresh look at the write that is held right now; a stop is the owner's
    /// own orderly shutdown of its held start, answered once the helper is
    /// confirmed gone. A hold that ran out ends this process unanswered.
    async fn serve(self) -> ! {
        loop {
            let refresh = self.control.join("refresh");
            if let Ok(nonce) = std::fs::read_to_string(&refresh) {
                std::fs::remove_file(&refresh).unwrap();
                if let Some(read) = &self.read {
                    let seen = Seen::look(&self.f, &self.observer, &self.helper, read).await;
                    if !seen.held_through {
                        std::process::exit(HOLD_EXPIRED);
                    }
                    publish(&self.control, "fresh.json", seen_json(&seen, nonce.trim()));
                }
            }
            if self.control.join("stop").exists() {
                self.stop().await;
            }
            if self.read.as_ref().is_some_and(|read| read.held().is_err()) {
                std::process::exit(HOLD_EXPIRED);
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn stop(self) -> ! {
        let Self {
            control,
            f,
            hooks,
            observer,
            helper,
            mut hold,
            mut read,
            mut job,
        } = self;
        let work = f.runtime.inner.work.clone();
        let stopping = f.runtime.shutdown();
        let released = async {
            until("shutdown sealed admission", || async { work.is_sealed() }).await;
            // The owner's own shutdown stops the helper it holds.
            observer.gone(&helper).await;
            hooks.script.disarm();
            if let Some(hold) = hold.take() {
                hold.proceed();
            }
            if let Some(read) = read.take() {
                let _ = read.pass();
            }
            finished(job.take().unwrap()).await
        };
        let (_completion, report) = tokio::join!(released, stopping);
        publish(
            &control,
            "stopped.json",
            serde_json::json!({
                "helper_gone": !observer.alive(&helper),
                "completed": report.completed,
                "outstanding": report.workspace_outstanding.len(),
            }),
        );
        std::process::exit(STOPPED_BY_ITS_OWNER);
    }
}

/// A published or refreshed observation that could not be accepted, or never
/// came.
#[derive(Debug)]
enum Unpublished {
    /// The fixture parent ended without publishing; its exit status.
    Ended(std::process::ExitStatus),
    TimedOut,
    /// The controller's judgement refused what was published.
    Rejected(String),
}

/// What cleanup established about the helper its parent's owner launched.
/// Only `Gone` and `NeverDispatched` are positive evidence that no helper
/// outlives the cleanup; everything else keeps the root.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Helper {
    /// Announced, and its identity is absent.
    Gone,
    /// Announced, and its identity is still there.
    Present,
    /// Announced, but its identity could not be observed.
    Unobserved(String),
    /// Never announced, and the parent never began the dispatch that is the
    /// only thing that launches one: it cannot have acquired a helper.
    NeverDispatched,
    /// Never announced, but the parent had begun the dispatch: a helper may
    /// exist whose identity nobody was told.
    MayExist,
    /// Whether the helper was announced, or the dispatch begun, is unreadable.
    Unknown(String),
}

impl Helper {
    fn confirmed(&self) -> bool {
        matches!(self, Self::Gone | Self::NeverDispatched)
    }
}

/// Whether cleanup may remove the root it made: only once the parent's wait
/// returned and the helper's absence, or the parent's never having acquired
/// one, is positively confirmed.
fn may_remove(status: Option<std::process::ExitStatus>, helper: &Helper) -> bool {
    status.is_some() && helper.confirmed()
}

/// What the controller established about its parent when it was cleaned up.
#[derive(Debug, Clone)]
struct Closed {
    /// The parent's exit status, from a wait that returned: `None` when the
    /// parent could not be confirmed reaped.
    status: Option<std::process::ExitStatus>,
    /// The root still existed at the moment the wait returned.
    root_present_when_reaped: bool,
    /// What the parent's own owner reported when it was asked to stop its
    /// held start, if it was asked and answered.
    owner_stop: Option<serde_json::Value>,
    /// What cleanup confirmed of the helper. The helper is not this
    /// controller's child and is never signalled by number.
    helper: Helper,
    /// The root was removed; otherwise it was kept, named here and on stderr.
    removed: bool,
    kept: Option<PathBuf>,
    /// Every cleanup step that failed, in order; no step stops the others.
    errors: Vec<String>,
}

type Sink = Arc<Mutex<Option<Closed>>>;

/// What an accepted publication gave the controller.
struct Published {
    project: PathBuf,
    helper: ProcessIdentity,
    seen: Seen,
}

/// Errors injected into the guard's own cleanup steps, so that each failure of
/// a step is shown to be survived: the other steps still run and an
/// unconfirmed root is kept.
#[derive(Debug, Clone, Copy, Default)]
struct Faults {
    /// The request to the parent's owner to stop its held start fails.
    stop: bool,
    /// The observation of the announced helper's identity fails.
    observe: bool,
    /// The first this many waits for the parent fail.
    wait: usize,
}

/// The controller's side of one re-executed fixture parent. The guard owns the
/// child from the instant it exists, through every fallible step after, and on
/// every way out (an explicit `close`, a failed assertion, an unwind) it runs
/// the same cleanup, which never panics: it asks the parent's owner to stop
/// its held start if one was announced, kills the parent, waits for it, and
/// confirms the helper gone. The steps are independent: a failure of one is
/// recorded and the others still run. The root, which the guard owns as a
/// path and nothing else removes, is removed only when the parent's wait
/// returned and the helper's absence (or that it never dispatched) is
/// confirmed; otherwise it is kept and named.
struct Parent {
    child: Option<std::process::Child>,
    /// Held open so that the parent's end of it only closes with the controller.
    keepalive: Option<std::process::ChildStdin>,
    status: Option<std::process::ExitStatus>,
    helper: Option<ProcessIdentity>,
    observer: Observer,
    sink: Sink,
    done: bool,
    faults: Faults,
    waits: usize,
    /// The parent's TMPDIR, HOME, working directory and control directory.
    root: PathBuf,
}

impl Parent {
    fn spawn(phase: &str, fault: &str, sink: &Sink) -> Self {
        Self::spawn_then(phase, fault, sink, false)
    }

    /// As `spawn`, with a fallible step after the child exists that fails.
    fn spawn_then(phase: &str, fault: &str, sink: &Sink, fails_after_spawn: bool) -> Self {
        use std::os::unix::fs::DirBuilderExt;
        // Until the child exists the temporary directory removes itself.
        let root = fixture_root();
        for name in ["tmp", "home", "cwd", "control"] {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(root.path().join(name))
                .unwrap();
        }
        image(root.path());
        let observer = Observer::of(root.path());
        // A cleared environment: the fixture parent gets only what it needs,
        // a private HOME and TMPDIR, no project or data variable, and a
        // private working directory.
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "container::assembly::workspace_tests::parent_loss_fixture",
                "--nocapture",
            ])
            .current_dir(root.path().join("cwd"))
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", root.path().join("home"))
            .env("TMPDIR", root.path().join("tmp"))
            .env("ORCH_WKS_PARENT_CONTROL", root.path().join("control"))
            .env("ORCH_WKS_PARENT_PHASE", phase)
            .env("ORCH_WKS_PARENT_FAULT", fault)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let keepalive = child.stdin.take();
        // From here the guard owns the child and the root, which only the
        // guard's confirmed cleanup removes.
        let parent = Self {
            child: Some(child),
            keepalive,
            status: None,
            helper: None,
            observer,
            sink: sink.clone(),
            done: false,
            faults: Faults::default(),
            waits: 0,
            root: root.keep(),
        };
        if fails_after_spawn {
            panic!("a step after the fixture parent exists failed");
        }
        parent
    }

    /// The same guard with failures injected into its own cleanup steps.
    fn with_faults(mut self, faults: Faults) -> Self {
        self.faults = faults;
        self
    }

    fn root(&self) -> &Path {
        &self.root
    }

    fn control(&self) -> PathBuf {
        self.root.join("control")
    }

    /// The helper the parent announced when its owner launched it, if any.
    fn try_announced(&mut self) -> std::result::Result<Option<ProcessIdentity>, String> {
        if self.helper.is_none() {
            let path = self.control().join("helper.json");
            match std::fs::read_to_string(&path) {
                Ok(text) => {
                    let value: serde_json::Value = serde_json::from_str(&text)
                        .map_err(|e| format!("{}: {e}", path.display()))?;
                    // Valid JSON is not yet an identity. An announcement that
                    // is not one is never cached and is named every time.
                    self.helper = Some(try_identity_of(&value["helper"]).map_err(|why| {
                        format!("{}: not a helper identity: {why}", path.display())
                    })?);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{}: {e}", path.display())),
            }
        }
        Ok(self.helper.clone())
    }

    fn announced(&mut self) -> Option<ProcessIdentity> {
        self.try_announced().expect("the announcement is readable")
    }

    /// The announcement as the test's own observation, never through the
    /// guard, so that nothing of it is cached. Bounded by `within`; it ends
    /// with the parent; a read that fails for any reason but the file not
    /// existing yet is its failure rather than another poll.
    async fn observe_announcement(
        &mut self,
        within: Duration,
    ) -> std::result::Result<serde_json::Value, String> {
        let path = self.control().join("helper.json");
        let started = tokio::time::Instant::now();
        let deadline = started + within;
        loop {
            match std::fs::read_to_string(&path) {
                Ok(text) => {
                    return serde_json::from_str(&text)
                        .map_err(|e| format!("{}: {e}", path.display()));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("{}: {e}", path.display())),
            }
            match self.child.as_mut().map(|child| child.try_wait()) {
                Some(Ok(None)) => {}
                Some(Ok(Some(status))) => {
                    self.status = Some(status);
                    return Err(format!(
                        "the parent ended ({status}) after {:?} before an announcement was observed (deadline {within:?})",
                        started.elapsed()
                    ));
                }
                Some(Err(e)) => return Err(format!("wait for the parent: {e}")),
                None => return Err("the parent is gone".into()),
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "no announcement within {within:?}; parent still running at last poll after {:?}",
                    started.elapsed()
                ));
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Waits until the parent has announced the helper its owner launched.
    async fn announced_within(&mut self, within: Duration) -> ProcessIdentity {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            if let Some(helper) = self.announced() {
                return helper;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the parent never announced its helper"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// The first publication, or why there is none.
    async fn published(
        &mut self,
        within: Duration,
    ) -> std::result::Result<serde_json::Value, Unpublished> {
        self.awaited("state.json", within, None).await
    }

    async fn awaited(
        &mut self,
        name: &str,
        within: Duration,
        nonce: Option<&str>,
    ) -> std::result::Result<serde_json::Value, Unpublished> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            self.announced();
            if let Ok(text) = std::fs::read_to_string(self.control().join(name)) {
                let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                if nonce.is_none_or(|n| value["nonce"].as_str() == Some(n)) {
                    return Ok(value);
                }
            }
            if let Some(status) = self.child.as_mut().unwrap().try_wait().unwrap() {
                self.status = Some(status);
                return Err(Unpublished::Ended(status));
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(Unpublished::TimedOut);
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    fn seen_from(&mut self, value: &serde_json::Value, project: &Path) -> Seen {
        let helper = self.announced().expect("the helper was announced");
        Seen {
            on_writer: value["on_writer"].as_bool().unwrap(),
            ack_helper: identity_of(&value["ack_helper"]),
            ack_write: write_of(value["ack_write"].as_str().unwrap()),
            held_through: value["held_through"].as_bool().unwrap(),
            status: match value["status"].as_str().unwrap() {
                "Preparing" => RunStatus::Preparing,
                "Running" => RunStatus::Running,
                other => panic!("unexpected run status {other}"),
            },
            run_pid: value["run_pid"]
                .as_u64()
                .map(|pid| u32::try_from(pid).unwrap()),
            run_start: value["run_start"].as_str().map(str::to_owned),
            // The controller's own checks, not the parent's word.
            helper_alive: self.observer.alive(&helper),
            helper,
            marker: std::fs::read_to_string(project.join("obs/marker")).ok(),
        }
    }

    /// The controller's judgement of a held phase, on the one path every test
    /// of the parent shares. The publication is judged, then the parent is
    /// asked for a fresh look at the write it holds right now, which must be
    /// the same helper and the same write and judged again: a publication that
    /// was stale, missed or never held is refused before anything acts on it.
    async fn judged(
        &mut self,
        phase: Phase,
        within: Duration,
    ) -> std::result::Result<Published, Unpublished> {
        let state = self.published(within).await?;
        let project = PathBuf::from(
            serde_json::from_str::<serde_json::Value>(
                &std::fs::read_to_string(self.control().join("helper.json")).unwrap(),
            )
            .unwrap()["root"]
                .as_str()
                .unwrap(),
        );
        let seen = self.seen_from(&state, &project);
        witness(phase, &seen).map_err(Unpublished::Rejected)?;
        let control = self.control();
        std::fs::write(control.join("refresh.tmp"), "second").unwrap();
        std::fs::rename(control.join("refresh.tmp"), control.join("refresh")).unwrap();
        let fresh = self.awaited("fresh.json", within, Some("second")).await?;
        let fresh = self.seen_from(&fresh, &project);
        witness(phase, &fresh).map_err(Unpublished::Rejected)?;
        if (&fresh.ack_helper, fresh.ack_write) != (&seen.ack_helper, seen.ack_write) {
            return Err(Unpublished::Rejected(
                "the held write changed between the publication and the refresh".into(),
            ));
        }
        Ok(Published {
            project,
            helper: fresh.helper.clone(),
            seen: fresh,
        })
    }

    /// Loss, not an orderly stop: no signal handler, no shutdown, no drop. The
    /// child stays in the guard through a failed kill or wait.
    fn lose(&mut self) -> std::process::ExitStatus {
        let child = self.child.as_mut().expect("the parent is still held");
        child.kill().unwrap();
        let status = child.wait().unwrap();
        self.status = Some(status);
        status
    }

    /// One wait for the parent, for as long as `within`: its status once it
    /// ended, `None` if it still runs, and the error of the wait if it failed.
    fn wait_reaped(
        &mut self,
        within: Duration,
    ) -> std::result::Result<Option<std::process::ExitStatus>, String> {
        let until = std::time::Instant::now() + within;
        loop {
            if self.waits < self.faults.wait {
                self.waits += 1;
                return Err("injected wait failure".into());
            }
            let child = self.child.as_mut().ok_or("the parent is not held")?;
            match child.try_wait() {
                Ok(Some(status)) => return Ok(Some(status)),
                Ok(None) => {}
                Err(e) => return Err(format!("wait for the parent: {e}")),
            }
            if std::time::Instant::now() >= until {
                return Ok(None);
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Waits for the parent, trying again after a wait that failed, and
    /// records each failure; the status stays unset unless a wait returned.
    fn reap(&mut self, within: Duration, errors: &mut Vec<String>) {
        for _ in 0..3 {
            match self.wait_reaped(within) {
                Ok(status) => {
                    self.status = status;
                    return;
                }
                Err(e) => errors.push(e),
            }
        }
    }

    /// Asks the parent's own owner to stop the held start it announced, and
    /// returns what it answered, or `None` if it did not before it ended or
    /// `within` ran out.
    fn ask_owner_to_stop(
        &mut self,
        within: Duration,
    ) -> std::result::Result<Option<serde_json::Value>, String> {
        if self.faults.stop {
            return Err("injected stop failure".into());
        }
        let control = self.control();
        std::fs::write(control.join("stop"), "stop")
            .map_err(|e| format!("ask the owner to stop: {e}"))?;
        let until = std::time::Instant::now() + within;
        loop {
            // The exit is observed before the answer is read. The parent
            // publishes its answer and only then ends, so an answer that
            // exists at all exists by the time its exit is seen: a successful
            // stop cannot be missed by a read that came just before the exit.
            let ended = match self.child.as_mut().map(|child| child.try_wait()) {
                Some(Ok(status)) => status.is_some(),
                Some(Err(e)) => return Err(format!("wait for the parent: {e}")),
                None => true,
            };
            match std::fs::read_to_string(control.join("stopped.json")) {
                Ok(text) => {
                    return serde_json::from_str(&text)
                        .map(Some)
                        .map_err(|e| format!("the owner's answer: {e}"));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("the owner's answer: {e}")),
            }
            if ended || std::time::Instant::now() >= until {
                return Ok(None);
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Whether the announced helper is still the process it was launched as.
    fn helper_alive(&self, helper: &ProcessIdentity) -> std::result::Result<bool, String> {
        if self.faults.observe {
            return Err("injected observation failure".into());
        }
        self.observer
            .0
            .observe(helper.pid)
            .map(|start| start.as_ref() == Some(&helper.start))
            .map_err(|e| format!("observe the helper: {e}"))
    }

    /// What can be confirmed about the helper once the parent has ended.
    fn helper_evidence(&mut self, within: Duration) -> Helper {
        let helper = match self.try_announced() {
            Ok(helper) => helper,
            Err(e) => return Helper::Unknown(e),
        };
        let Some(helper) = helper else {
            // Nothing was announced: a helper can only exist if the parent got
            // as far as the dispatch that launches it.
            return match std::fs::exists(self.control().join("dispatching")) {
                Ok(false) => Helper::NeverDispatched,
                Ok(true) => Helper::MayExist,
                Err(e) => Helper::Unknown(format!("the parent's progress: {e}")),
            };
        };
        let until = std::time::Instant::now() + within;
        loop {
            match self.helper_alive(&helper) {
                Ok(false) => return Helper::Gone,
                Ok(true) if std::time::Instant::now() >= until => return Helper::Present,
                Ok(true) => std::thread::sleep(Duration::from_millis(5)),
                Err(e) => return Helper::Unobserved(e),
            }
        }
    }

    /// The one cleanup, which never panics and whose steps are independent:
    /// owner stop, terminate, confirmed wait, the helper's absence, then the
    /// root only on confirmation. Idempotent.
    fn settle(&mut self) -> Option<Closed> {
        if self.done {
            return None;
        }
        self.done = true;
        const BOUND: Duration = Duration::from_secs(15);
        let mut errors: Vec<String> = Vec::new();
        let mut owner_stop = None;
        if self.status.is_none() {
            // Whether the parent has published an announcement at all, which
            // is what says its owner is serving: the stop request needs no
            // identity, so an announcement that cannot be read as one is
            // named as a failure and the stop still goes ahead.
            let serving = match self.try_announced() {
                Ok(helper) => helper.is_some(),
                Err(e) => {
                    errors.push(e);
                    std::fs::exists(self.control().join("helper.json")).unwrap_or(true)
                }
            };
            let running = match self.child.as_mut().map(|child| child.try_wait()) {
                Some(Ok(status)) => {
                    self.status = status;
                    status.is_none()
                }
                Some(Err(e)) => {
                    errors.push(format!("wait for the parent: {e}"));
                    true
                }
                None => false,
            };
            if serving && running {
                match self.ask_owner_to_stop(BOUND) {
                    Ok(answer) => owner_stop = answer,
                    Err(e) => errors.push(e),
                }
            }
            if owner_stop.is_some() {
                // The parent ends itself once its owner has answered.
                self.reap(BOUND, &mut errors);
            }
        }
        if self.status.is_none() {
            // Terminate, independently of how the parent was found.
            if let Some(child) = self.child.as_mut()
                && let Err(e) = child.kill()
            {
                errors.push(format!("kill the parent: {e}"));
            }
            // Then a wait that returns is the only confirmation of the reap.
            self.reap(BOUND, &mut errors);
        }
        let root_present_when_reaped = self.root.exists();
        // The child may have announced its helper just before it ended.
        let helper = self.helper_evidence(BOUND);
        drop(self.keepalive.take());
        let removed = may_remove(self.status, &helper) && {
            match std::fs::remove_dir_all(&self.root) {
                Ok(()) => true,
                Err(e) => {
                    errors.push(format!("remove {}: {e}", self.root.display()));
                    false
                }
            }
        };
        let kept = (!removed).then(|| {
            // Cleanup is unconfirmed: the root stays, and is named.
            use std::io::Write;
            let _ = writeln!(
                std::io::stderr(),
                "fixture cleanup unconfirmed; root kept at {} ({helper:?}, {errors:?})",
                self.root.display()
            );
            self.root.clone()
        });
        Some(Closed {
            status: self.status,
            root_present_when_reaped,
            owner_stop,
            helper,
            removed,
            kept,
            errors,
        })
    }

    fn record(&self, closed: Closed) {
        *self.sink.lock().unwrap_or_else(|e| e.into_inner()) = Some(closed);
    }

    /// Cleanup on purpose, with what it established.
    fn close(mut self) -> Closed {
        let closed = self.settle().expect("settled once");
        self.record(closed.clone());
        closed
    }
}

impl Drop for Parent {
    fn drop(&mut self) {
        if let Some(closed) = self.settle() {
            self.record(closed);
        }
    }
}

/// The owner is lost at each of the two writer jobs of a start. The helper it
/// had launched and announced is the one the controller judged unreleased, on
/// a publication it refreshed first, and its identity ends; the agent never
/// ran; and the next owner settles the start and lease before returning.
#[tokio::test]
async fn parent_loss_on_either_side_of_the_receipt_never_runs_the_agent_and_settles_the_start() {
    for (phase, name) in [
        (Phase::BeforeReceiptCommit, "before_receipt_commit"),
        (
            Phase::AfterCommitBeforeRelease,
            "after_commit_before_release",
        ),
    ] {
        let sink = Sink::default();
        let mut parent = Parent::spawn(name, "none", &sink);
        let published = parent
            .judged(phase, WAIT)
            .await
            .unwrap_or_else(|e| panic!("{name}: the parent never held its write: {e:?}"));
        let (project, helper) = (published.project.clone(), published.helper.clone());
        assert!(
            project.starts_with(parent.root()),
            "{name}: the fixture project is under the controller's root"
        );
        assert!(published.seen.helper_alive, "{name}");

        // The loss is the controller's action on the held write, and it lands
        // while the parent still holds it: the parent ends by the controller's
        // signal, never by its own exit.
        let status = parent.lose();
        assert_eq!(status.signal(), Some(9), "{name}: {status:?}");
        parent.observer.gone(&helper).await;
        assert!(
            !project.join("obs/marker").exists(),
            "{name}: the lost parent's helper ran the agent"
        );

        // The new owner can now settle the dead start under R41.
        let f = Fixture::adopt(&project).await;
        let run = f
            .run("run_0000001")
            .await
            .expect("the claim's run survived");
        assert_eq!(run.status, RunStatus::Cancelled, "{name}");
        assert!(run.finished_at.is_some(), "{name}");
        assert_eq!(run.pid, published.seen.run_pid, "{name}");
        assert_eq!(run.process_start, published.seen.run_start, "{name}");
        assert_eq!(
            (run.task_id.as_str(), run.agent_id.as_str()),
            (TASK, AGENT),
            "{name}"
        );
        let intent = f.fields().await.intent.expect("the original start intent");
        assert_eq!(
            intent.payload,
            IntentPayload::ProcessStart {
                run: run.id.clone(),
            },
            "{name}"
        );
        assert!(intent.done_at.is_some(), "{name}");
        assert_eq!(f.task(TASK).await.status, TaskStatus::Cancelled, "{name}");
        let agent = f.agent(AGENT).await;
        assert_eq!(
            (agent.status, agent.current_task),
            (AgentStatus::Idle, None),
            "{name}"
        );
        assert_eq!(f.leases().await, 0, "{name}: the exact claim was released");
        assert!(f.runtime.inner.work.is_idle(), "{name}");
        assert_eq!(marker(&f), None, "{name}: startup ran the agent");
        assert_eq!(
            f.runtime.shutdown().await,
            NativeShutdown {
                completed: 0,
                failed: 0,
                restart_remaining: 0,
                workspace_outstanding: vec![],
            },
            "{name}"
        );
        let data = project.join("data");
        drop(f);
        reacquire(&data).await;
        let root = parent.root().to_path_buf();
        let closed = parent.close();
        assert!(
            closed.removed && closed.root_present_when_reaped && !root.exists(),
            "{name}: {closed:?}"
        );
        assert_eq!(closed.status.and_then(|s| s.signal()), Some(9), "{name}");
        assert_eq!(closed.helper, Helper::Gone, "{name}");
    }
}

/// The process port without a spawn gate and without an environment, as a
/// stand-in is started: in a process group of its own, reaped in the background.
fn process_port() -> SnapshotEnvProcessManager {
    SnapshotEnvProcessManager::new(EnvSnapshot {
        base: vec![],
        forced: vec![],
    })
}

/// A long-lived stand-in for an agent an earlier daemon left running: a `sleep`
/// started through the process port, in a process group of its own, so that a
/// signal to the group reaches it alone. A test that ends before the stop ends
/// it kills it here, so no stand-in outlives its test.
struct Survivor {
    identity: ProcessIdentity,
    exit: ExitSignal,
    armed: bool,
}

impl Survivor {
    fn spawn(observer: &Observer) -> Self {
        let child = process_port()
            .spawn("/bin/sleep", &["600".to_owned()], SpawnOptions::default())
            .expect("spawn the helper");
        let identity = ProcessIdentity {
            pid: child.pid,
            start: observer
                .0
                .observe(child.pid)
                .unwrap()
                .expect("the helper is live"),
        };
        Self {
            identity,
            exit: child.exit,
            armed: true,
        }
    }

    /// How the helper ended, once the stop has been asked to end it.
    async fn ended(mut self) -> ExitOutcome {
        self.armed = false;
        tokio::time::timeout(WAIT, self.exit.wait())
            .await
            .expect("the helper ended")
    }
}

impl Drop for Survivor {
    fn drop(&mut self) {
        if self.armed {
            process_port().kill(self.identity.pid, Signal::Term);
        }
    }
}

/// What an earlier daemon leaves behind when it crashes under a run on
/// `identity`: the lease stands, the run is `running` with that identity and a
/// pending start intent, and the task is in progress on an agent naming it.
async fn leave_running(f: &Fixture, run: &str, identity: &ProcessIdentity) -> (Lease, Intent) {
    let (identity, run) = (identity.clone(), run.to_owned());
    f.runtime
        .inner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: run.clone(),
                },
                0,
            )?
            else {
                panic!("the seeded lease must be granted");
            };
            let mut row = orch_core::test_support::make_run();
            row.id = run.clone();
            row.task_id = TASK.into();
            row.agent_id = AGENT.into();
            row.status = RunStatus::Running;
            row.finished_at = None;
            row.pid = Some(identity.pid);
            row.process_start = Some(identity.start.as_str().to_owned());
            unit.create(Entity::Run(Box::new(row)))?;
            let intent = unit.add_intent(&IntentPayload::ProcessStart { run }, 0)?;
            let row = unit.get(EntityKind::Task, TASK)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.status = TaskStatus::InProgress;
            task.attempts = 1;
            task.max_attempts = 3;
            unit.update(Entity::Task(task), row.revision)?;
            let row = unit.get(EntityKind::Agent, AGENT)?.unwrap();
            let Entity::Agent(mut agent) = row.entity else {
                unreachable!()
            };
            agent.status = AgentStatus::Running;
            agent.current_task = Some(TASK.into());
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok((lease, intent))
        })
        .await
        .unwrap()
}

/// An owner built over `root` once every earlier one has let go of its lock.
async fn adopt_after_release(root: &tempfile::TempDir) -> Fixture {
    drop(reacquire(&root.path().join("data")).await);
    Fixture::adopt(root.path()).await
}

/// A matching live identity keeps its own claim across startup (R41), and the
/// stop of the daemon that owns the directory ends it (E761): the helper is
/// stopped under the shared grace, the run is cancelled, the lease released
/// and the task retried, never cancelled. The helper is a real process of its
/// own group, so the signal reaches it alone and nothing else.
#[tokio::test]
async fn startup_keeps_an_identified_helpers_claim_and_the_stop_ends_it() {
    const RUN: &str = "run_live_helper";
    let first = Fixture::new().await;
    first.seed(WorkspaceMode::Shared, MARK).await;
    assert_eq!(first.runtime.shutdown().await.restart_remaining, 0);

    let observer = Observer::of(first.path());
    let helper = Survivor::spawn(&observer);
    let recorded_start = helper.identity.start.as_str().to_owned();
    let (lease, intent) = leave_running(&first, RUN, &helper.identity).await;

    first.runtime.inner.storage.close().await.unwrap();
    let root = first.root.expect("the first owner made the root");
    drop(first.runtime);
    let adopted = Fixture::adopt(root.path()).await;

    // Exercise the lease exclusion without dispatching a second start.
    let competing = adopted
        .runtime
        .inner
        .storage
        .transaction(caller(), Lane::Claims, |unit| {
            unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: "run_competing".into(),
                },
                0,
            )
        })
        .await
        .unwrap();
    assert_eq!(competing, ClaimOutcome::Held(lease.clone()));
    let view = adopted.runtime.inner.storage.read(caller()).await.unwrap();
    assert_eq!(view.read_leases().await.unwrap(), [lease]);
    assert_eq!(view.read_pending_intents(0, 10).await.unwrap(), [intent]);
    let runs = view
        .list(
            &Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(runs.items.len(), 1, "startup created another run");
    drop(view);
    let run = adopted.run(RUN).await.unwrap();
    assert_eq!(run.status, RunStatus::Running);
    assert_eq!(recorded(&run), helper.identity);
    assert!(run.finished_at.is_none());
    assert!(adopted.runtime.inner.work.is_idle());
    assert_eq!(marker(&adopted), None);

    let report = adopted.runtime.shutdown().await;
    assert_eq!(report.restart_remaining, 0, "{report:?}");
    assert_eq!((report.completed, report.failed), (0, 0), "{report:?}");
    assert!(report.workspace_outstanding.is_empty(), "{report:?}");
    assert_eq!(
        helper.ended().await.signal,
        Some(15),
        "the helper was not asked to end"
    );
    drop(adopted);

    // The next start finds nothing to recover: the stop settled the run.
    let settled = adopt_after_release(&root).await;
    let run = settled.run(RUN).await.unwrap();
    assert_eq!(run.status, RunStatus::Cancelled);
    assert!(run.finished_at.is_some());
    assert_eq!(recorded(&run).start.as_str(), recorded_start);
    assert_eq!(settled.leases().await, 0);
    let view = settled.runtime.inner.storage.read(caller()).await.unwrap();
    assert!(view.read_pending_intents(0, 10).await.unwrap().is_empty());
    let retry = view
        .read_retry(TASK)
        .await
        .unwrap()
        .expect("the task is retried");
    assert_eq!((retry.task.as_str(), retry.attempt), (TASK, 2));
    drop(view);
    assert_eq!(settled.task(TASK).await.status, TaskStatus::Retrying);
    let agent = settled.agent(AGENT).await;
    assert_eq!(
        (agent.status, agent.current_task),
        (AgentStatus::Idle, None)
    );
    drop(settled);
    reacquire(&root.path().join("data")).await;
}

/// A live identity the stop cannot act on is kept and reported (E761 B). The
/// recorded process is pid 1 with its true identity: alive, so the start keeps
/// the claim, and one no stop may signal, so the stop leaves the rows and the
/// lease as they are and reports the case. A later start still finds it.
#[tokio::test]
async fn startup_keeps_a_claim_the_stop_cannot_end_and_the_stop_reports_it() {
    const RUN: &str = "run_unstoppable_helper";
    let first = Fixture::new().await;
    first.seed(WorkspaceMode::Shared, MARK).await;
    assert_eq!(first.runtime.shutdown().await.restart_remaining, 0);

    let observer = Observer::of(first.path());
    let init = ProcessIdentity {
        pid: 1,
        start: observer.0.observe(1).unwrap().expect("pid 1 is live"),
    };
    let (lease, _) = leave_running(&first, RUN, &init).await;

    first.runtime.inner.storage.close().await.unwrap();
    let root = first.root.expect("the first owner made the root");
    drop(first.runtime);
    let adopted = Fixture::adopt(root.path()).await;
    assert_eq!(adopted.leases().await, 1);
    assert_eq!(recorded(&adopted.run(RUN).await.unwrap()), init);

    let report = adopted.runtime.shutdown().await;
    assert_eq!(report.restart_remaining, 1, "{report:?}");
    assert_eq!((report.completed, report.failed), (0, 0), "{report:?}");
    assert!(report.workspace_outstanding.is_empty(), "{report:?}");
    drop(adopted);

    // Nothing was written: the next start judges the same claim again.
    let again = adopt_after_release(&root).await;
    assert_eq!(again.leases().await, 1);
    let view = again.runtime.inner.storage.read(caller()).await.unwrap();
    assert_eq!(view.read_leases().await.unwrap(), [lease]);
    drop(view);
    let run = again.run(RUN).await.unwrap();
    assert_eq!(run.status, RunStatus::Running);
    assert!(run.finished_at.is_none());
    assert_eq!(again.task(TASK).await.status, TaskStatus::InProgress);
    assert_eq!(
        again.runtime.shutdown().await.restart_remaining,
        1,
        "the case stays open across stops"
    );
    drop(again);
    reacquire(&root.path().join("data")).await;
}

/// The controller judges what the parent publishes on the one path every test
/// of it shares, and refuses, before anything acts on it: evidence of the
/// earlier write published for the later one (stale), a held write that moved
/// on after it was published (missed), a write armed for a process that is
/// not the helper (wrong helper) and a hold that ran out (expired). In each,
/// cleanup stops the held start through its owner and removes the root.
#[tokio::test]
async fn stale_missed_wrong_and_expired_publications_are_refused_on_the_controller_path() {
    for (fault, phase, name) in [
        (
            "stale-phase",
            Phase::AfterCommitBeforeRelease,
            "after_commit_before_release",
        ),
        (
            "missed-phase",
            Phase::BeforeReceiptCommit,
            "before_receipt_commit",
        ),
        (
            "wrong-helper",
            Phase::BeforeReceiptCommit,
            "before_receipt_commit",
        ),
        (
            "expire-hold",
            Phase::BeforeReceiptCommit,
            "before_receipt_commit",
        ),
    ] {
        let sink = Sink::default();
        let mut parent = Parent::spawn(name, fault, &sink);
        let outcome = parent.judged(phase, WAIT).await;
        let owner_asked = fault != "expire-hold";
        match (fault, outcome) {
            ("stale-phase", Err(Unpublished::Rejected(why))) => {
                assert!(
                    why.contains("not the AfterCommitBeforeRelease write"),
                    "{why}"
                )
            }
            ("missed-phase", Err(Unpublished::Rejected(why))) => {
                assert!(why.contains("not the BeforeReceiptCommit write"), "{why}")
            }
            ("wrong-helper", Err(Unpublished::Rejected(why))) => {
                assert!(why.contains("another helper"), "{why}")
            }
            ("expire-hold", Err(Unpublished::Ended(status))) => {
                assert_eq!(status.code(), Some(HOLD_EXPIRED), "{status:?}")
            }
            (fault, other) => panic!("{fault}: not refused as it must be: {:?}", other.err()),
        }
        let root = parent.root().to_path_buf();
        let closed = parent.close();
        assert!(closed.removed && !root.exists(), "{fault}: {closed:?}");
        assert_eq!(closed.helper, Helper::Gone, "{fault}: {closed:?}");
        if owner_asked {
            // The parent's own owner stopped its held start and answered.
            let answer = closed.owner_stop.as_ref().expect("the owner answered");
            assert_eq!(answer["helper_gone"], true, "{fault}: {answer}");
            assert_eq!(
                closed.status.and_then(|s| s.code()),
                Some(STOPPED_BY_ITS_OWNER),
                "{fault}: {closed:?}"
            );
        } else {
            assert!(closed.owner_stop.is_none(), "{fault}: {closed:?}");
            assert_eq!(closed.status.and_then(|s| s.code()), Some(HOLD_EXPIRED));
        }
        assert!(closed.root_present_when_reaped, "{fault}: {closed:?}");
    }
}

/// The controller's cleanup is the same on every way out, and each is judged
/// from what the cleanup established: a parent that ended before it published,
/// one that never does, one that acquired a helper and then stalled before any
/// publication, a controller that panics while holding that one, and one that
/// panics right after the parent exists. Each parent is terminated and waited,
/// each announced helper is confirmed gone, and only then is the root removed.
#[tokio::test]
async fn the_controller_terminates_and_waits_its_parent_and_removes_its_root_on_every_exit() {
    // Ended before publishing: nothing to terminate, only to reap.
    let sink = Sink::default();
    let mut parent = Parent::spawn("before_receipt_commit", "end-before-publication", &sink);
    let root = parent.root().to_path_buf();
    let error = parent.published(WAIT).await.unwrap_err();
    assert!(
        matches!(error, Unpublished::Ended(status) if status.code() == Some(ENDED_EARLY)),
        "{error:?}"
    );
    let closed = parent.close();
    assert!(closed.removed && closed.root_present_when_reaped && !root.exists());
    assert_eq!(closed.status.and_then(|s| s.code()), Some(ENDED_EARLY));
    assert_eq!(closed.helper, Helper::NeverDispatched);

    // Never publishes, holds nothing: the controller's own bound ends the
    // wait, and the parent is terminated and reaped.
    let sink = Sink::default();
    let mut parent = Parent::spawn("before_receipt_commit", "never-publish", &sink);
    let root = parent.root().to_path_buf();
    let error = parent
        .published(Duration::from_millis(500))
        .await
        .unwrap_err();
    assert!(matches!(error, Unpublished::TimedOut), "{error:?}");
    let closed = parent.close();
    assert!(closed.removed && closed.root_present_when_reaped && !root.exists());
    assert_eq!(
        closed.status.and_then(|s| s.signal()),
        Some(9),
        "{closed:?}"
    );
    assert_eq!(closed.helper, Helper::NeverDispatched);

    let observer_root = fixture_root();
    image(observer_root.path());
    let observer = Observer::of(observer_root.path());

    // Interrupted before publication with resources acquired: the parent holds
    // a launched helper. Cleanup stops that helper through its owner and
    // confirms it gone before anything is removed.
    let sink = Sink::default();
    let mut parent = Parent::spawn("before_receipt_commit", "acquire-then-stall", &sink);
    let root = parent.root().to_path_buf();
    let helper = parent.announced_within(WAIT).await;
    let error = parent
        .published(Duration::from_millis(300))
        .await
        .unwrap_err();
    assert!(matches!(error, Unpublished::TimedOut), "{error:?}");
    assert!(parent.observer.alive(&helper), "the helper is held");
    let closed = parent.close();
    assert!(closed.removed && closed.root_present_when_reaped && !root.exists());
    assert_eq!(closed.owner_stop.as_ref().unwrap()["helper_gone"], true);
    assert_eq!(
        closed.status.and_then(|s| s.code()),
        Some(STOPPED_BY_ITS_OWNER)
    );
    assert_eq!(closed.helper, Helper::Gone);
    assert!(!observer.alive(&helper));

    // The same, through a controller that panics while holding the parent.
    let sink = Sink::default();
    let unwound = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
        let mut parent = Parent::spawn("before_receipt_commit", "acquire-then-stall", &sink);
        parent.announced_within(WAIT).await;
        let error = parent.published(Duration::from_millis(300)).await;
        assert!(matches!(error, Err(Unpublished::TimedOut)), "{error:?}");
        panic!("the controller failed while it held a parent");
    }))
    .await;
    assert!(unwound.is_err());
    let closed = sink
        .lock()
        .unwrap()
        .take()
        .expect("the unwind settled the parent");
    assert!(
        closed.removed && closed.root_present_when_reaped,
        "{closed:?}"
    );
    assert_eq!(closed.owner_stop.as_ref().unwrap()["helper_gone"], true);
    assert_eq!(
        closed.status.and_then(|s| s.code()),
        Some(STOPPED_BY_ITS_OWNER)
    );
    assert_eq!(closed.helper, Helper::Gone);

    // The step right after the child exists fails: the guard already owns it.
    let sink = Sink::default();
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Parent::spawn_then("before_receipt_commit", "never-publish", &sink, true);
    }));
    assert!(unwound.is_err());
    let closed = sink
        .lock()
        .unwrap()
        .take()
        .expect("the unwind settled the parent");
    assert!(
        closed.removed && closed.root_present_when_reaped,
        "{closed:?}"
    );
    assert_eq!(
        closed.status.and_then(|s| s.signal()),
        Some(9),
        "{closed:?}"
    );
}

/// Whether cleanup may remove the root is a function of positive evidence
/// alone: the parent's wait returned and the helper is confirmed gone, or the
/// parent never began the dispatch that launches one. A helper still present,
/// one that could not be observed, one that may exist unannounced and one whose
/// state is unreadable each keep the root, with or without a returned wait.
#[test]
fn the_root_is_removed_only_on_positive_evidence_of_both_the_wait_and_the_helper() {
    let ended = Some(std::process::ExitStatus::from_raw(0));
    for (helper, confirmed) in [
        (Helper::Gone, true),
        (Helper::NeverDispatched, true),
        (Helper::Present, false),
        (Helper::Unobserved("observation failed".into()), false),
        (Helper::MayExist, false),
        (Helper::Unknown("unreadable".into()), false),
    ] {
        assert_eq!(helper.confirmed(), confirmed, "{helper:?}");
        assert_eq!(may_remove(ended, &helper), confirmed, "{helper:?}");
        assert!(
            !may_remove(None, &helper),
            "{helper:?}: an unconfirmed wait keeps the root whatever the helper"
        );
    }
}

/// The parent is lost after its owner launched a helper and before it told
/// anyone which: the helper exists, the guard has no identity to confirm, and
/// the parent had begun the dispatch, so a missing announcement is not
/// evidence of absence. The root is kept and named; the helper ends with its
/// parent, which this test confirms by its own observation before it removes
/// the root by hand.
#[tokio::test]
async fn an_interruption_after_acquisition_and_before_the_announcement_keeps_the_named_root() {
    let observer_root = fixture_root();
    image(observer_root.path());
    let observer = Observer::of(observer_root.path());
    let sink = Sink::default();
    let parent = Parent::spawn("before_receipt_commit", "acquired-then-lost", &sink);
    let root = parent.root().to_path_buf();
    let acquired = parent.control().join("acquired");
    until("the parent acquired its helper", || async {
        acquired.exists()
    })
    .await;
    assert!(!parent.control().join("helper.json").exists());
    // The helper exists, is held, and nobody was told: the parent's own marker
    // names it, and this test's own observation shows it is that live process.
    let helper = identity_of(
        &serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(&acquired).unwrap())
            .unwrap(),
    );
    assert!(observer.alive(&helper));

    let closed = parent.close();
    assert_eq!(
        closed.status.and_then(|s| s.signal()),
        Some(9),
        "{closed:?}"
    );
    assert_eq!(closed.helper, Helper::MayExist, "{closed:?}");
    assert!(
        !closed.removed && closed.kept.as_deref() == Some(root.as_path()) && root.exists(),
        "{closed:?}"
    );
    assert!(closed.owner_stop.is_none(), "{closed:?}");
    observer.gone(&helper).await;
    std::fs::remove_dir_all(&root).unwrap();
}

/// A held parent whose announcement is valid JSON and not an identity (a
/// pid that is no process id, zero, above `i32::MAX`, or a bad start token),
/// which the guard has not yet read, when the controller fails. Cleanup during
/// that unwind is a panic away from aborting the process, and does not panic:
/// it names the announcement as a failure, still asks the owner to stop, kills
/// the parent and waits for it, keeps the root and names it. With the stop
/// failing as well, the parent is killed and waited for all the same.
#[tokio::test]
async fn an_announcement_that_is_not_an_identity_is_named_and_cleanup_goes_on_during_an_unwind() {
    const CONTROLLER_FAILED: &str = "the controller failed while it held a parent";
    let observer_root = fixture_root();
    image(observer_root.path());
    let observer = Observer::of(observer_root.path());
    // Not an identity, each in its own way, and the one the guard is shown.
    for invalid in [
        serde_json::json!({ "root": "/", "helper": { "pid": "forty-two", "start": "x" } }),
        serde_json::json!({ "root": "/", "helper": { "pid": 4_294_967_296_u64, "start": "x" } }),
        // A well-formed number that is not a Linux process id: the observer
        // reports each of these as no such process.
        serde_json::json!({ "root": "/", "helper": { "pid": 0, "start": "x" } }),
        serde_json::json!({ "root": "/", "helper": { "pid": 2_147_483_648_u64, "start": "x" } }),
        serde_json::json!({ "root": "/", "helper": { "pid": 4_294_967_295_u64, "start": "x" } }),
        serde_json::json!({ "root": "/", "helper": { "pid": 1, "start": 7 } }),
        serde_json::json!({ "root": "/", "helper": { "pid": 1, "start": "" } }),
        serde_json::json!({ "root": "/" }),
    ] {
        let why = try_identity_of(&invalid["helper"]).expect_err("not an identity");
        for stop_fails in [false, true] {
            let case = format!("{invalid} stop_fails={stop_fails}");
            let sink = Sink::default();
            let seen = Arc::new(Mutex::new(None));
            let unwound = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
                let mut parent =
                    Parent::spawn("before_receipt_commit", "acquire-then-stall", &sink)
                        .with_faults(Faults {
                            stop: stop_fails,
                            ..Faults::default()
                        });
                // Read the announcement as the test's own observation, never
                // through the guard, so that nothing of it is cached; then
                // replace it with what is not an identity.
                let control = parent.control();
                // Bounded: a stalled setup fails inside this future, so the
                // guard settles and the test ends instead of waiting for ever.
                let started = tokio::time::Instant::now();
                let valid = parent.observe_announcement(WAIT).await.unwrap_or_else(|why| {
                    // These reads are a snapshot after the wait's decision. The
                    // parent can still progress before cleanup takes over.
                    let [dispatching, temporary, published] =
                        ["dispatching", "helper.json.tmp", "helper.json"]
                            .map(|name| std::fs::exists(control.join(name)));
                    panic!(
                        "{case}: {why}; publication snapshot: dispatching={dispatching:?}, temporary={temporary:?}, published={published:?}"
                    );
                });
                let announced_after = started.elapsed();
                // The acquired helper is a live process, observed here by the
                // test itself: the invalid announcement that replaces its
                // identity does not describe it.
                let helper = identity_of(&valid["helper"]);
                *seen.lock().unwrap() = Some((
                    parent.root().to_path_buf(),
                    announced_after,
                    observer.alive(&helper),
                    helper,
                ));
                publish(&control, "helper.json", invalid.clone());
                assert!(parent.helper.is_none(), "the guard cached nothing");
                std::panic::panic_any(CONTROLLER_FAILED);
            }))
            .await;
            let panic = unwound.expect_err("the controller should unwind");
            // A setup panic also runs cleanup. Propagate it with its original
            // diagnostic instead of treating it as the intended unwind.
            if panic.downcast_ref::<&str>() != Some(&CONTROLLER_FAILED) {
                let closed = sink
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                use std::io::Write;
                let _ = writeln!(
                    std::io::stderr(),
                    "{case}: cleanup after unexpected unwind: {closed:?}"
                );
                std::panic::resume_unwind(panic);
            }
            let (root, announced_after, alive, helper) =
                seen.lock().unwrap().take().unwrap_or_else(|| {
                    panic!("{case}: the intended unwind had no helper observation")
                });
            let closed = sink
                .lock()
                .unwrap()
                .take()
                .unwrap_or_else(|| panic!("{case}: the unwind did not settle the parent"));
            let label = format!(
                "{case}: announcement observed after {announced_after:?} (deadline {WAIT:?}), helper alive before unwind: {alive}; {closed:?}"
            );
            assert!(alive, "{label}: the acquired helper was live");
            // The announcement is named, with the decoder's own reason, and the
            // failure is not hidden by the others: the stop either answered or
            // failed by itself.
            assert!(
                closed.errors.first().is_some_and(|error| {
                    error.ends_with(&format!("helper.json: not a helper identity: {why}"))
                }),
                "{label}"
            );
            assert_eq!(closed.errors.len(), 1 + usize::from(stop_fails), "{label}");
            if stop_fails {
                assert_eq!(closed.errors[1], "injected stop failure", "{label}");
                assert!(closed.owner_stop.is_none(), "{label}");
                // Killed, and the wait returned.
                assert_eq!(closed.status.and_then(|s| s.signal()), Some(9), "{label}");
            } else {
                // Still asked to stop, and answered: its owner stopped the
                // helper it held and the parent ended itself, and was waited for.
                assert_eq!(
                    closed
                        .owner_stop
                        .as_ref()
                        .map(|answer| answer["helper_gone"].clone()),
                    Some(true.into()),
                    "{label}"
                );
                assert_eq!(
                    closed.status.and_then(|s| s.code()),
                    Some(STOPPED_BY_ITS_OWNER),
                    "{label}"
                );
            }
            // The helper's absence cannot be confirmed from an announcement
            // that is not an identity: unknown, so the root is kept and named.
            assert!(
                matches!(&closed.helper, Helper::Unknown(why) if why.contains("not a helper identity")),
                "{label}"
            );
            assert!(
                !closed.removed && closed.kept.as_deref() == Some(root.as_path()) && root.exists(),
                "{label}"
            );
            // This test's own observation: the helper ended with its parent.
            observer.gone(&helper).await;
            std::fs::remove_dir_all(&root).unwrap();
        }
    }
}

/// A helper announcement names a positive signed Linux process id: the
/// observer treats zero and every value above `i32::MAX` as no such process,
/// so none of them may become an identity that cleanup could read as absence.
#[test]
fn a_helper_announcement_names_only_a_positive_signed_process_id() {
    for pid in [1_u64, 4242, i32::MAX as u64] {
        let value = serde_json::json!({ "pid": pid, "start": "x" });
        let identity = try_identity_of(&value).expect("a process id");
        assert_eq!(u64::from(identity.pid), pid);
    }
    for pid in [
        serde_json::json!(0),
        serde_json::json!(i32::MAX as u64 + 1),
        serde_json::json!(u32::MAX),
        serde_json::json!(u32::MAX as u64 + 1),
        serde_json::json!(u64::MAX),
        serde_json::json!(-1),
        serde_json::json!(1.5),
        serde_json::json!("1"),
        serde_json::Value::Null,
    ] {
        let why = try_identity_of(&serde_json::json!({ "pid": pid, "start": "x" }))
            .expect_err("not an identity");
        assert!(why.contains("positive signed process id"), "{pid}: {why}");
    }
}

/// The test's own read of an announcement is bounded, ends with the parent and
/// surfaces a read error as the failure it is. A setup that stalls fails inside
/// the future that owns the guard, so the guard settles the parent instead of
/// the test waiting for ever.
#[tokio::test]
async fn the_unguarded_announcement_read_is_bounded_follows_its_parent_and_surfaces_read_errors() {
    // Never announced and the parent still serving: the bound ends the wait,
    // the setup fails, and the unwind kills and waits for the parent and
    // removes a root nothing was ever launched under.
    let sink = Sink::default();
    let seen = Arc::new(Mutex::new(None));
    let started = std::time::Instant::now();
    let unwound = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
        let mut parent = Parent::spawn("before_receipt_commit", "never-publish", &sink);
        // Its own bound ends the read; the outer one only keeps a read that
        // had none from hanging this test.
        let why = tokio::time::timeout(
            Duration::from_secs(10),
            parent.observe_announcement(Duration::from_millis(300)),
        )
        .await
        .expect("the read ended by its own bound")
        .expect_err("nothing is ever announced");
        *seen.lock().unwrap() = Some((parent.root().to_path_buf(), why));
        panic!("setup stalled");
    }))
    .await;
    assert!(unwound.is_err(), "the stalled setup failed");
    assert!(
        started.elapsed() < WAIT,
        "the stalled setup was bounded and settled: {:?}",
        started.elapsed()
    );
    let (root, why) = seen.lock().unwrap().take().unwrap();
    assert!(why.contains("no announcement within"), "{why}");
    let closed = sink.lock().unwrap().take().expect("the unwind settled");
    assert_eq!(
        closed.status.and_then(|s| s.signal()),
        Some(9),
        "{closed:?}"
    );
    assert_eq!(closed.helper, Helper::NeverDispatched, "{closed:?}");
    assert!(closed.removed && closed.errors.is_empty(), "{closed:?}");
    assert!(!root.exists(), "{closed:?}");

    // The parent ends without announcing: the read ends with it, long before
    // its bound, and says so.
    let sink = Sink::default();
    let mut parent = Parent::spawn("before_receipt_commit", "end-before-publication", &sink);
    let started = std::time::Instant::now();
    let why = parent
        .observe_announcement(WAIT)
        .await
        .expect_err("the parent ended");
    assert!(why.contains("the parent ended"), "{why}");
    assert!(started.elapsed() < WAIT / 2, "{:?}", started.elapsed());
    let closed = parent.close();
    assert_eq!(
        closed.status.and_then(|s| s.code()),
        Some(ENDED_EARLY),
        "{closed:?}"
    );
    assert!(closed.removed, "{closed:?}");

    // A read that fails for any other reason than the file not existing yet is
    // that failure, at once, while the parent still serves.
    let sink = Sink::default();
    let mut parent =
        Parent::spawn("before_receipt_commit", "never-publish", &sink).with_faults(Faults {
            stop: true,
            ..Faults::default()
        });
    let root = parent.root().to_path_buf();
    std::fs::create_dir(parent.control().join("helper.json")).unwrap();
    let started = std::time::Instant::now();
    let why = parent
        .observe_announcement(WAIT)
        .await
        .expect_err("an unreadable announcement");
    assert!(why.contains("helper.json"), "{why}");
    assert!(!why.contains("no announcement within"), "{why}");
    assert!(started.elapsed() < WAIT / 2, "{:?}", started.elapsed());
    let closed = parent.close();
    assert_eq!(
        closed.status.and_then(|s| s.signal()),
        Some(9),
        "{closed:?}"
    );
    assert!(
        matches!(&closed.helper, Helper::Unknown(why) if why.contains("helper.json")),
        "{closed:?}"
    );
    assert!(
        !closed.removed && closed.kept.as_deref() == Some(root.as_path()),
        "{closed:?}"
    );
    std::fs::remove_dir_all(&root).unwrap();
}

/// The fixture parent fails to publish after its owner launched a helper, and
/// unwinds. Its own project must survive that unwind, whole, until the
/// controller has confirmed the wait and the helper's absence: the controller
/// looks at the project after the parent has ended and before it cleans up,
/// finds every path the parent recorded at acquisition, and cleanup then keeps
/// and names the root, because nothing was announced to confirm the helper by.
#[tokio::test]
async fn a_publication_error_after_acquisition_keeps_the_whole_project_through_the_childs_unwind() {
    let observer_root = fixture_root();
    image(observer_root.path());
    let observer = Observer::of(observer_root.path());
    let sink = Sink::default();
    let mut parent = Parent::spawn("before_receipt_commit", "publication-fails", &sink);
    let root = parent.root().to_path_buf();
    let acquired = parent.control().join("acquired");
    until("the parent acquired its helper", || async {
        acquired.exists()
    })
    .await;
    let marker: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&acquired).unwrap()).unwrap();
    let helper = identity_of(&marker);
    let project = PathBuf::from(marker["root"].as_str().unwrap());
    let recorded: Vec<String> = marker["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry.as_str().unwrap().to_owned())
        .collect();
    assert!(project.starts_with(&root), "the project is under the root");
    assert!(
        ["base", "canary", ".git", "held-image", "data", "obs"]
            .iter()
            .all(|name| recorded.iter().any(|entry| entry == name)),
        "{recorded:?}"
    );

    // The parent fails to publish and unwinds to its end. The successful
    // `try_wait` below is what reports (and reaps) that end; the project check
    // after it still precedes the guard's cleanup and any confirmation of the
    // helper's absence, which is the interval the project must survive. Retention
    // earlier, while the parent unwound, follows from its ownership transfer
    // (`keep_root`) by inspection and is not asserted here.
    let ended = parent.published(WAIT).await.unwrap_err();
    assert!(
        matches!(ended, Unpublished::Ended(status) if !status.success()),
        "{ended:?}"
    );
    assert!(!parent.control().join("helper.json").exists());
    let after = listing(&project);
    let lost: Vec<_> = recorded
        .iter()
        .filter(|entry| after.binary_search(entry).is_err())
        .collect();
    assert!(lost.is_empty(), "the child's unwind removed {lost:?}");
    assert_eq!(
        std::fs::read(project.join("canary")).unwrap(),
        b"outside-canary"
    );

    let closed = parent.close();
    assert_eq!(closed.helper, Helper::MayExist, "{closed:?}");
    assert!(closed.status.is_some(), "{closed:?}");
    assert!(
        !closed.removed && closed.kept.as_deref() == Some(root.as_path()),
        "{closed:?}"
    );
    let kept = listing(&project);
    assert!(
        recorded
            .iter()
            .all(|entry| kept.binary_search(entry).is_ok()),
        "the kept root lost paths"
    );
    observer.gone(&helper).await;
    std::fs::remove_dir_all(&root).unwrap();
}

/// Each cleanup step fails on its own and the others still run; a root whose
/// confirmation failed is kept and named, one whose confirmation did not need
/// the failed step is removed, and none of it panics, including during the
/// unwind of a controller that failed.
#[tokio::test]
async fn each_cleanup_step_survives_the_failure_of_the_others_and_none_panics() {
    let observer_root = fixture_root();
    image(observer_root.path());
    let observer = Observer::of(observer_root.path());
    let held = |faults: Faults, sink: &Sink| {
        Parent::spawn("before_receipt_commit", "acquire-then-stall", sink).with_faults(faults)
    };

    // The owner stop fails: the parent is terminated, waited for and the
    // helper confirmed gone anyway, so the root is removed.
    let sink = Sink::default();
    let mut parent = held(
        Faults {
            stop: true,
            ..Faults::default()
        },
        &sink,
    );
    let root = parent.root().to_path_buf();
    let helper = parent.announced_within(WAIT).await;
    let closed = parent.close();
    assert_eq!(closed.errors, ["injected stop failure"], "{closed:?}");
    assert!(closed.owner_stop.is_none());
    assert_eq!(
        closed.status.and_then(|s| s.signal()),
        Some(9),
        "{closed:?}"
    );
    assert_eq!(closed.helper, Helper::Gone);
    assert!(closed.removed && closed.kept.is_none() && !root.exists());
    assert!(!observer.alive(&helper));

    // The helper cannot be observed: the parent was stopped through its owner
    // and reaped, but nothing confirms the helper, so the root is kept.
    let sink = Sink::default();
    let mut parent = held(
        Faults {
            observe: true,
            ..Faults::default()
        },
        &sink,
    );
    let root = parent.root().to_path_buf();
    let helper = parent.announced_within(WAIT).await;
    let closed = parent.close();
    assert!(
        matches!(&closed.helper, Helper::Unobserved(why) if why == "injected observation failure"),
        "{closed:?}"
    );
    assert_eq!(
        closed.status.and_then(|s| s.code()),
        Some(STOPPED_BY_ITS_OWNER)
    );
    assert!(!closed.removed && closed.kept.as_deref() == Some(root.as_path()) && root.exists());
    observer.gone(&helper).await;
    std::fs::remove_dir_all(&root).unwrap();

    // Every wait for the parent fails: each is recorded and retried, the
    // parent stays unconfirmed and the root is kept. The parent is still
    // held by the guard, which this test then reaps by hand.
    let sink = Sink::default();
    let mut parent = held(
        Faults {
            wait: usize::MAX,
            ..Faults::default()
        },
        &sink,
    );
    let root = parent.root().to_path_buf();
    let helper = parent.announced_within(WAIT).await;
    let closed = parent.settle().expect("settled once");
    assert!(closed.status.is_none(), "{closed:?}");
    assert!(
        closed.errors.len() >= 3
            && closed
                .errors
                .iter()
                .all(|why| why == "injected wait failure"),
        "{closed:?}"
    );
    assert!(!closed.removed && closed.kept.as_deref() == Some(root.as_path()) && root.exists());
    assert!(parent.settle().is_none(), "cleanup is idempotent");
    parent.child.as_mut().unwrap().wait().unwrap();
    observer.gone(&helper).await;
    std::fs::remove_dir_all(&root).unwrap();

    // A controller that fails while the stop, the observation and the first
    // wait all fail: the cleanup during that unwind does not panic (which
    // would abort), tries the wait again and succeeds, and keeps the root
    // because the helper stays unconfirmed.
    let sink = Sink::default();
    let announced = Arc::new(Mutex::new(None));
    let unwound = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
        let mut parent = held(
            Faults {
                stop: true,
                observe: true,
                wait: 1,
            },
            &sink,
        );
        *announced.lock().unwrap() = Some((
            parent.root().to_path_buf(),
            parent.announced_within(WAIT).await,
        ));
        panic!("the controller failed while it held a parent");
    }))
    .await;
    assert!(unwound.is_err());
    let (root, helper) = announced.lock().unwrap().take().unwrap();
    let closed = sink
        .lock()
        .unwrap()
        .take()
        .expect("the unwind settled the parent");
    assert_eq!(
        closed.status.and_then(|s| s.signal()),
        Some(9),
        "{closed:?}"
    );
    assert_eq!(
        closed.errors,
        ["injected stop failure", "injected wait failure"],
        "{closed:?}"
    );
    assert!(matches!(closed.helper, Helper::Unobserved(_)), "{closed:?}");
    assert!(!closed.removed && closed.kept.as_deref() == Some(root.as_path()) && root.exists());
    observer.gone(&helper).await;
    std::fs::remove_dir_all(&root).unwrap();
}

/// A receipt whose COMMIT is reported as unknown, held at its own writer job and
/// then let go with the next COMMIT armed to fail after it ran. The start rereads
/// a fresh snapshot and releases only if every stored fact is the receipt it
/// wrote: the next held write is then the release check, with the helper still
/// held. A receipt that was rolled back is a snapshot that does not match, and
/// the original helper is aborted unreleased.
#[tokio::test]
async fn an_ambiguous_receipt_releases_only_after_the_fresh_snapshot_matches_exactly() {
    // The receipt committed and its answer was lost.
    let (f, mut hooks) = Fixture::hooked().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let (job, held) = hold_start(
        &f,
        &mut hooks,
        &observer,
        "committed-unknown",
        Phase::BeforeReceiptCommit,
    )
    .await;
    hooks.faults.arm(CommitFault::CommittedUnknown).unwrap();
    held.read.pass().unwrap();
    let check = hooks.writer_read().await;
    let seen = Seen::look(&f, &observer, &held.helper, &check).await;
    witness(Phase::AfterCommitBeforeRelease, &seen).unwrap();
    hooks.script.disarm();
    check.pass().unwrap();
    let completion = finished(job).await;
    assert_eq!(
        settled(&completion),
        Settled::Finished(Finish::Committed),
        "{completion:?}"
    );
    assert_eq!(marker(&f), Some(held.helper.pid.to_string()));
    assert_eq!(recorded(&f.run("run_0000001").await.unwrap()), held.helper);
    f.runtime.shutdown().await;

    // The receipt was rolled back and its answer was lost.
    let (f, mut hooks) = Fixture::hooked().await;
    let observer = Observer::of(f.path());
    f.seed(WorkspaceMode::Worktree, MARK).await;
    let (job, held) = hold_start(
        &f,
        &mut hooks,
        &observer,
        "rolled-back-unknown",
        Phase::BeforeReceiptCommit,
    )
    .await;
    hooks.faults.arm(CommitFault::RolledBackUnknown).unwrap();
    hooks.script.disarm();
    held.read.pass().unwrap();
    let completion = finished(job).await;
    // The start's failure is settled by its finish (E753 O-1): the run is
    // Failed with the unknown COMMIT as its error.
    expect(&completion, &Settled::Finished(Finish::Committed)).unwrap();
    assert!(
        !observer.alive(&held.helper),
        "the original helper was aborted"
    );
    assert_eq!(marker(&f), None);
    let run = f.run("run_0000001").await.unwrap();
    assert_eq!((run.status, run.pid), (RunStatus::Failed, None));
    assert!(
        run.error
            .as_deref()
            .is_some_and(|error| error.ends_with("daemon write did not commit")),
        "{run:?}"
    );
    assert_eq!(f.leases().await, 0);
    f.runtime.shutdown().await;
}

/// The release check's own COMMIT reported as unknown, whether it ran or not, is
/// never a reason to release: the original helper is aborted, unreleased, and
/// the failed run is settled by its finish.
#[tokio::test]
async fn an_ambiguous_release_check_never_releases_the_original_helper() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (f, mut hooks) = Fixture::hooked().await;
        let observer = Observer::of(f.path());
        f.seed(WorkspaceMode::Worktree, MARK).await;
        let (job, held) = hold_start(
            &f,
            &mut hooks,
            &observer,
            "ambiguous-check",
            Phase::AfterCommitBeforeRelease,
        )
        .await;
        witness(Phase::AfterCommitBeforeRelease, &held.seen).unwrap();
        hooks.faults.arm(fault).unwrap();
        hooks.script.disarm();
        held.read.pass().unwrap();
        let completion = finished(job).await;
        // The start's failure is settled by its finish (E753 O-1): the run
        // is Failed with the unknown COMMIT as its error.
        expect(&completion, &Settled::Finished(Finish::Committed))
            .unwrap_or_else(|e| panic!("{fault:?}: {e}"));
        assert!(!observer.alive(&held.helper), "{fault:?}");
        assert_eq!(marker(&f), None, "{fault:?}: the agent never ran");
        // The committed receipt is the process the controller saw held.
        let run = f.run("run_0000001").await.unwrap();
        assert_eq!(recorded(&run), held.helper);
        assert!(
            run.error
                .as_deref()
                .is_some_and(|error| error.ends_with("daemon write did not commit")),
            "{fault:?}: {run:?}"
        );
        f.runtime.shutdown().await;
    }
}

/// R128 and R139 at the startup save: an unknown COMMIT is read back, under the
/// seal of an admitted stop too, and is never answered with the refusal of the
/// writer's cutoff.
#[tokio::test]
async fn an_unknown_startup_commit_is_not_reported_as_refused() {
    let (f, hooks) = Fixture::hooked().await;
    let saved = f
        .runtime
        .inner
        .storage
        .saved_dispatch(caller())
        .expect("the owner's switch");
    f.runtime.stop_seal()(tokio::time::Instant::now());

    // Committed, the answer lost: saved.
    hooks
        .faults
        .arm(CommitFault::CommittedUnknown)
        .expect("arm the next COMMIT");
    let startup = f
        .runtime
        .start_dispatch(false, Some(true))
        .await
        .expect("read back as saved");
    assert!(startup.enabled);
    assert_eq!(saved.load().await.expect("the saved state"), Some(true));

    // Rolled back, the answer lost: not committed, under its own name.
    hooks
        .faults
        .arm(CommitFault::RolledBackUnknown)
        .expect("arm the next COMMIT");
    let error = f
        .runtime
        .start_dispatch(false, Some(false))
        .await
        .expect_err("read back as not committed")
        .to_string();
    assert!(error.contains("daemon write did not commit"), "{error}");
    assert_eq!(saved.load().await.expect("the saved state"), Some(true));
    drop(saved);
    f.runtime.shutdown().await;

    // The control: the refusal of a spent cutoff reads differently.
    let (f, _hooks) = Fixture::hooked().await;
    let admitted = tokio::time::Instant::now()
        .checked_sub(STOP_DRAIN)
        .expect("the clock is past one drain");
    f.runtime.stop_seal()(admitted);
    let refused = f
        .runtime
        .start_dispatch(false, Some(true))
        .await
        .expect_err("queued past the cutoff")
        .to_string();
    assert!(refused.contains("SQLite writer is closed"), "{refused}");
    f.runtime.shutdown().await;
}

/// R44 and R139 at the served runtime's local entry.
mod entry {
    use super::*;

    impl Fixture {
        /// The answer to a local request, or to the owner's own. A job frees
        /// its task only once it is joined, so a busy task is asked again.
        async fn answer(&self, key: &str, explicit: bool, owner: bool) -> NativeCompletion {
            let job = tokio::time::timeout(WAIT, async {
                loop {
                    let mut request = self.request(TASK, AGENT, key);
                    request.explicit = explicit;
                    let admitted = if owner {
                        self.runtime.dispatch_for_owner(&caller(), request).await
                    } else {
                        self.runtime.dispatch(request).await
                    };
                    match admitted {
                        Ok(job) => break job,
                        Err(error) if format!("{error:?}").contains("Stopped") => {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        Err(error) => panic!("not admitted: {error:?}"),
                    }
                }
            })
            .await
            .expect("the task becomes free");
            finished(job).await
        }

        /// Nothing was given out: the rows stand as `before` had them, with no
        /// lease and no run.
        async fn assert_nothing_given_out(&self, before: &Fields) {
            let now = self.fields().await;
            assert_eq!(now.intent, None);
            assert_eq!(now.task, before.task);
            assert_eq!(now.agent, before.agent);
            assert_eq!(self.leases().await, 0);
            assert!(self.run("run_0000001").await.is_none());
        }
    }

    #[tokio::test]
    async fn while_dispatch_is_off_only_the_owners_start_runs() {
        let f = Fixture::new().await;
        f.seed(WorkspaceMode::Shared, "exit 0").await;
        save_dispatch(&f.runtime, false).await;
        let before = f.fields().await;
        // `explicit` selects task statuses and is no override. The second body
        // is no conflict, so the first refusal stored no receipt.
        for explicit in [false, true] {
            let refused = f.answer("off", explicit, false).await;
            assert_eq!(refused.block_kind(), Some("switched_off"), "{explicit}");
        }
        let task_principal = Caller {
            principal: Principal::Task {
                identity: "agent".into(),
                task: TASK.into(),
                run: "run_holder".into(),
                lineage: "synthetic-lineage".into(),
                epoch: 1,
            },
            ..caller()
        };
        let other_project = Caller {
            project: "another".into(),
            ..caller()
        };
        for outsider in [task_principal, other_project] {
            let request = f.request(TASK, AGENT, "off");
            let refused = f.runtime.dispatch_for_owner(&outsider, request).await;
            assert!(refused.is_err(), "{outsider:?}");
        }
        f.assert_nothing_given_out(&before).await;

        let owned = f.answer("off", false, true).await;
        assert!(!owned.blocked() && !owned.failed(), "{owned:?}");
        assert!(f.run("run_0000001").await.is_some());
        // Its receipt replays to a local request while dispatch is still off.
        let replayed = f.answer("off", false, false).await;
        assert!(replayed.replayed(), "{replayed:?}");
        let report = f.runtime.shutdown().await;
        assert_eq!(report.failed, 0);
    }

    #[tokio::test]
    async fn a_damaged_state_refuses_the_owner_too_and_a_missing_one_is_off() {
        let f = Fixture::new().await;
        f.seed(WorkspaceMode::Shared, "exit 0").await;
        let data = f.runtime.inner.directory.upgrade().expect("the held data");
        let connection = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a second writer connection");
        let before = f.fields().await;

        let damaged = connection
            .execute(
                "UPDATE daemon_config SET value = 'bad' WHERE key = 'dispatch'",
                [],
            )
            .expect("the row is damaged");
        assert_eq!(damaged, 1);
        for owner in [false, true] {
            let refused = f.answer("damaged", false, owner).await;
            assert_eq!(refused.block_kind(), Some("switch_unreadable"), "{owner}");
        }
        f.assert_nothing_given_out(&before).await;

        let removed = connection
            .execute("DELETE FROM daemon_config WHERE key = 'dispatch'", [])
            .expect("the row is removed");
        assert_eq!(removed, 1);
        let refused = f.answer("never-saved", false, false).await;
        assert_eq!(refused.block_kind(), Some("switched_off"));
        f.assert_nothing_given_out(&before).await;
        let owned = f.answer("never-saved", false, true).await;
        assert!(!owned.blocked() && !owned.failed(), "{owned:?}");
        drop(connection);
        drop(data);
        let report = f.runtime.shutdown().await;
        assert_eq!(report.failed, 0);
    }

    #[tokio::test]
    async fn off_saved_while_a_start_waits_at_the_claim_gate_refuses_it() {
        let f = Fixture::new().await;
        f.seed(WorkspaceMode::Shared, "exit 0").await;
        let before = f.fields().await;
        let gate = f.runtime.inner.lifecycle.hold_claim_gate().await;
        let job = f.dispatch("raced").await;
        save_dispatch(&f.runtime, false).await;
        drop(gate);
        let refused = finished(job).await;
        assert_eq!(refused.block_kind(), Some("switched_off"));
        f.assert_nothing_given_out(&before).await;

        // The control: the same key starts once dispatch is on.
        save_dispatch(&f.runtime, true).await;
        let started = f.answer("raced", false, false).await;
        assert!(!started.blocked() && !started.failed(), "{started:?}");
        let report = f.runtime.shutdown().await;
        assert_eq!(report.failed, 0);
    }

    #[tokio::test]
    async fn a_spent_retry_is_not_exhausted_while_dispatch_is_off() {
        let f = Fixture::new().await;
        f.runtime
            .inner
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = TASK.into();
                task.status = TaskStatus::Retrying;
                task.attempts = 3;
                task.max_attempts = 3;
                task.assignee = None;
                task.workspace_mode = Some(WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = AGENT.into();
                agent.adapter = "shell".into();
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some("exit 0".into());
                unit.create(Entity::Agent(Box::new(agent)))?;
                Ok(())
            })
            .await
            .expect("the spent task is seeded");
        save_dispatch(&f.runtime, false).await;
        let before = f.fields().await;
        let refused = f.answer("spent", false, false).await;
        assert_eq!(refused.block_kind(), Some("switched_off"));
        f.assert_nothing_given_out(&before).await;

        // The control: with dispatch on, the same request records the failure.
        save_dispatch(&f.runtime, true).await;
        f.answer("spent", false, false).await;
        assert_eq!(f.task(TASK).await.status, TaskStatus::Failed);
        let _ = f.runtime.shutdown().await;
    }

    #[tokio::test]
    async fn past_the_writer_cutoff_the_local_entry_serves_the_stored_receipt_only() {
        let f = Fixture::new().await;
        f.seed(WorkspaceMode::Shared, "exit 0").await;
        let ran = f.answer("cut", false, false).await;
        assert!(!ran.blocked() && !ran.failed(), "{ran:?}");
        let admitted = tokio::time::Instant::now()
            .checked_sub(STOP_DRAIN)
            .expect("a monotonic clock older than the drain");
        f.runtime.seal(admitted);

        let replayed = f.answer("cut", false, false).await;
        assert!(replayed.replayed(), "{replayed:?}");
        let mut changed = f.request(TASK, AGENT, "cut");
        changed.explicit = true;
        let conflict = f
            .runtime
            .dispatch(changed)
            .await
            .err()
            .expect("a changed body is a conflict");
        assert!(
            format!("{conflict:?}").contains("RequestKeyConflict"),
            "{conflict:?}"
        );
        // Nothing is inferred of a key with no receipt: the writer's refusal.
        let fresh = f
            .runtime
            .dispatch(f.request(TASK, AGENT, "fresh"))
            .await
            .err()
            .expect("the writer is closed");
        assert!(
            format!("{fresh:?}").contains("SQLite writer is closed"),
            "{fresh:?}"
        );
        let _ = f.runtime.shutdown().await;
    }
}
