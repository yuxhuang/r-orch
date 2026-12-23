#![cfg(feature = "testing")]
//! The commit-triggered dispatch wake (T3; spec R16, ruling 10.9, brief D6,
//! ruling 14.4), observed from outside the dispatch loop.
//!
//! The daemon's periodic poll is configured to 60 s, so anything that happens
//! within a second or two of a client's write was caused by the wake, not by
//! the poll. A *tick* is observed as the engine's `orchestrator:tick` bus event
//! (every completed automatic tick emits exactly one); launches are observed
//! at a fake process manager (`ORCH_TASK_ID` of each spawn). The deterministic
//! vectors run on Tokio's paused clock: while the daemon is idle the runtime
//! jumps straight to the next timer, so "the tick happened 500 ms after the
//! commit" is exact and nothing sleeps. A wake that does not exist shows as
//! the 5-second bound of the wait expiring first.
//!
//! Vectors (D6): launch after the 500 ms wake, not the 60 s poll; N = 100
//! commits in one window = exactly one wake tick; writes during that tick = at
//! most one follow-up; continuous traffic cannot postpone the first wake and
//! ticks over T are bounded by `1 + ceil(T / 500 ms)`; a tick that finds
//! nothing to do does not wake itself; commits with dispatch OFF do not tick
//! and never switch it on; a pause decided before the wake keeps its tasks
//! unlaunched; a pre-launch failure keeps its back-off however many wakes;
//! the periodic tick still runs; and a collector/completion *spawned by a
//! tick* wakes the scheduler (ruling 14.4).

use orch_core::process::{
    ExitNotifier, ExitOutcome, ExitSignal, ProcessManager, Signal, SpawnOptions, SpawnedChild,
};
use orch_daemon::DispatchMode;
use orch_daemon::testing::DaemonHarness;
use orch_domain::{OrchestratorEvent, TaskStatus};
use orch_engine::events::EventSubscription;
use serde_json::{Value, json};
use std::cell::Cell;
use std::collections::HashSet;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream};
use tokio::sync::oneshot;
use tokio::time::Instant;

#[macro_use]
mod support;
use support::{Raw, TestClock, ok};

/// The only way a wake can be told from the poll: the poll is far away.
const POLL_MS: u64 = 60_000;
/// How long a wake may take in these vectors: 500 ms plus scheduling slack.
const WAKE_BOUND: Duration = Duration::from_secs(5);
/// The deadline of each observed step of a real-time vector on a loaded host.
/// It must stay well under [`POLL_MS`]: only then is a step reached inside it
/// the wake's doing.
const TICK_BOUND: Duration = Duration::from_secs(30);
/// The seconds `capture_test_output` lets the child process run before it kills
/// it with no assertion message. The limit is private to
/// `src/testing/output.rs`, so it is mirrored here and must follow it.
const PARENT_LIMIT_SECS: u64 = 60;
/// Seconds of the parent's limit kept back for the stall report: building it,
/// writing it to stderr, the panic and the unwind after it. Nothing else runs
/// between a stalled wait and the panic: no store read, no socket request, no
/// other I/O that could outlast the reserve.
const REPORT_RESERVE_SECS: u64 = 15;
/// Each milestone wait of the real-time vector ends by this long after the test
/// body began, whatever its own step bound says, so that the stall report is
/// built and the panic is raised while the parent is still waiting. The budget
/// is counted from entry to the test body in the child process; the child's
/// own start-up before that is not covered.
///
/// It caps only the waits that call [`step_deadline`] or [`capped`], the
/// writers' one cutoff among them. It does not cover the fixture, settling and
/// agent creation before the task is created (they also count against it), the
/// two 1.5 s quiet windows, or the shutdown after the last milestone. A stall
/// in any of those can still outlast the parent's limit without a report.
const VECTOR_BUDGET: Duration = Duration::from_secs(PARENT_LIMIT_SECS - REPORT_RESERVE_SECS);

// ---------------------------------------------------------------------------
// Stall reporting for the real-time vector
// ---------------------------------------------------------------------------

/// Which limit ended a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Limit {
    /// The wait's own [`TICK_BOUND`] from the previous milestone.
    Step,
    /// The [`VECTOR_BUDGET`] from the start of the test body.
    Vector,
}

impl std::fmt::Display for Limit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Limit::Step => write!(f, "limit reached: the step bound of {TICK_BOUND:?}"),
            Limit::Vector => write!(
                f,
                "limit reached: the vector budget of {VECTOR_BUDGET:?} from the start of the test"
            ),
        }
    }
}

/// The deadline of a milestone wait that began at `since` in a test body that
/// began at `began`: the step bound, unless the vector budget ends first. A
/// step that begins late is therefore cut by the budget, not by the step bound
/// (a step beginning 30 s in would otherwise run to 60 s, the parent's kill).
fn step_deadline(began: Instant, since: Instant) -> (Instant, Limit) {
    let step = since + TICK_BOUND;
    let vector = began + VECTOR_BUDGET;
    if vector < step {
        (vector, Limit::Vector)
    } else {
        (step, Limit::Step)
    }
}

/// The deadline of a setup wait of at most `within`, never past the vector budget.
fn capped(began: Instant, within: Duration) -> Instant {
    (Instant::now() + within).min(began + VECTOR_BUDGET)
}

/// What a stalled wait reports. It is built only from what the test process
/// already holds in memory.
struct Stall<'a> {
    why: &'a str,
    next: &'a str,
    after: &'a str,
    limit: Limit,
    elapsed: Duration,
    skipped: u64,
    ticks_seen: usize,
    task: &'a str,
    spawns: usize,
    trace: &'a [String],
}

impl std::fmt::Display for Stall<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: {} never came within the bound of {}; {}; {:?} into the test; events skipped \
             by this subscriber so far: {}; ticks seen: {}; spawns of {}: {}; trace: [{}]",
            self.why,
            self.next,
            self.after,
            self.limit,
            self.elapsed,
            self.skipped,
            self.ticks_seen,
            self.task,
            self.spawns,
            self.trace.join("; ")
        )
    }
}

// ---------------------------------------------------------------------------
// A fake process manager that records launches and holds exits
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Scripted {
    /// Children exit only when [`Scripted::release`] says so.
    hold: bool,
    /// Refuse spawns that carry no task id (the `git` probes of workspace
    /// preparation), as a machine without git would.
    refuse_probes: bool,
    /// Block inside `spawn` until [`Scripted::open_gate`] (a tick in flight).
    gated: bool,
    /// Gate the external effort probe instead of the permit-held task spawn.
    probe_gate: bool,
    gate: (Mutex<bool>, Condvar),
    entered: tokio::sync::Notify,
    spawns: Mutex<Vec<String>>,
    held: Mutex<Vec<(String, u32, ExitNotifier)>>,
    alive: Mutex<HashSet<u32>>,
    pids: AtomicU32,
}

impl Scripted {
    fn launches_of(&self, task: &str) -> usize {
        self.spawns
            .lock()
            .unwrap()
            .iter()
            .filter(|spawned| spawned.as_str() == task)
            .count()
    }

    /// Task launches (spawns carrying a task id; adapter probes carry none).
    fn launches(&self) -> usize {
        self.spawns
            .lock()
            .unwrap()
            .iter()
            .filter(|task| !task.is_empty())
            .count()
    }

    /// A kill ends the child: its exit signal fires, as a real reaper's would.
    fn end(&self, pid: u32) {
        self.alive.lock().unwrap().remove(&pid);
        for (_, held_pid, notifier) in self.held.lock().unwrap().iter() {
            if *held_pid == pid {
                notifier.notify(ExitOutcome {
                    code: None,
                    signal: Some(15),
                });
            }
        }
    }

    /// Let the held child of `task` exit successfully.
    fn release(&self, task: &str) {
        for (id, pid, notifier) in self.held.lock().unwrap().iter() {
            if id == task {
                self.alive.lock().unwrap().remove(pid);
                notifier.notify(ExitOutcome {
                    code: Some(0),
                    signal: None,
                });
            }
        }
    }

    fn open_gate(&self) {
        *self.gate.0.lock().unwrap() = true;
        self.gate.1.notify_all();
    }
}

/// A failed assertion must not leave the runtime worker blocked in `spawn`.
struct OpenOnDrop(Arc<Scripted>);
impl Drop for OpenOnDrop {
    fn drop(&mut self) {
        self.0.open_gate();
    }
}

#[async_trait::async_trait]
impl ProcessManager for Scripted {
    fn is_alive(&self, pid: u32) -> bool {
        self.alive.lock().unwrap().contains(&pid)
    }
    fn kill(&self, pid: u32, _: Signal) {
        self.end(pid);
    }
    async fn kill_with_grace(&self, pid: u32, _: Duration) {
        self.end(pid);
    }
    fn spawn(
        &self,
        command: &str,
        args: &[String],
        opts: SpawnOptions,
    ) -> orch_core::Result<SpawnedChild> {
        let task = opts.env.get("ORCH_TASK_ID").cloned().unwrap_or_default();
        let probe = command == "opencode" && (args == ["--version"] || args == ["run", "--help"]);
        if self.probe_gate && probe {
            if args == ["--version"] {
                self.entered.notify_one();
                tokio::task::block_in_place(|| {
                    let mut open = self.gate.0.lock().unwrap();
                    while !*open {
                        open = self.gate.1.wait(open).unwrap();
                    }
                });
            }
            return Ok(SpawnedChild {
                pid: 50_000 + self.pids.fetch_add(1, Ordering::SeqCst),
                stdout: Some(Box::new(std::io::Cursor::new(if args == ["--version"] {
                    b"opencode v2.1.2".to_vec()
                } else {
                    b"--model provider/model#variant".to_vec()
                }))),
                stderr: None,
                stdin: None,
                exit: ExitSignal::resolved(ExitOutcome {
                    code: Some(0),
                    signal: None,
                }),
            });
        }
        self.spawns.lock().unwrap().push(task.clone());
        if self.refuse_probes && task.is_empty() {
            return Err(orch_core::Error::other("no git in this test"));
        }
        if self.gated && !self.probe_gate {
            self.entered.notify_one();
            tokio::task::block_in_place(|| {
                let mut open = self.gate.0.lock().unwrap();
                while !*open {
                    open = self.gate.1.wait(open).unwrap();
                }
            });
        }
        let pid = 50_000 + self.pids.fetch_add(1, Ordering::SeqCst);
        let exit = if self.hold {
            let (notifier, exit) = ExitSignal::channel();
            self.alive.lock().unwrap().insert(pid);
            self.held.lock().unwrap().push((task, pid, notifier));
            exit
        } else {
            ExitSignal::resolved(ExitOutcome {
                code: Some(0),
                signal: None,
            })
        };
        Ok(SpawnedChild {
            pid,
            stdout: Some(Box::new(std::io::Cursor::new(Vec::new()))),
            stderr: None,
            stdin: None,
            exit,
        })
    }
}

// ---------------------------------------------------------------------------
// The fixture
// ---------------------------------------------------------------------------

struct Fx {
    daemon: DaemonHarness,
    raw: Raw,
    bus: EventSubscription,
    pm: Arc<Scripted>,
    clock: Arc<TestClock>,
    /// Automatic ticks seen so far (see [`Fx::ticks`]).
    seen: usize,
    _project: tempfile::TempDir,
}

async fn fixture(dispatch: DispatchMode, pm: Scripted) -> Fx {
    use orch_core::storage::ConfigStore;
    use std::os::unix::fs::DirBuilderExt;
    let project = tempfile::tempdir().unwrap();
    let root = project.path().canonicalize().unwrap();
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(root.join(".orchestry"))
        .unwrap();
    let mut config = orch_domain::default_config();
    config.scheduling.poll_interval_ms = POLL_MS;
    orch_infra::storage::FileConfigStore::new(orch_infra::storage::Paths::new(&root))
        .write(&config)
        .await
        .unwrap();
    let pm = Arc::new(pm);
    let clock = TestClock::new();
    let daemon = DaemonHarness::builder()
        .clock(clock.clone())
        .maintenance_timer(false)
        .dispatch(dispatch)
        .processes(pm.clone() as Arc<dyn ProcessManager>)
        .isolated_fake_spawns()
        .start_in(&root)
        .await
        .unwrap();
    let bus = daemon.engine().events.subscribe();
    let raw = Raw::session(&daemon, "cli", "normal").await;
    Fx {
        daemon,
        raw,
        bus,
        pm,
        clock,
        seen: 0,
        _project: project,
    }
}

fn is_tick(event: &OrchestratorEvent) -> bool {
    matches!(event, OrchestratorEvent::OrchestratorTick { .. })
}

impl Fx {
    /// Total automatic ticks completed so far.
    fn ticks(&mut self) -> usize {
        self.seen += self
            .bus
            .try_drain()
            .iter()
            .filter(|event| is_tick(event))
            .count();
        self.seen
    }

    /// Wait (virtual time) for one more tick; `None` if none within `within`.
    async fn next_tick(&mut self, within: Duration) -> Option<Instant> {
        let before = self.ticks();
        let wait = async {
            loop {
                match self.bus.recv().await {
                    Some(event) if is_tick(&event) => return,
                    Some(_) => {}
                    None => std::future::pending::<()>().await,
                }
            }
        };
        match tokio::time::timeout(within, wait).await {
            Ok(()) => {
                self.seen = before + 1;
                Some(Instant::now())
            }
            Err(_) => None,
        }
    }

    /// Let the wake that the fixture's own setup commits armed run, so a
    /// vector starts from an idle scheduler. Best effort: with no wake it
    /// simply times out and the vector's own assertion reports the absence.
    async fn settle(&mut self) {
        let _ = self.next_tick(WAKE_BOUND).await;
        // Anything else that completed meanwhile is part of the baseline.
        let _ = self.ticks();
    }

    async fn agent(&mut self, name: &str, workspace_mode: &str) -> String {
        let reply = self
            .raw
            .request(
                1_000_300,
                "agent.create",
                json!({
                    "name": name,
                    "adapter": "shell",
                    "command": "exit 0",
                    "approval_policy": "auto",
                    "workspace_mode": workspace_mode,
                    "env": [
                        {"name": "HOME", "value": self.daemon.project_root().to_str().unwrap()},
                        {"name": "PATH", "value": "/usr/bin:/bin"},
                    ],
                }),
            )
            .await;
        ok(&reply)["agent"]["id"].as_str().unwrap().to_owned()
    }

    async fn task(&mut self, title: &str, extra: Value) -> String {
        support::task(&mut self.raw, title, extra).await
    }

    async fn status_of(&mut self, id: &str) -> String {
        support::task_status(&mut self.raw, id).await
    }

    async fn call(&mut self, op: &str, args: Value) -> Value {
        let reply = self.raw.request(1_000_301, op, args).await;
        ok(&reply).clone()
    }

    async fn finish(self) {
        self.pm.open_gate();
        self.daemon.shutdown().await.unwrap();
    }
}

// ---------------------------------------------------------------------------
// Vectors on the paused clock
// ---------------------------------------------------------------------------

/// An eligible task queued through a client launches after the 500 ms wake,
/// not after the 60 s poll, and not before the debounce window.
#[tokio::test(start_paused = true)]
async fn a_queued_task_launches_after_the_500ms_wake_not_the_60s_poll() {
    let mut fx = fixture(DispatchMode::On, Scripted::default()).await;
    let agent = fx.agent("wakeful", "shared").await;
    fx.settle().await;

    let queued_at = Instant::now();
    let id = fx.task("wake me", json!({"assignee": agent})).await;
    let tick_at = fx.next_tick(WAKE_BOUND).await.unwrap_or_else(|| {
        panic!(
            "no wake tick within {WAKE_BOUND:?} of a commit while the poll interval is \
             {POLL_MS} ms: the commit did not wake the scheduler"
        )
    });
    let waited = tick_at - queued_at;
    assert!(
        waited >= Duration::from_millis(400),
        "the wake ran after {waited:?}: the 500 ms debounce window was skipped"
    );
    assert!(
        waited <= Duration::from_millis(1_500),
        "the wake ran after {waited:?}, not about 500 ms"
    );
    let pm = fx.pm.clone();
    eventually!(
        "the woken tick to launch the task",
        pm.launches_of(&id) == 1
    );
    assert_eq!(fx.pm.launches_of(&id), 1, "exactly one launch");
    fx.finish().await;
}

/// N = 100 commits inside one window cost exactly one wake tick, however many
/// commits there were (a dirty generation, not a queued tick per commit).
#[tokio::test(start_paused = true)]
async fn a_burst_of_100_commits_in_one_window_causes_exactly_one_wake_tick() {
    let mut fx = fixture(DispatchMode::On, Scripted::default()).await;
    fx.settle().await;
    let base = fx.ticks();
    for n in 0..100 {
        fx.task(&format!("burst {n}"), json!({})).await;
    }
    assert!(
        fx.next_tick(WAKE_BOUND).await.is_some(),
        "100 commits woke nothing within {WAKE_BOUND:?} (poll is {POLL_MS} ms)"
    );
    // Keep the clock moving well past any further debounce window, but far
    // short of the poll: nothing else may tick.
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(
        fx.ticks() - base,
        1,
        "100 commits in one window must be one wake tick"
    );
    fx.finish().await;
}

/// Continuous traffic cannot postpone the first wake (the deadline is fixed by
/// the first commit, later commits coalesce without moving it), and over a
/// duration T the wake ticks stay within `1 + ceil(T / 500 ms)`.
#[tokio::test(start_paused = true)]
async fn continuous_traffic_cannot_postpone_the_first_wake_and_ticks_stay_bounded() {
    let mut fx = fixture(DispatchMode::On, Scripted::default()).await;
    fx.settle().await;
    let base = fx.ticks();
    let started = Instant::now();
    let mut first_tick_after = None;
    for n in 0..30 {
        fx.task(&format!("traffic {n}"), json!({})).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        if first_tick_after.is_none() && fx.ticks() > base {
            first_tick_after = Some(Instant::now() - started);
        }
    }
    let traffic = Instant::now() - started;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let total = Instant::now() - started;
    let first = first_tick_after.unwrap_or_else(|| {
        panic!("no tick during {traffic:?} of continuous writes: the wake was postponed forever")
    });
    assert!(
        first <= Duration::from_millis(900),
        "the first wake tick came after {first:?} of continuous traffic (500 ms debounce)"
    );
    let ticks = fx.ticks() - base;
    let bound = 1 + total.as_millis().div_ceil(500) as usize;
    assert!(
        ticks <= bound,
        "{ticks} wake ticks in {total:?}; the bound is 1 + ceil(T/500ms) = {bound}"
    );
    fx.finish().await;
}

/// A tick that finds nothing to do commits nothing that matters and so does
/// not wake itself: after one wake tick the scheduler is quiet until the poll.
#[tokio::test(start_paused = true)]
async fn a_tick_that_finds_nothing_to_do_does_not_wake_itself() {
    let mut fx = fixture(DispatchMode::On, Scripted::default()).await;
    fx.settle().await;
    let base = fx.ticks();
    fx.task("one commit", json!({})).await;
    assert!(
        fx.next_tick(WAKE_BOUND).await.is_some(),
        "the commit did not wake the scheduler within {WAKE_BOUND:?}"
    );
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(
        fx.ticks() - base,
        1,
        "a no-op tick re-armed the wake (a self-wake feedback loop)"
    );
    fx.finish().await;
}

/// With dispatch OFF commits tick nothing, and the wake never switches
/// dispatch on.
#[tokio::test(start_paused = true)]
async fn commits_with_dispatch_off_do_not_tick_and_never_switch_dispatch_on() {
    let mut fx = fixture(DispatchMode::Off, Scripted::default()).await;
    let agent = fx.agent("idle", "shared").await;
    let id = fx.task("not yet", json!({"assignee": agent})).await;
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert_eq!(fx.ticks(), 0, "an OFF daemon ticked on a commit");
    assert_eq!(fx.pm.launches(), 0, "an OFF daemon launched work");
    assert_eq!(fx.status_of(&id).await, "todo");
    let status = fx.call("daemon.status", json!({})).await;
    assert_eq!(status["dispatch"]["dispatch_on"], false, "{status}");
    fx.finish().await;
}

/// The periodic tick is not replaced by the wake: with no commits at all the
/// scheduler still ticks every poll interval (time-dependent retries and
/// maintenance depend on it).
#[tokio::test(start_paused = true)]
async fn the_periodic_tick_still_runs_when_nothing_commits() {
    let mut fx = fixture(DispatchMode::On, Scripted::default()).await;
    fx.settle().await;
    let base = fx.ticks();
    let tick = fx.next_tick(Duration::from_millis(POLL_MS + 5_000)).await;
    assert!(
        tick.is_some(),
        "no periodic tick within {} ms of silence (base {base})",
        POLL_MS + 5_000
    );
    fx.finish().await;
}

/// Pause decided before the wake fires: the wake tick still runs but launches
/// nothing of the paused goal; resuming is a commit and wakes the scheduler,
/// which then launches the waiting task.
#[tokio::test(start_paused = true)]
async fn a_pause_decided_before_the_wake_keeps_the_task_unlaunched_and_resume_wakes_it() {
    let mut fx = fixture(DispatchMode::On, Scripted::default()).await;
    let agent = fx.agent("pausable", "shared").await;
    let goal = fx.call("goal.create", json!({"title": "g"})).await["id"]
        .as_str()
        .unwrap()
        .to_owned();
    fx.settle().await;

    let id = fx
        .task(
            "queued under a goal",
            json!({"assignee": agent, "goal_id": goal}),
        )
        .await;
    // The queueing armed the wake; the pause lands inside its window.
    fx.call("goal.status", json!({"id": goal, "status": "paused"}))
        .await;
    assert!(
        fx.next_tick(WAKE_BOUND).await.is_some(),
        "commits did not wake the scheduler within {WAKE_BOUND:?}"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        fx.pm.launches_of(&id),
        0,
        "the wake tick launched a task of a paused goal"
    );
    assert_eq!(fx.status_of(&id).await, "todo");

    fx.call("goal.status", json!({"id": goal, "status": "active"}))
        .await;
    assert!(
        fx.next_tick(WAKE_BOUND).await.is_some(),
        "resuming did not wake the scheduler within {WAKE_BOUND:?}"
    );
    let pm = fx.pm.clone();
    eventually!("the resumed task to launch", pm.launches_of(&id) == 1);
    fx.finish().await;
}

/// A workspace failure before spawn is retried on its back-off, not on every
/// wake: however many commits wake the scheduler, the injected clock decides.
#[tokio::test(start_paused = true)]
async fn wakes_do_not_evade_the_pre_launch_retry_backoff() {
    if orch_daemon::testing::capture_test_output("wakes_do_not_evade_the_pre_launch_retry_backoff")
    {
        return;
    }
    let mut fx = fixture(
        DispatchMode::On,
        Scripted {
            refuse_probes: true,
            ..Default::default()
        },
    )
    .await;
    // A worktree agent in a project that is not a git repository fails before
    // any run or process exists (see daemon_prelaunch_failure).
    let agent = fx.agent("needs-git", "worktree").await;
    fx.settle().await;
    let id = fx
        .task("needs a worktree", json!({"assignee": agent}))
        .await;
    assert!(
        fx.next_tick(WAKE_BOUND).await.is_some(),
        "the commit did not wake the scheduler within {WAKE_BOUND:?}"
    );
    let record = fx.call("task.get", json!({"id": id})).await;
    assert_eq!(
        record["attempts"], 1,
        "the failed launch must count: {record}"
    );
    assert_eq!(
        fx.pm.launches_of(&id),
        0,
        "nothing may spawn without a workspace"
    );

    // Five more wakes with the back-off (10 s on the injected clock) not due.
    for n in 0..5 {
        fx.task(&format!("unrelated {n}"), json!({})).await;
        assert!(
            fx.next_tick(WAKE_BOUND).await.is_some(),
            "wake {n} did not tick"
        );
        let record = fx.call("task.get", json!({"id": id})).await;
        assert_eq!(
            record["attempts"], 1,
            "wake {n} re-ran the launch inside the back-off: {record}"
        );
    }
    // Once the injected clock passes the back-off, the next wake retries.
    fx.clock.advance_ms(10_001);
    fx.task("after the back-off", json!({})).await;
    assert!(
        fx.next_tick(WAKE_BOUND).await.is_some(),
        "the commit after the back-off did not wake the scheduler"
    );
    let record = fx.call("task.get", json!({"id": id})).await;
    assert_eq!(record["attempts"], 2, "the due retry did not run: {record}");
    fx.finish().await;
}

/// Ruling 14.4: the commits of a collector or completion that a tick *spawned*
/// are not tick-origin commits. They wake the scheduler, so a dependent task
/// starts within the wake window of its prerequisite finishing, not after the
/// 60 s poll.
#[tokio::test(start_paused = true)]
async fn a_collector_completion_spawned_by_a_tick_wakes_the_scheduler() {
    let mut fx = fixture(
        DispatchMode::On,
        Scripted {
            hold: true,
            ..Default::default()
        },
    )
    .await;
    let agent = fx.agent("chain", "shared").await;
    fx.settle().await;
    let first = fx.task("first", json!({"assignee": agent})).await;
    let second = fx
        .task("second", json!({"assignee": agent, "depends_on": [first]}))
        .await;
    assert!(
        fx.next_tick(WAKE_BOUND).await.is_some(),
        "queueing did not wake the scheduler within {WAKE_BOUND:?}"
    );
    let pm = fx.pm.clone();
    eventually!("the first task to launch", pm.launches_of(&first) == 1);
    assert_eq!(fx.pm.launches_of(&second), 0, "the dependent started early");

    // The agent finishes on its own, with no client write: its collector (a
    // task spawned by the tick that launched it) completes the run.
    let released_at = Instant::now();
    fx.pm.release(&first);
    let woke = fx.next_tick(WAKE_BOUND).await.unwrap_or_else(|| {
        panic!(
            "no tick within {WAKE_BOUND:?} of the collector completing {first} while the \
             poll is {POLL_MS} ms: commits of tasks spawned by a tick were treated as the \
             tick's own and suppressed"
        )
    });
    assert!(
        woke - released_at <= Duration::from_millis(2_000),
        "the completion woke the scheduler after {:?}",
        woke - released_at
    );
    let pm = fx.pm.clone();
    eventually!("the dependent task to launch", pm.launches_of(&second) == 1);
    fx.finish().await;
}

// ---------------------------------------------------------------------------
// Writes during an in-flight tick (real time: the tick must really be busy)
// ---------------------------------------------------------------------------

/// The external preparation probe holds one tick in flight without holding
/// the operation permit. All writers acknowledge before it is released. The
/// no-output child stays alive until the write follow-up and its quiet window
/// have completed, separating the collector's independently eligible commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_during_the_wake_tick_cause_at_most_one_follow_up_tick() {
    if orch_daemon::testing::capture_test_output(
        "writes_during_the_wake_tick_cause_at_most_one_follow_up_tick",
    ) {
        return;
    }
    // The start of the test body in the child process: the anchor of the
    // vector budget and of every offset in the trace.
    let entered = Instant::now();
    // Unlike Fx::next_tick, do not drain already queued tick events: opening
    // the probe may complete the in-flight tick before this future is polled.
    //
    // A tick that is late is not a wake that is missing, and one `no tick
    // within 5 s` cannot tell them apart. The wait therefore walks the
    // observable milestones in order, each with its own finite deadline
    // counted from the previous one, and names the first that never came.
    // The deadline is far above the 500 ms wake yet below the 60 s poll, so a
    // milestone reached inside it was caused by the wake, not by the poll.
    //
    // A stall reports three observations apart: the milestone events (what
    // happened, in `trace`), the tick-completion events, and the number of
    // events this subscriber has been told it lost (`skipped`, which is the lag
    // already reported on receive or drain; it is not refreshed by the
    // report). Every step lands in `trace` with its offset from `entered`. The
    // report is built from those, in memory, and written to stderr before the
    // panic. The store is not read for it: a task stored as Done with one
    // spawn of the original task is what a suppressed collector wake and a
    // merely late one both leave behind, so it would not separate them. The
    // `VECTOR_BUDGET` ends each milestone wait early enough for the report:
    // see its documentation for what the budget does and does not cover.
    type Milestone<'a> = (&'a str, &'a dyn Fn(&OrchestratorEvent) -> bool);
    struct Watch {
        /// The start of the test body, not of the task: every offset and the
        /// vector budget count from it.
        began: Instant,
        trace: Vec<String>,
        /// The task whose launch and completion the vector follows.
        task: String,
    }
    impl Watch {
        fn note(&mut self, what: impl std::fmt::Display) {
            self.trace
                .push(format!("+{:?} {what}", Instant::now() - self.began));
        }

        async fn stalled(
            &mut self,
            fx: &mut Fx,
            why: &str,
            next: &str,
            after: &str,
            limit: Limit,
        ) -> ! {
            let report = Stall {
                why,
                next,
                after,
                limit,
                elapsed: Instant::now() - self.began,
                skipped: fx.bus.skipped(),
                ticks_seen: fx.seen,
                task: &self.task,
                spawns: fx.pm.launches_of(&self.task),
                trace: &self.trace,
            }
            .to_string();
            // The parent kills this process at its limit and then discards
            // what the child wrote, so nothing but the report runs between the
            // stalled wait and the panic: the report goes to stderr first, and
            // there is no store read or other I/O here whose blocking work
            // could keep the child alive past that limit.
            eprintln!("wake vector stall: {report}");
            panic!("{report}")
        }
    }

    async fn completed_tick(
        fx: &mut Fx,
        watch: &mut Watch,
        why: &str,
        milestones: &[Milestone<'_>],
    ) -> Instant {
        let mut reached = 0;
        let mut since = Instant::now();
        loop {
            let next = milestones
                .get(reached)
                .map_or("the tick's completion", |m| m.0);
            let (deadline, limit) = step_deadline(watch.began, since);
            let Ok(received) = tokio::time::timeout_at(deadline, fx.bus.recv()).await else {
                let after = if reached == 0 {
                    "the wait beginning".to_owned()
                } else {
                    milestones[reached - 1].0.to_owned()
                };
                watch.stalled(fx, why, next, &after, limit).await
            };
            let event = received.unwrap_or_else(|| panic!("{why}: the event bus closed"));
            if is_tick(&event) {
                watch.note(format_args!("{why}: tick completed"));
                assert_eq!(
                    reached,
                    milestones.len(),
                    "{why}: a tick completed before {next}; trace: [{}]",
                    watch.trace.join("; ")
                );
                fx.seen += 1;
                return Instant::now();
            }
            if milestones.get(reached).is_some_and(|m| m.1(&event)) {
                watch.note(format_args!("{why}: {}", milestones[reached].0));
                reached += 1;
                since = Instant::now();
            }
        }
    }

    // A window of 1.5 s, not 5 s: it excludes an extra tick that completes
    // inside it, not one that is delayed past it.
    async fn quiet(fx: &mut Fx, why: &str) {
        let before = fx.seen;
        let extra = tokio::time::timeout(Duration::from_millis(1_500), async {
            loop {
                if let Some(event) = fx.bus.recv().await
                    && is_tick(&event)
                {
                    fx.seen += 1;
                    return;
                }
            }
        })
        .await;
        assert!(
            extra.is_err(),
            "{why}: at most one follow-up tick; saw an extra tick"
        );
        assert_eq!(fx.seen, before, "{why}: scheduler must remain quiet");
    }

    let mut fx = fixture(
        DispatchMode::On,
        Scripted {
            gated: true,
            probe_gate: true,
            hold: true,
            ..Default::default()
        },
    )
    .await;
    let agent = fx
        .call(
            "agent.create",
            json!({
                "name": "slow-preparation", "adapter": "opencode", "command": "fake-agent",
                "model": "openrouter/anthropic/claude-opus-5.5", "effort": "high",
                "approval_policy": "auto", "workspace_mode": "shared",
                "env": [
                    {"name": "HOME", "value": fx.daemon.project_root().to_str().unwrap()},
                    {"name": "PATH", "value": "/usr/bin:/bin"}
                ]
            }),
        )
        .await["agent"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let _open = OpenOnDrop(fx.pm.clone());
    fx.settle().await;
    let base = fx.ticks();
    let id = fx.task("slow to start", json!({"assignee": agent})).await;
    let mut watch = Watch {
        began: entered,
        trace: Vec::new(),
        task: id.clone(),
    };
    watch.note("the task is created");
    tokio::time::timeout_at(
        capped(entered, Duration::from_secs(10)),
        fx.pm.entered.notified(),
    )
    .await
    .expect("the wake tick never reached external preparation within 10 s or the vector budget");

    // One cutoff for the writers' handshakes, sends and replies, set once while
    // the tick is held at the probe: 25 s from here, never past the vector
    // budget. The daemon refuses a write it has not started after 10 s, so this
    // leaves a refused writer room to send again.
    let cutoff = capped(entered, Duration::from_secs(25));
    support::writers_by(cutoff, async |writers| {
        for n in 0..20 {
            let mut other = Raw::session(&fx.daemon, "cli", "normal").await;
            writers.spawn(async move {
                // A refusal that proves nothing ran is sent again (#892).
                let args = json!({"title": format!("during the tick {n}")});
                let who = format!("writer {n}");
                let reply = other
                    .request_resent(entered, cutoff, &who, 1_000_001, "task.create", args)
                    .await?;
                assert!(ok(&reply)["id"].is_string(), "{reply}");
                Some(())
            });
        }
    })
    .await
    .expect(
        "writers cannot commit while the tick is held at the external probe, within 25 s or \
         the vector budget",
    );
    assert_eq!(
        fx.ticks(),
        base,
        "the first tick must remain in flight until all writers acknowledge"
    );
    watch.note("writers acknowledged, the probe opens");
    fx.pm.open_gate();
    let launched = |event: &OrchestratorEvent| matches!(event, OrchestratorEvent::AgentStarted { task_id, .. } if *task_id == id);
    let completed = completed_tick(
        &mut fx,
        &mut watch,
        "in-flight tick completion",
        &[("the launch of the queued task", &launched)],
    )
    .await;
    assert_eq!(fx.pm.launches_of(&id), 1, "exactly one launch");
    let follow_up = completed_tick(
        &mut fx,
        &mut watch,
        "one follow-up for in-flight commits",
        &[],
    )
    .await;
    watch.note(format_args!(
        "follow-up latency {:?} after the first tick",
        follow_up - completed
    ));
    assert_eq!(fx.seen - base, 2, "the wake tick and exactly one follow-up");
    quiet(&mut fx, "in-flight commits").await;

    watch.note("the held child is released");
    fx.pm.release(&id);
    // The collector's commit, then the wake tick it causes. That tick picks up
    // the queued tasks the writers left, so a later launch shows it started.
    let committed = |event: &OrchestratorEvent| {
        matches!(
            event,
            OrchestratorEvent::TaskStatusChanged { task_id, to: TaskStatus::Done, .. }
                if *task_id == id
        )
    };
    let woke = |event: &OrchestratorEvent| matches!(event, OrchestratorEvent::AgentStarted { task_id, .. } if *task_id != id);
    completed_tick(
        &mut fx,
        &mut watch,
        "collector completion wake",
        &[
            ("the collector's completion commit", &committed),
            ("the wake tick's next launch", &woke),
        ],
    )
    .await;
    assert_eq!(
        fx.seen - base,
        3,
        "one independent collector completion wake"
    );
    quiet(&mut fx, "collector completion").await;
    // The counts above are only as good as the observer: a dropped tick event
    // would hide an extra tick, so the subscriber must not have been told of
    // any lag (the count is of lag reported on receive or drain).
    assert_eq!(
        fx.bus.skipped(),
        0,
        "the observer lost events, so the tick counts are not evidence; trace: [{}]",
        watch.trace.join("; ")
    );
    println!("wake vector timeline: [{}]", watch.trace.join("; "));
    fx.finish().await;
}

/// `run --all`: a finite batch over the currently eligible work, through the
/// same engine (no second orchestrator).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_all_runs_every_currently_eligible_task_and_reports_once() {
    use std::collections::BTreeSet;
    use support::{dispatch_state, quick_agent, task};

    // Script the process boundary so completion can follow the start event
    // deterministically, independent of shell process startup and reaping.
    const FIRST_PID: u32 = 50_000;

    #[derive(Default)]
    struct Children(Mutex<Vec<(String, Option<ExitNotifier>)>>);

    impl Children {
        fn finish(&self, task_id: &str) {
            let mut children = self.0.lock().unwrap();
            let notifier = children
                .iter_mut()
                .find(|(id, _)| id == task_id)
                .and_then(|(_, exit)| exit.take())
                .expect("a started task has a held exit");
            notifier.notify(ExitOutcome {
                code: Some(0),
                signal: None,
            });
        }
    }

    #[async_trait::async_trait]
    impl ProcessManager for Children {
        fn is_alive(&self, pid: u32) -> bool {
            self.0
                .lock()
                .unwrap()
                .iter()
                .enumerate()
                .any(|(i, (_, exit))| {
                    FIRST_PID + u32::try_from(i).unwrap() == pid && exit.is_some()
                })
        }

        fn kill(&self, pid: u32, _: Signal) {
            let mut children = self.0.lock().unwrap();
            if let Some(index) = pid.checked_sub(FIRST_PID)
                && let Some((_, exit)) = children.get_mut(index as usize)
                && let Some(notifier) = exit.take()
            {
                notifier.notify(ExitOutcome {
                    code: None,
                    signal: Some(15),
                });
            }
        }

        async fn kill_with_grace(&self, pid: u32, _: Duration) {
            self.kill(pid, Signal::Term);
        }

        fn spawn(
            &self,
            _: &str,
            _: &[String],
            opts: SpawnOptions,
        ) -> orch_core::Result<SpawnedChild> {
            let task_id = opts
                .env
                .get("ORCH_TASK_ID")
                .ok_or_else(|| orch_core::Error::other("only task spawns are scripted"))?;
            let mut children = self.0.lock().unwrap();
            let pid = FIRST_PID + u32::try_from(children.len()).unwrap();
            let (notifier, exit) = ExitSignal::channel();
            children.push((task_id.clone(), Some(notifier)));
            Ok(SpawnedChild {
                pid,
                stdout: Some(Box::new(std::io::Cursor::new(Vec::new()))),
                stderr: None,
                stdin: None,
                exit,
            })
        }
    }

    let children = Arc::new(Children::default());
    let daemon = DaemonHarness::builder()
        .processes(children.clone())
        .isolated_fake_spawns()
        .start()
        .await
        .unwrap();
    let mut raw = Raw::session(&daemon, "cli", "normal").await;
    let a = quick_agent(&mut raw, &daemon, "a", 0).await;
    let b = quick_agent(&mut raw, &daemon, "b", 0).await;
    let t1 = task(&mut raw, "one", json!({"assignee": a})).await;
    let t2 = task(&mut raw, "two", json!({"assignee": b})).await;

    raw.send(&json!({"id": 1, "req": {"op": "dispatch.run_all", "args": {}}}))
        .await;
    let mut pending = BTreeSet::from([t1.as_str(), t2.as_str()]);
    let reply = tokio::time::timeout(support::DEADLINE, async {
        loop {
            let frame = raw
                .recv()
                .await
                .expect("connection closed before run-all reply");
            if frame["id"] != 1 {
                continue;
            }
            if frame.get("ok").is_some() || frame.get("err").is_some() {
                break frame;
            }
            let event = &frame["part"]["data"];
            if event["type"] == "agent:started" {
                let id = event["taskId"].as_str().expect("started task id");
                assert!(pending.remove(id), "unexpected run-all start: {event}");
                children.finish(id);
            } else if event["type"] == "agent:completed" {
                assert_eq!(event["success"], true, "run-all task failed: {event}");
            }
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("timed out waiting for run-all reply; starts still pending: {pending:?}")
    });
    assert_eq!(ok(&reply)["exit_code"], 0, "{reply}");
    let mut ids: Vec<&str> = ok(&reply)["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap())
        .collect();
    ids.sort();
    let mut want = [t1.as_str(), t2.as_str()];
    want.sort();
    assert_eq!(ids, want, "{reply}");
    assert!(pending.is_empty(), "run-all omitted starts: {pending:?}");
    assert_eq!(
        dispatch_state(&mut raw).await,
        (false, false),
        "a finite run left a batch or switch behind"
    );
    daemon.shutdown().await.unwrap();
}

// ---------------------------------------------------------------------------
// The stall report of the real-time vector (paused clock: nothing sleeps)
// ---------------------------------------------------------------------------

/// Reviewed counter-example: a step beginning 30 s into the test would have run
/// to 60 s, the parent's kill, before it named anything.
#[tokio::test(start_paused = true)]
async fn a_wait_that_begins_late_is_ended_by_the_vector_budget() {
    let began = Instant::now();
    let (deadline, limit) = step_deadline(began, began + TICK_BOUND);
    assert_eq!((deadline - began, limit), (VECTOR_BUDGET, Limit::Vector));
}

#[tokio::test(start_paused = true)]
async fn a_wait_that_begins_early_is_ended_by_its_own_step_bound() {
    let began = Instant::now();
    let since = began + Duration::from_secs(1);
    assert_eq!(
        step_deadline(began, since),
        (since + TICK_BOUND, Limit::Step)
    );
}

#[tokio::test(start_paused = true)]
async fn a_stall_report_fits_inside_the_parent_limit_whenever_the_wait_began() {
    let began = Instant::now();
    let latest = (0..=PARENT_LIMIT_SECS)
        .map(|second| step_deadline(began, began + Duration::from_secs(second)).0 - began)
        .max()
        .unwrap();
    assert!(
        latest + Duration::from_secs(REPORT_RESERVE_SECS) <= Duration::from_secs(PARENT_LIMIT_SECS),
        "a wait that began at some second ends at {latest:?}, too late to report and unwind"
    );
}

#[tokio::test(start_paused = true)]
async fn a_setup_wait_is_ended_by_its_own_bound_while_the_budget_has_time() {
    let began = Instant::now();
    assert_eq!(
        capped(began, Duration::from_secs(10)) - began,
        Duration::from_secs(10)
    );
}

#[tokio::test(start_paused = true)]
async fn a_setup_wait_is_ended_by_the_vector_budget_when_that_comes_first() {
    let began = Instant::now();
    tokio::time::advance(VECTOR_BUDGET - Duration::from_secs(1)).await;
    assert_eq!(
        capped(began, Duration::from_secs(10)) - began,
        VECTOR_BUDGET
    );
}

#[tokio::test(start_paused = true)]
async fn a_stall_report_names_the_missing_step_the_limit_and_the_trace() {
    let trace = vec![
        "+1s the task is created".to_owned(),
        "+3s writers acknowledged, the probe opens".to_owned(),
    ];
    let report = Stall {
        why: "in-flight tick completion",
        next: "the launch of the queued task",
        after: "the wait beginning",
        limit: Limit::Vector,
        elapsed: Duration::from_secs(45),
        skipped: 0,
        ticks_seen: 1,
        task: "tsk_example",
        spawns: 0,
        trace: &trace,
    }
    .to_string();
    assert_eq!(
        report,
        "in-flight tick completion: the launch of the queued task never came within the bound \
         of the wait beginning; limit reached: the vector budget of 45s from the start of the \
         test; 45s into the test; events skipped by this subscriber so far: 0; ticks seen: 1; \
         spawns of tsk_example: 0; trace: [+1s the task is created; +3s writers acknowledged, \
         the probe opens]"
    );
}

// ---------------------------------------------------------------------------
// Which refusal the writers of the real-time vector send again (#892)
// ---------------------------------------------------------------------------

fn refusal(code: &str, execution: &str) -> Value {
    json!({"id": 1, "err": {"code": code, "execution": execution}})
}

#[test]
fn only_an_overload_that_proves_nothing_ran_is_resent() {
    let resent: Vec<_> = [
        ("overloaded", "not_executed"),
        ("overloaded", "unknown"),
        ("overloaded", "completed"),
        ("conflict", "not_executed"),
        ("shutting_down", "not_executed"),
    ]
    .into_iter()
    .filter(|(code, execution)| support::resends(1, &refusal(code, execution)))
    .collect();
    assert_eq!(resent, [("overloaded", "not_executed")]);
}

#[test]
fn an_accepted_request_is_not_sent_again() {
    assert!(!support::resends(1, &json!({"id": 1, "ok": {}})));
}

#[test]
fn an_unexecuted_overload_is_not_resent_past_the_send_limit() {
    let refused = refusal("overloaded", "not_executed");
    assert_eq!(
        (
            support::resends(support::MAX_SENDS - 1, &refused),
            support::resends(support::MAX_SENDS, &refused),
        ),
        (true, false)
    );
}

// ---------------------------------------------------------------------------
// The writers' one cutoff and what a failed run keeps (paused clock, and the
// test plays the daemon: nothing sleeps)
// ---------------------------------------------------------------------------

/// A client, and the daemon's end of its connection.
fn scripted() -> (Raw, BufReader<DuplexStream>) {
    let (client, daemon) = tokio::io::duplex(64 * 1024);
    (Raw::over(Box::new(client)), BufReader::new(daemon))
}

/// Everything the client sent that the daemon had not read, to the close of the
/// connection. The client must have been dropped.
async fn rest_of(mut daemon: BufReader<DuplexStream>) -> String {
    let mut sent = String::new();
    daemon.read_to_string(&mut sent).await.unwrap();
    sent
}

fn refused(id: u64) -> Value {
    json!({"id": id, "err": {"code": "overloaded", "execution": "not_executed"}})
}

#[tokio::test(start_paused = true)]
async fn nothing_is_sent_once_the_cutoff_has_passed() {
    let (mut client, daemon) = scripted();
    let now = Instant::now();
    client
        .request_resent(now, now, "probe", 1, "task.create", json!({}))
        .await;
    drop(client);
    assert_eq!(rest_of(daemon).await, "");
}

#[tokio::test(start_paused = true)]
async fn a_refusal_ready_at_the_cutoff_is_not_sent_again() {
    let (mut client, mut daemon) = scripted();
    let began = Instant::now();
    let cutoff = began + Duration::from_secs(10);
    let writer = tokio::spawn(async move {
        client
            .request_resent(began, cutoff, "probe", 1, "task.create", json!({}))
            .await
    });
    let mut first = String::new();
    daemon.read_line(&mut first).await.unwrap();
    daemon.write_all(&support::line(&refused(1))).await.unwrap();
    // The writer has not run since: the refusal and the cutoff are both ready
    // when it does.
    tokio::time::advance(Duration::from_secs(10)).await;
    writer.await.unwrap();
    assert_eq!(rest_of(daemon).await, "");
}

#[tokio::test(start_paused = true)]
async fn each_resend_takes_the_next_request_id() {
    let (mut client, mut daemon) = scripted();
    for reply in [refused(41), refused(42), json!({"id": 43, "ok": {}})] {
        daemon.write_all(&support::line(&reply)).await.unwrap();
    }
    let now = Instant::now();
    let cutoff = now + Duration::from_secs(10);
    client
        .request_resent(now, cutoff, "probe", 41, "task.create", json!({}))
        .await;
    drop(client);
    let ids: Vec<Value> = rest_of(daemon)
        .await
        .lines()
        .map(|frame| serde_json::from_str::<Value>(frame).unwrap()["id"].clone())
        .collect();
    assert_eq!(ids, [41, 42, 43]);
}

#[tokio::test(start_paused = true)]
async fn a_reply_still_missing_at_the_cutoff_ends_the_request() {
    let (mut client, _daemon) = scripted();
    let now = Instant::now();
    // Short of the client's own frame deadline, which panics.
    let cutoff = now + Duration::from_secs(10);
    let reply = client
        .request_resent(now, cutoff, "probe", 1, "task.create", json!({}))
        .await;
    assert_eq!(reply, None);
}

#[tokio::test(start_paused = true)]
async fn writers_still_running_at_the_cutoff_are_cancelled() {
    let (alive, gone) = oneshot::channel::<()>();
    let cutoff = Instant::now() + Duration::from_secs(25);
    support::writers_by(cutoff, async move |writers| {
        writers.spawn(async move {
            let _alive = alive;
            std::future::pending().await
        });
    })
    .await;
    // The sender is dropped only when the writer's future is.
    let dropped = tokio::time::timeout(support::DEADLINE, gone).await;
    assert!(matches!(dropped, Ok(Err(_))), "{dropped:?}");
}

#[tokio::test(start_paused = true)]
async fn a_writer_that_gives_up_fails_the_wait() {
    let cutoff = Instant::now() + Duration::from_secs(25);
    let all = support::writers_by(cutoff, async |writers| {
        writers.spawn(async { None });
    })
    .await;
    assert_eq!(all, None);
}

#[tokio::test(start_paused = true)]
async fn writer_setup_is_ended_by_the_same_cutoff() {
    let began = Instant::now();
    let cutoff = began + Duration::from_secs(25);
    let setup = support::writers_by(cutoff, async |_| std::future::pending().await);
    let end = tokio::time::timeout(Duration::from_secs(60), setup).await;
    // Ended at its cutoff, not at whatever next happens to wake the task.
    assert_eq!(
        (end, began.elapsed() < Duration::from_secs(26)),
        (Ok(None), true)
    );
}

// Readiness and the cutoff at the same poll. Each future is held and polled by
// hand, so what is ready at its next poll is the test's choice.

/// A cutoff between two of the timer's milliseconds. With the paused clock
/// advanced by exactly this, the cutoff has come and its timer has not fired:
/// only reading the clock ends the work there.
const BETWEEN_TICKS: Duration = Duration::from_micros(10_000_500);

async fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut *future).poll(cx))).await
}

#[tokio::test(start_paused = true)]
async fn a_resend_whose_write_can_resume_at_the_cutoff_writes_nothing_more() {
    let args = json!({"title": "t".repeat(100)});
    let send = |id| support::line(&json!({"id": id, "req": {"op": "task.create", "args": args}}));
    let (first, resend) = (send(1), send(2));
    // A pipe that holds one frame and half of the next, so that the write of
    // the resend stops half way while the first frame is unread.
    let mut drained = vec![0; first.len() * 3 / 2];
    let (client, mut daemon) = tokio::io::duplex(drained.len());
    let mut client = Raw::over(Box::new(client));
    let began = Instant::now();
    let cutoff = began + BETWEEN_TICKS;
    let mut request =
        Box::pin(client.request_resent(began, cutoff, "probe", 1, "task.create", args.clone()));
    assert!(poll_once(&mut request).await.is_pending());
    daemon.write_all(&support::line(&refused(1))).await.unwrap();
    assert!(poll_once(&mut request).await.is_pending());
    // Room for the rest of the resend, and the cutoff, before the next poll.
    daemon.read_exact(&mut drained).await.unwrap();
    assert!(
        resend.starts_with(&drained[first.len()..]),
        "the resend was not being written"
    );
    tokio::time::advance(BETWEEN_TICKS).await;
    let end = poll_once(&mut request).await;
    drop(request);
    drop(client);
    assert_eq!(
        (end, rest_of(BufReader::new(daemon)).await),
        (Poll::Ready(None), String::new())
    );
}

#[tokio::test(start_paused = true)]
async fn a_reply_ready_at_the_cutoff_is_not_accepted() {
    let (mut client, mut daemon) = scripted();
    let began = Instant::now();
    let cutoff = began + BETWEEN_TICKS;
    let mut request =
        Box::pin(client.request_resent(began, cutoff, "probe", 1, "task.create", json!({})));
    assert!(poll_once(&mut request).await.is_pending());
    let accepted = support::line(&json!({"id": 1, "ok": {}}));
    daemon.write_all(&accepted).await.unwrap();
    tokio::time::advance(BETWEEN_TICKS).await;
    assert_eq!(poll_once(&mut request).await, Poll::Ready(None));
}

#[tokio::test(start_paused = true)]
async fn a_writer_that_completes_at_the_cutoff_does_not_satisfy_the_wait() {
    let (finish, finished) = oneshot::channel::<()>();
    let (report, reported) = oneshot::channel::<()>();
    let cutoff = Instant::now() + BETWEEN_TICKS;
    let mut wait = Box::pin(support::writers_by(cutoff, async move |writers| {
        writers.spawn(async move {
            finished.await.ok()?;
            report.send(()).ok()
        });
    }));
    assert!(poll_once(&mut wait).await.is_pending());
    tokio::time::advance(BETWEEN_TICKS).await;
    finish.send(()).unwrap();
    // One thread runs the test and the writer, so the writer has returned by
    // the time the test runs again.
    reported.await.unwrap();
    assert_eq!(poll_once(&mut wait).await, Poll::Ready(None));
}

#[tokio::test(start_paused = true)]
async fn writer_setup_that_can_resume_at_the_cutoff_is_not_resumed() {
    let (release, released) = oneshot::channel::<()>();
    let resumed = Cell::new(false);
    let cutoff = Instant::now() + BETWEEN_TICKS;
    let mut wait = Box::pin(support::writers_by(cutoff, async |_| {
        released.await.unwrap();
        resumed.set(true);
    }));
    assert!(poll_once(&mut wait).await.is_pending());
    release.send(()).unwrap();
    tokio::time::advance(BETWEEN_TICKS).await;
    let end = poll_once(&mut wait).await;
    assert_eq!((end, resumed.get()), (Poll::Ready(None), false));
}

#[tokio::test(start_paused = true)]
async fn work_that_returns_after_the_cutoff_does_not_satisfy_the_wait() {
    let cutoff = Instant::now() + BETWEEN_TICKS;
    // The clock passes the cutoff inside the one poll that finishes the work.
    let all = support::writers_by(cutoff, async |_| {
        std::future::poll_fn(|cx| {
            // `advance` moves the paused clock at its first poll; the yield
            // that follows is not waited for.
            let _ = std::pin::pin!(tokio::time::advance(BETWEEN_TICKS)).poll(cx);
            Poll::Ready(())
        })
        .await;
    })
    .await;
    assert_eq!(all, None);
}

/// The send lines reach a reader only through the output of a failed run, so
/// this one fails a child on purpose and reads what the parent kept of it.
#[test]
fn a_failed_run_keeps_the_offset_and_outcome_of_each_send() {
    let run = std::panic::catch_unwind(|| {
        orch_daemon::testing::capture_test_output(
            "a_failed_run_keeps_the_offset_and_outcome_of_each_send",
        )
    });
    let report = match run {
        // This is the child: one refused send, one accepted, then the failure.
        Ok(false) => {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let (mut client, mut daemon) = scripted();
                    for reply in [refused(1), json!({"id": 2, "ok": {}})] {
                        daemon.write_all(&support::line(&reply)).await.unwrap();
                    }
                    let now = Instant::now();
                    let cutoff = now + Duration::from_secs(10);
                    client
                        .request_resent(now, cutoff, "probe", 1, "task.create", json!({}))
                        .await;
                });
            panic!("fails on purpose, so that the child's output is kept");
        }
        Ok(true) => panic!("the child passed"),
        Err(panic) => *panic.downcast::<String>().expect("a formatted report"),
    };
    // The capture keeps the fixture of a failed child; this failure was wanted.
    if let Some(kept) = report
        .split("fixture retained: ")
        .nth(1)
        .and_then(|rest| rest.lines().next())
        .filter(|path| path.starts_with("/tmp/orch-test-output-"))
    {
        std::fs::remove_dir_all(kept).unwrap();
    }
    // Offsets vary. Each outcome is read on the line of its own send.
    let kept = |start: &str, end: &str| {
        report
            .lines()
            .any(|line| line.starts_with(start) && line.ends_with(end))
    };
    assert!(
        kept("child stderr | probe send 1: sent at +", "")
            && kept(
                "child stderr | probe send 1: answered at +",
                ": \"overloaded\" \"not_executed\""
            )
            && kept("child stderr | probe send 2: sent at +", "")
            && kept("child stderr | probe send 2: answered at +", ": ok"),
        "{report}"
    );
}
