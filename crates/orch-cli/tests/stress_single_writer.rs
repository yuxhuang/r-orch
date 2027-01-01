//! The concurrency proof (T2a; spec R13, R24, R27; design D12
//! `daemon_stress::all_clients_share_state_order`; goal "Tests and
//! acceptance"): D10 is closed because ONE daemon is the only writer.
//!
//! One project, one explicit daemon (dispatch ON, a `true` worker so the
//! tick, the run collector and the 1 s context-expiry sweep all write while
//! the clients do). For `ORCH_STRESS_SECS` seconds (default 10; the D10
//! closure evidence is the 60 s soak, `ORCH_STRESS_SECS=60`) these mutate it
//! at once:
//!
//! * a real `orch tui` in a private tmux, creating tasks through the wizard;
//! * four CLI clients (real `orch` processes, looping): three write ONE field
//!   each of one shared hot task (title / description / labels), the fourth
//!   creates tasks, goals, messages and short-lived context keys;
//! * two MCP clients (real `orch mcp` bridges): one writes the hot task's
//!   priority, the other adds tasks and context and **renews** a short-TTL
//!   key every ~150 ms, right across the expiry sweeps;
//! * an in-process `orch-client` observer (the web-equivalent reader) that
//!   re-reads the hot task and the daemon's `commit_seq` all the time.
//!
//! Then the clients stop, the daemon is stopped, and the files are judged
//! offline:
//!
//! 1. **entity files == index** for every indexed store (tasks, goals, agents,
//!    messages, context), id for id and byte-for-meaning;
//! 2. **no lost field update, observed in order**: every counter the observer
//!    ever read is >= what its writer had acknowledged before the read
//!    started, never > what it had attempted, never decreasing, and the
//!    daemon's `commit_seq` never decreases; the final value of each field is
//!    its writer's last acknowledged write;
//!    The hot task's priority (it cycles through four values, so a window
//!    proves little) is judged EXACTLY in the in-process fleet: each read and
//!    each priority acknowledgement carries the daemon's `commit_seq`, and a
//!    read at sequence S must return the value of the latest priority write
//!    acknowledged at a sequence <= S. The processes fleet's MCP writer cannot
//!    get its `commit_seq`, so there the priority is judged by a one-write
//!    window (see `priority_may_read` for what that can and cannot detect);
//! 3. **nothing acknowledged is missing**: every id a client was told about
//!    exists on disk, in the entity file and the index;
//! 4. **no context key lost on renewal**: while the sweeps run, the renewed
//!    key is readable whenever its last renewal is provably within its TTL
//!    (judged live by the observer, and once more after the stop), while
//!    keys nobody renewed are gone (expiry really ran). The clock starts only
//!    when every leg (TUI, short key, renewer) has done its first piece of
//!    work, and the renewer keeps renewing until just before the daemon stop;
//! 5. **no swallowed errors**: no client operation failed and the daemon's
//!    log carries no error line.
//!
//! The daemon may refuse an operation at admission (`Overloaded`, execution
//! `NotExecuted`: nothing ran). That is its documented answer to a busy host,
//! so the in-process `orch-client` clients send the same request again, with
//! backoff, until the run's deadline (`Shared::retry_until`). A refusal that
//! outlasts it, and every other error, fails the run as before. An `orch`
//! command or `orch mcp` call answered with exactly that refusal is sent
//! again within `hang::HANG_LIMIT` (`common/admission.rs`) and counted. The
//! harness also restarts a TUI that exits with it, without replaying a wizard
//! or discarding any previously recorded task title.

#[path = "common/admission.rs"]
mod admission;
mod daemon_support;
#[path = "common/hang.rs"]
mod hang;

use daemon_support::frontends::*;
use daemon_support::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

fn stress_duration() -> Duration {
    let secs = std::env::var("ORCH_STRESS_SECS")
        .ok()
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(10);
    Duration::from_secs(secs)
}

/// The renewed key's TTL; the sweep runs every 1 s, so it is swept ~once
/// between renewals' lifetimes and must never be collected while renewed.
const LIVE_TTL_MS: u64 = 1500;
const SHORT_TTL_MS: u64 = 1000;
/// Slack when deciding that a renewal is "certainly still alive".
const LIVE_MARGIN: Duration = Duration::from_millis(250);

/// A renewal sent at `sent` cannot have expired at `at`: the daemon stamps
/// the expiry when it RECEIVES the request (>= `sent`) and removes a key
/// only after that expiry, so `sent + TTL` is a lower bound of the expiry.
/// Past this window a missing key is legitimate expiry, not a lost renewal.
fn certainly_alive(sent: Instant, at: Instant) -> bool {
    at.saturating_duration_since(sent) + LIVE_MARGIN < Duration::from_millis(LIVE_TTL_MS)
}

// ── shared bookkeeping ─────────────────────────────────────────────────────

#[derive(Default)]
struct Writer {
    /// Highest counter whose write was sent / acknowledged.
    attempted: AtomicU64,
    acked: AtomicU64,
}

struct Shared {
    stop: AtomicBool,
    title: Writer,
    description: Writer,
    labels: Writer,
    priority: Writer,
    live: Writer,
    /// Set after the other clients have finished, just before the daemon is
    /// stopped: the renewer outlives `stop` so the renewed key's last
    /// renewal is as close to the stop as possible (see `judge`).
    renew_stop: AtomicBool,
    /// Evidence counters the run waits on (see `evidence_missing`): hot-task
    /// reads the observer finished and `live` reads that were judged.
    reads: AtomicU64,
    live_checks: AtomicU64,
    /// The MCP priority writer (processes fleet) is paced by the observer
    /// (see `PriorityGate`).
    gate: PriorityGate,
    /// `(n, commit_seq of the acknowledgement of write #n)` of the in-process
    /// priority writer, in write order (see `exact_priority_violations`).
    priority_acks: Mutex<Vec<(u64, u64)>>,
    /// What the CLI creator is doing and since when (for a stuck-run report).
    creator_stage: Mutex<(String, Instant)>,
    /// The same for the TUI driver: the step it is waiting for and since when.
    tui_stage: Mutex<(String, Instant)>,
    tui_restarts: AtomicU64,
    /// CLI and MCP calls sent again after an admission refusal.
    resends: AtomicU64,
    /// `(n, sent, acked)` of the last acknowledged renewal of `live`: the
    /// renewal number and the instants it was sent and acknowledged.
    live_times: Mutex<Option<(u64, Instant, Instant)>>,
    /// No refused operation is sent again after this instant: the run's whole
    /// allowance, fixed before any client starts and never extended.
    retry_until: Instant,
    failures: Mutex<Vec<String>>,
    created: Mutex<Created>,
}

#[derive(Default)]
struct Created {
    tasks: BTreeSet<String>,
    goals: BTreeSet<String>,
    messages: BTreeSet<String>,
    context: BTreeSet<String>,
    /// (key, unix-ms when set) of the never-renewed short keys.
    short_keys: Vec<(String, Instant)>,
    tui_titles: Vec<String>,
}

impl Shared {
    fn fail(&self, what: impl Into<String>) {
        self.failures.lock().unwrap().push(what.into());
    }
    fn stopped(&self) -> bool {
        self.stop.load(Ordering::SeqCst)
    }
    fn renewing(&self) -> bool {
        !self.renew_stop.load(Ordering::SeqCst)
    }
    /// Record that renewal `n`, sent at `sent`, has just been acknowledged.
    /// The pair is published under one lock so a reader never combines
    /// renewal `n`'s number with another renewal's send time.
    fn live_acked(&self, n: u64, sent: Instant) {
        *self.live_times.lock().unwrap() = Some((n, sent, Instant::now()));
        self.live.acked.store(n, Ordering::SeqCst);
    }
}

fn priority_of(n: u64) -> u64 {
    1 + (n % 4)
}

/// May `observed` be the hot task's priority, given that write #`acked` of the
/// (single, sequential) priority writer was acknowledged BEFORE the read began
/// and write #`attempted` had been sent AT MOST by the time the read ended?
///
/// The read ran inside that interval, so the committed priority was the one of
/// some write `k` with `acked <= k <= attempted` (write 0 is the seed). A
/// window decided from `acked` alone is unsound: with the writer pacing at a
/// few ms, writes `acked+1` and `acked+2` can both commit during one slow read
/// (F-S2: "priority reads 4 after write #5 was acknowledged").
///
/// This is the check for the fleet whose writer cannot get its `commit_seq`
/// (the MCP/CLI processes). With the writer paced to a one-write window
/// (`PriorityGate`) it allows `priority_of(acked)` and `priority_of(acked+1)`:
/// it catches a priority that went back by 1 or 2 writes (mod 4), and cannot
/// catch one that went back by 3, or by 0 (mod 4), because those alias the two
/// allowed values. See `exact_priority_violations` for the sound check.
fn priority_may_read(observed: u64, acked: u64, attempted: u64) -> bool {
    (acked..=attempted.max(acked)).any(|k| priority_of(k) == observed)
}

/// The EXACT check, for the fleet where both sides of the comparison carry the
/// daemon's `commit_seq` (the in-process `orch-client` writer and observer).
///
/// Every operation runs whole inside one project permit and is stamped with
/// the commit sequence it left behind (`OperationGuard::finish`), so a read
/// that returned sequence `S` saw exactly the writes whose acknowledgement
/// carried a sequence `<= S`, and the value it returned must be the one of the
/// LATEST of them, `k*`. No window, no pacing, and no dependence on when the
/// reply happened to arrive: a write that is in flight during the read counts
/// iff it committed before the read did.
///
/// `writes` is `(n, ack seq)` in write order (write 0 is the seed, implicit,
/// sequence 0); `reads` is `(S, priority)`. Returns one message per violation.
/// The only stale value this cannot tell from the right one is the value of
/// a write exactly a multiple of four writes older (priority has four values).
fn exact_priority_violations(writes: &[(u64, u64)], reads: &[(u64, u64)]) -> Vec<String> {
    let mut violations = Vec::new();
    for pair in writes.windows(2) {
        if pair[1].0 != pair[0].0 + 1 || pair[1].1 <= pair[0].1 {
            violations.push(format!(
                "priority acknowledgements out of order: write #{} at commit_seq {}, then \
                 write #{} at commit_seq {}",
                pair[0].0, pair[0].1, pair[1].0, pair[1].1
            ));
        }
    }
    for &(seq, observed) in reads {
        let committed = writes.partition_point(|&(_, ack)| ack <= seq);
        let latest = committed.checked_sub(1).map_or(0, |i| writes[i].0);
        if observed != priority_of(latest) {
            violations.push(format!(
                "LOST UPDATE: priority reads {observed} at commit_seq {seq}, but the latest \
                 priority write committed at or before it is #{latest}, which sets {}",
                priority_of(latest)
            ));
        }
    }
    violations
}

/// Paces the priority writer by the observer so the window above stays at
/// one write wide and the check carries information. `priority` cycles
/// through only four values, so with a wider window (4+ writes) every value
/// would be "allowed" and a lost update would pass.
///
/// After write #n is acknowledged the writer waits until the observer has
/// COMPLETED a read that began after that acknowledgement; only then is #n+1
/// sent. A read that loaded `acked == a` therefore ends before #a+2 is sent
/// (`#a+2` waits for a read that began after `#a+1` was acknowledged, which is
/// after this read's `acked` load, so a later read of the sequential
/// observer).
#[derive(Default)]
struct PriorityGate {
    /// Reads begun / finished by the observer.
    begun: AtomicU64,
    finished: AtomicU64,
    /// 0: observer not started, 1: running, 2: gone.
    observer: std::sync::atomic::AtomicU8,
}

impl PriorityGate {
    /// The observer begins a read: call BEFORE loading the `acked` counters.
    fn read_begins(&self) {
        self.begun.fetch_add(1, Ordering::SeqCst);
    }
    /// The observer finished a read: call AFTER loading the `attempted`
    /// counters.
    fn read_ends(&self) {
        self.finished.fetch_add(1, Ordering::SeqCst);
    }
    fn observer_running(&self) {
        self.observer.store(1, Ordering::SeqCst);
    }
    fn observer_gone(&self) {
        self.observer.store(2, Ordering::SeqCst);
    }
    /// Call right after write #n was acknowledged: the number of reads that
    /// must be finished before the next write may go.
    fn target_after_ack(&self) -> u64 {
        self.begun.load(Ordering::SeqCst) + 1
    }
    /// May the next write go? `target` is `None` before the first write.
    fn open(&self, target: Option<u64>) -> bool {
        match self.observer.load(Ordering::SeqCst) {
            0 => false,
            1 => target.is_none_or(|t| self.finished.load(Ordering::SeqCst) >= t),
            _ => true,
        }
    }
}

fn patch_for(client: &str, n: u64) -> Value {
    match client {
        "title" => json!({"title": format!("c1-{n}")}),
        "description" => json!({"description": format!("c2-{n}")}),
        "labels" => json!({"labels": [format!("c3-{n}")]}),
        "priority" => json!({"priority": priority_of(n)}),
        other => panic!("unknown writer {other}"),
    }
}

// ── admission refusals ─────────────────────────────────────────────────────

const FIRST_PAUSE: Duration = Duration::from_millis(5);
const LONGEST_PAUSE: Duration = Duration::from_millis(100);

fn client_refused<T>(outcome: &Result<T, orch_client::ClientError>) -> bool {
    matches!(
        outcome,
        Err(orch_client::ClientError::Remote(body))
            if body.code == orch_proto::error::ErrorCode::Overloaded
                && body.execution == orch_proto::error::Execution::NotExecuted
    )
}

/// The pauses between the attempts of one operation.
struct Backoff {
    until: Instant,
    pause: Duration,
}

impl Backoff {
    fn new(until: Instant) -> Self {
        Self {
            until,
            pause: FIRST_PAUSE,
        }
    }

    /// The next pause, or `None` if it would not end before the deadline.
    fn next(&mut self) -> Option<Duration> {
        let pause = self.pause;
        self.pause = (pause * 2).min(LONGEST_PAUSE);
        (Instant::now() + pause < self.until).then_some(pause)
    }
}

/// `attempt` until its outcome is not a refusal, or `until` is reached; the
/// last outcome either way.
async fn retry_request<T>(
    until: Instant,
    mut attempt: impl AsyncFnMut() -> Result<T, orch_client::ClientError>,
) -> Result<T, orch_client::ClientError> {
    let mut backoff = Backoff::new(until);
    loop {
        let outcome = attempt().await;
        let Some(pause) = client_refused(&outcome).then(|| backoff.next()).flatten() else {
            return outcome;
        };
        tokio::time::sleep(pause).await;
        // A busy host may wake this task late: nothing is sent again then.
        if Instant::now() >= until {
            return outcome;
        }
    }
}

// ── CLI clients ────────────────────────────────────────────────────────────

fn cli(sandbox: &Sandbox, resends: &AtomicU64, args: &[&str]) -> Result<String, String> {
    let out = admission::until_admitted(
        Instant::now() + hang::HANG_LIMIT,
        resends,
        &args,
        |out: &Output| admission::cli_not_admitted(out.status.code(), &out.stderr),
        || sandbox.run(args),
    );
    if out.status.success() {
        Ok(text(&out.stdout).trim().to_owned())
    } else {
        Err(format!("orch {args:?}: {}", text(&out.stderr)))
    }
}

fn spawn_field_writer(
    sandbox: Arc<Sandbox>,
    shared: Arc<Shared>,
    patch_dir: PathBuf,
    hot: String,
    field: &'static str,
    counter: fn(&Shared) -> &Writer,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let file = patch_dir.join(format!("{field}.json"));
        let mut n = 0_u64;
        while !shared.stopped() {
            n += 1;
            fs::write(&file, patch_for(field, n).to_string()).unwrap();
            counter(&shared).attempted.store(n, Ordering::SeqCst);
            match cli(
                &sandbox,
                &shared.resends,
                &[
                    "task",
                    "patch",
                    &hot,
                    "--file",
                    file.to_str().unwrap(),
                    "--quiet",
                ],
            ) {
                Ok(_) => counter(&shared).acked.store(n, Ordering::SeqCst),
                Err(err) => {
                    shared.fail(format!("cli {field} #{n}: {err}"));
                    return;
                }
            }
        }
    })
}

fn spawn_cli_creator(sandbox: Arc<Sandbox>, shared: Arc<Shared>, worker: String) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut n = 0_u64;
        while !shared.stopped() {
            n += 1;
            let step = |what: &str, result: Result<String, String>| -> Option<String> {
                *shared.creator_stage.lock().unwrap() =
                    (format!("#{n} after {what}"), Instant::now());
                result
                    .map_err(|err| shared.fail(format!("cli creator {what} #{n}: {err}")))
                    .ok()
            };
            *shared.creator_stage.lock().unwrap() = (format!("#{n} starting"), Instant::now());
            // Every third task is runnable by the worker, so the tick and
            // the collector write too.
            let title = format!("c4-{n}");
            let mut task_args = vec!["task", "add", &title, "-d", "created by cli 4", "--quiet"];
            let assignee_title = format!("w-{n}");
            if n.is_multiple_of(3) {
                task_args = vec![
                    "task",
                    "add",
                    &assignee_title,
                    "--assignee",
                    &worker,
                    "--quiet",
                ];
            }
            let Some(task) = step("task add", cli(&sandbox, &shared.resends, &task_args)) else {
                return;
            };
            let goal_title = format!("g-{n}");
            let Some(goal) = step(
                "goal add",
                cli(
                    &sandbox,
                    &shared.resends,
                    &["goal", "add", &goal_title, "--quiet"],
                ),
            ) else {
                return;
            };
            let body = format!("message {n}");
            let Some(message) = step(
                "msg send",
                cli(
                    &sandbox,
                    &shared.resends,
                    &["msg", "send", &worker, &body, "--from", "cli", "--quiet"],
                ),
            ) else {
                return;
            };
            let key = format!("short-{n}");
            let ttl = SHORT_TTL_MS.to_string();
            let set = cli(
                &sandbox,
                &shared.resends,
                &["context", "set", &key, "v", "--ttl", &ttl],
            );
            if step("context set", set).is_none() {
                return;
            }
            let mut created = shared.created.lock().unwrap();
            created.tasks.insert(task);
            created.goals.insert(goal);
            created.messages.insert(message);
            created.short_keys.push((key, Instant::now()));
        }
    })
}

// ── MCP clients ────────────────────────────────────────────────────────────

fn mcp_ok(response: &Value) -> Result<Value, String> {
    if response.get("error").is_some() || response["result"]["isError"] == json!(true) {
        return Err(response.to_string());
    }
    let text = response["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or("null");
    Ok(serde_json::from_str(text).unwrap_or(Value::Null))
}

/// `Mcp::call_tool`, sent again while refused at admission. Returns when the
/// answered attempt was sent, and its answer.
fn mcp_call(mcp: &mut Mcp, resends: &AtomicU64, tool: &str, arguments: &Value) -> (Instant, Value) {
    let mut sent = Instant::now();
    let response = admission::until_admitted(
        sent + hang::HANG_LIMIT,
        resends,
        &tool,
        admission::mcp_not_admitted,
        || {
            sent = Instant::now();
            mcp.call_tool(tool, arguments.clone())
        },
    );
    (sent, response)
}

fn mcp_client(sandbox: &Sandbox) -> Mcp {
    let mut mcp = Mcp::spawn(sandbox.orch(), &[]);
    let init = mcp.initialize();
    assert!(
        init.get("error").is_none(),
        "mcp initialize failed: {init}; {}",
        mcp.stderr()
    );
    mcp.notify("notifications/initialized", json!({}));
    mcp
}

fn spawn_mcp_priority_writer(
    sandbox: Arc<Sandbox>,
    shared: Arc<Shared>,
    patch_dir: PathBuf,
    hot: String,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut mcp = mcp_client(&sandbox);
        let file = patch_dir.join("priority.json");
        let mut n = 0_u64;
        let mut target = None;
        while !shared.stopped() {
            while !shared.gate.open(target) && !shared.stopped() {
                std::thread::sleep(Duration::from_millis(1));
            }
            if shared.stopped() {
                break;
            }
            n += 1;
            fs::write(&file, patch_for("priority", n).to_string()).unwrap();
            shared.priority.attempted.store(n, Ordering::SeqCst);
            let (_, response) = mcp_call(
                &mut mcp,
                &shared.resends,
                "task_patch",
                &json!({"id": hot, "file": file.to_str().unwrap()}),
            );
            match mcp_ok(&response) {
                Ok(_) => shared.priority.acked.store(n, Ordering::SeqCst),
                Err(err) => {
                    shared.fail(format!("mcp priority #{n}: {err}"));
                    return;
                }
            }
            target = Some(shared.gate.target_after_ack());
        }
        mcp.finish();
    })
}

fn spawn_mcp_creator(sandbox: Arc<Sandbox>, shared: Arc<Shared>) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut mcp = mcp_client(&sandbox);
        let mut n = 0_u64;
        // Outlives `stop`: it renews until just before the daemon is stopped.
        while shared.renewing() {
            n += 1;
            let result = (|| -> Result<(), String> {
                // Renewed before AND after the other work: under load the
                // task and key writes queue behind everyone else's, and one
                // renewal per round leaves `live` provably alive for too
                // little of the run.
                let renew = |mcp: &mut Mcp| -> Result<(), String> {
                    let renewal = shared.live.attempted.load(Ordering::SeqCst) + 1;
                    shared.live.attempted.store(renewal, Ordering::SeqCst);
                    let (sent, response) = mcp_call(
                        mcp,
                        &shared.resends,
                        "context_set",
                        &json!({"key": "live", "value": format!("live-{renewal}"), "ttl": LIVE_TTL_MS}),
                    );
                    mcp_ok(&response)?;
                    shared.live_acked(renewal, sent);
                    Ok(())
                };
                renew(&mut mcp)?;
                let arguments = json!({"title": format!("m2-{n}")});
                let task = mcp_ok(&mcp_call(&mut mcp, &shared.resends, "task_add", &arguments).1)?;
                let id = task["id"]
                    .as_str()
                    .ok_or("task_add returned no id")?
                    .to_owned();
                let key = format!("keep-m2-{n}");
                let arguments = json!({"key": key, "value": "kept"});
                mcp_ok(&mcp_call(&mut mcp, &shared.resends, "context_set", &arguments).1)?;
                // The renewal under test: a TTL'd key re-set before each sweep
                // could collect it.
                renew(&mut mcp)?;
                let mut created = shared.created.lock().unwrap();
                created.tasks.insert(id);
                created.context.insert(key);
                Ok(())
            })();
            if let Err(err) = result {
                shared.fail(format!("mcp creator #{n}: {err}"));
                return;
            }
            std::thread::sleep(Duration::from_millis(150));
        }
        mcp.finish();
    })
}

// ── in-process orch-client writers (the daemon-only variant) ──────────────

fn client_config(
    sandbox: &Sandbox,
    kind: orch_proto::handshake::CallerKind,
) -> orch_client::ClientConfig {
    let root = sandbox.root();
    orch_client::ClientConfig {
        cwd: root.clone(),
        project_root: Some(root),
        socket: Some(sandbox.socket()),
        test_socket_root: Some(sandbox.short_dir().to_path_buf()),
        caller: orch_proto::handshake::Caller {
            kind,
            agent_id: None,
            pid: None,
        },
        mode: orch_proto::handshake::SessionMode::Normal,
        agent_context: false,
    }
}

/// Run `work` on its own thread with its own `orch-client` connection and a
/// current-thread runtime: one more kind of client on the same socket.
fn spawn_client_thread<F>(
    sandbox: &Sandbox,
    shared: Arc<Shared>,
    name: &'static str,
    work: F,
) -> JoinHandle<()>
where
    F: for<'a> FnOnce(
            &'a mut orch_client::Client,
            &'a Shared,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), orch_client::ClientError>> + 'a>,
        > + Send
        + 'static,
{
    let config = client_config(sandbox, orch_proto::handshake::CallerKind::Cli);
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let result = async {
                let mut client = orch_client::Client::connect(&config).await?;
                work(&mut client, &shared).await
            }
            .await;
            if let Err(err) = result {
                shared.fail(format!("{name}: {err:?}"));
            }
        });
    })
}

fn new_task(title: &str, assignee: Option<&str>) -> orch_proto::ops::args::TaskCreateArgs {
    orch_proto::ops::args::TaskCreateArgs {
        title: short(title),
        description: None,
        priority: None,
        assignee: assignee.map(|id| orch_proto::bounded::Id::new(id).unwrap()),
        labels: None,
        depends_on: None,
        max_attempts: None,
        workspace_mode: None,
        review_criteria: None,
        scope: None,
        goal_id: None,
        attachments: None,
    }
}

fn short(text: &str) -> orch_proto::bounded::ShortText {
    orch_proto::bounded::ShortText::new(text).unwrap()
}

fn spawn_client_field_writer(
    sandbox: &Sandbox,
    shared: Arc<Shared>,
    hot: String,
    field: &'static str,
    counter: fn(&Shared) -> &Writer,
) -> JoinHandle<()> {
    use orch_proto::bounded::{BoundedVec, Id, Text};
    use orch_proto::ops::args::TaskUpdateFieldsArgs;
    spawn_client_thread(sandbox, shared, field, move |client, shared| {
        Box::pin(async move {
            let mut n = 0_u64;
            while !shared.stopped() {
                n += 1;
                let mut args = TaskUpdateFieldsArgs {
                    id: Id::new(hot.clone()).unwrap(),
                    title: None,
                    description: None,
                    priority: None,
                    labels: None,
                    attachments: None,
                };
                match field {
                    "title" => args.title = Some(short(&format!("c1-{n}"))),
                    "description" => {
                        args.description = Some(Text::new(format!("c2-{n}")).unwrap());
                    }
                    "labels" => {
                        args.labels =
                            Some(BoundedVec::new(vec![short(&format!("c3-{n}"))]).unwrap());
                    }
                    _ => args.priority = Some(i64::try_from(priority_of(n)).unwrap()),
                }
                counter(shared).attempted.store(n, Ordering::SeqCst);
                retry_request(shared.retry_until, async || {
                    client.task_update_fields(args.clone()).await
                })
                .await?;
                if field == "priority" {
                    // The sequence of THIS acknowledgement (same connection,
                    // no other call in between): the exact oracle's input.
                    let Some(seq) = client.last_commit_seq() else {
                        shared.fail("priority ack carried no commit_seq");
                        break;
                    };
                    shared.priority_acks.lock().unwrap().push((n, seq));
                }
                counter(shared).acked.store(n, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(3)).await;
            }
            Ok(())
        })
    })
}

fn spawn_client_creator(sandbox: &Sandbox, shared: Arc<Shared>, worker: String) -> JoinHandle<()> {
    use orch_proto::bounded::{Id, Text};
    use orch_proto::ops::args::{ContextSetArgs, GoalCreateArgs, MessageSendArgs};
    spawn_client_thread(sandbox, shared, "creator", move |client, shared| {
        Box::pin(async move {
            let mut n = 0_u64;
            while !shared.stopped() {
                n += 1;
                let until = shared.retry_until;
                let args = new_task(
                    &format!("c4-{n}"),
                    n.is_multiple_of(3).then_some(worker.as_str()),
                );
                let task =
                    retry_request(until, async || client.task_create(args.clone()).await).await?;
                let args = GoalCreateArgs {
                    title: short(&format!("g-{n}")),
                    description: None,
                    assignee: None,
                };
                let goal =
                    retry_request(until, async || client.goal_create(args.clone()).await).await?;
                let args = MessageSendArgs {
                    from_agent_id: Id::new("cli").unwrap(),
                    to_agent_id: Id::new(worker.clone()).unwrap(),
                    subject: short(""),
                    body: Text::new(format!("message {n}")).unwrap(),
                    ttl_ms: None,
                    reply_to: None,
                };
                let messages =
                    retry_request(until, async || client.message_send(args.clone()).await).await?;
                let key = format!("short-{n}");
                let args = ContextSetArgs {
                    key: Id::new(key.clone()).unwrap(),
                    value: Text::new("v").unwrap(),
                    ttl_ms: Some(SHORT_TTL_MS),
                };
                retry_request(until, async || client.context_set(args.clone()).await).await?;
                {
                    let mut created = shared.created.lock().unwrap();
                    created.tasks.insert(task.id);
                    created.goals.insert(goal.id);
                    created
                        .messages
                        .extend(messages.into_iter().map(|message| message.id));
                    created.short_keys.push((key, Instant::now()));
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Ok(())
        })
    })
}

/// Renewal `attempted + 1` of `live`; only the renewer calls it.
async fn renew_live(
    client: &mut orch_client::Client,
    shared: &Shared,
) -> Result<(), orch_client::ClientError> {
    use orch_proto::bounded::{Id, Text};
    use orch_proto::ops::args::ContextSetArgs;
    let renewal = shared.live.attempted.load(Ordering::SeqCst) + 1;
    shared.live.attempted.store(renewal, Ordering::SeqCst);
    let args = ContextSetArgs {
        key: Id::new("live").unwrap(),
        value: Text::new(format!("live-{renewal}")).unwrap(),
        ttl_ms: Some(LIVE_TTL_MS),
    };
    // `sent` is the attempt the daemon admitted.
    let mut sent = Instant::now();
    retry_request(shared.retry_until, async || {
        sent = Instant::now();
        client.context_set(args.clone()).await
    })
    .await?;
    shared.live_acked(renewal, sent);
    Ok(())
}

fn spawn_client_renewer(sandbox: &Sandbox, shared: Arc<Shared>) -> JoinHandle<()> {
    use orch_proto::bounded::{Id, Text};
    use orch_proto::ops::args::ContextSetArgs;
    spawn_client_thread(sandbox, shared, "renewer", move |client, shared| {
        Box::pin(async move {
            let mut n = 0_u64;
            // Outlives `stop`: it renews until just before the daemon is stopped.
            while shared.renewing() {
                n += 1;
                // Renewed before AND after the other work (see the MCP
                // renewer).
                renew_live(client, shared).await?;
                let args = new_task(&format!("m2-{n}"), None);
                let task = retry_request(shared.retry_until, async || {
                    client.task_create(args.clone()).await
                })
                .await?;
                let key = format!("keep-m2-{n}");
                let args = ContextSetArgs {
                    key: Id::new(key.clone()).unwrap(),
                    value: Text::new("kept").unwrap(),
                    ttl_ms: None,
                };
                retry_request(shared.retry_until, async || {
                    client.context_set(args.clone()).await
                })
                .await?;
                renew_live(client, shared).await?;
                {
                    let mut created = shared.created.lock().unwrap();
                    created.tasks.insert(task.id);
                    created.context.insert(key);
                }
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            Ok(())
        })
    })
}

// ── the observer (a web-equivalent reader over orch-client) ───────────────

#[derive(Default)]
struct ObserverReport {
    reads: u64,
    /// `(commit_seq, priority)` of every read, for `exact_priority_violations`.
    priority_reads: Vec<(u64, u64)>,
    /// Reads whose priority window was wider than one write: the priority
    /// check could not tell a lost update from a legitimate value there.
    priority_wide: u64,
    violations: Vec<String>,
    last_commit_seq: u64,
}

fn parse_counter(prefix: &str, value: &str) -> Option<u64> {
    value.strip_prefix(prefix)?.parse().ok()
}

fn spawn_observer(
    sandbox: &Sandbox,
    shared: Arc<Shared>,
    hot: String,
    fleet: Fleet,
) -> JoinHandle<ObserverReport> {
    let config = client_config(sandbox, orch_proto::handshake::CallerKind::Web);
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let mut report = ObserverReport::default();
            let mut client = match orch_client::Client::connect(&config).await {
                Ok(client) => client,
                Err(err) => {
                    report.violations.push(format!("observer connect: {err:?}"));
                    return report;
                }
            };
            let id = orch_proto::bounded::Id::new(hot).unwrap();
            let mut floor = (0_u64, 0_u64, 0_u64);
            // However this ends, the priority writer must not wait for us.
            struct Gone<'a>(&'a PriorityGate);
            impl Drop for Gone<'_> {
                fn drop(&mut self) {
                    self.0.observer_gone();
                }
            }
            let _gone = Gone(&shared.gate);
            shared.gate.observer_running();
            while !shared.stopped() {
                shared.gate.read_begins();
                // What was already acknowledged BEFORE this read started.
                let acked = (
                    shared.title.acked.load(Ordering::SeqCst),
                    shared.description.acked.load(Ordering::SeqCst),
                    shared.labels.acked.load(Ordering::SeqCst),
                    shared.priority.acked.load(Ordering::SeqCst),
                );
                let task = match retry_request(shared.retry_until, async || {
                    client
                        .task_get(orch_proto::ops::args::TaskGetArgs { id: id.clone() })
                        .await
                })
                .await
                {
                    Ok(task) => task,
                    Err(err) => {
                        report.violations.push(format!("observer read: {err:?}"));
                        return report;
                    }
                };
                // What can have been sent by the time this read ended: loaded
                // AFTER the read, so every write that could have committed
                // during it is inside [acked, attempted].
                let attempted = (
                    shared.title.attempted.load(Ordering::SeqCst),
                    shared.description.attempted.load(Ordering::SeqCst),
                    shared.labels.attempted.load(Ordering::SeqCst),
                    shared.priority.attempted.load(Ordering::SeqCst),
                );
                shared.gate.read_ends();
                report.reads += 1;
                shared.reads.store(report.reads, Ordering::SeqCst);
                let seq = client.last_commit_seq().unwrap_or(0);
                if seq < report.last_commit_seq {
                    report.violations.push(format!(
                        "commit_seq went backwards: {} after {}",
                        seq, report.last_commit_seq
                    ));
                }
                report.last_commit_seq = report.last_commit_seq.max(seq);
                let seen = (
                    parse_counter("c1-", &task.title),
                    parse_counter("c2-", &task.description),
                    task.labels.first().and_then(|l| parse_counter("c3-", l)),
                );
                for (name, seen, acked, attempted, floor) in [
                    ("title", seen.0, acked.0, attempted.0, &mut floor.0),
                    ("description", seen.1, acked.1, attempted.1, &mut floor.1),
                    ("labels", seen.2, acked.2, attempted.2, &mut floor.2),
                ] {
                    let Some(seen) = seen else {
                        report.violations.push(format!("{name}: unparsable value"));
                        continue;
                    };
                    if seen < acked {
                        report.violations.push(format!(
                            "LOST UPDATE: {name} reads {seen} after {acked} was acknowledged (commit_seq {seq})"
                        ));
                    }
                    if seen < *floor {
                        report.violations.push(format!(
                            "{name} went backwards: {seen} after {floor} (commit_seq {seq})"
                        ));
                    }
                    if seen > attempted {
                        report.violations.push(format!(
                            "{name} reads {seen}, a value never sent (attempted {attempted})"
                        ));
                    }
                    *floor = (*floor).max(seen);
                }
                let priority = u64::try_from(task.priority).unwrap_or(0);
                report.priority_reads.push((seq, priority));
                // The processes fleet's writer cannot get its commit_seq, so
                // its priority is judged by the (gated) window; the in-process
                // fleet's is judged exactly, after the join.
                if fleet == Fleet::Processes {
                    if attempted.3.saturating_sub(acked.3) > 1 {
                        report.priority_wide += 1;
                    }
                    if !priority_may_read(priority, acked.3, attempted.3) {
                        let allowed: Vec<_> = (acked.3..=attempted.3.max(acked.3))
                            .map(priority_of)
                            .collect();
                        report.violations.push(format!(
                            "LOST UPDATE: priority reads {priority}; write #{} was acknowledged \
                             before the read and #{} had been sent by its end (expected one of \
                             {allowed:?}, commit_seq {seq})",
                            acked.3, attempted.3
                        ));
                    }
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            report
        })
    })
}

/// No context key lost on renewal, judged while the daemon's sweeps run:
/// `live` is renewed far inside its TTL, so whenever the last acknowledged
/// renewal is provably still alive the key must be readable, at that renewal
/// or a newer one. Returns how many reads were judged and the violations.
fn spawn_live_observer(sandbox: &Sandbox, shared: Arc<Shared>) -> JoinHandle<(u64, Vec<String>)> {
    let config = client_config(sandbox, orch_proto::handshake::CallerKind::Web);
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let (mut checks, mut violations) = (0_u64, Vec::new());
            let mut client = match orch_client::Client::connect(&config).await {
                Ok(client) => client,
                Err(err) => return (checks, vec![format!("live observer connect: {err:?}")]),
            };
            while !shared.stopped() {
                let renewal = *shared.live_times.lock().unwrap();
                let read = retry_request(shared.retry_until, async || {
                    client
                        .context_get(orch_proto::ops::args::ContextGetArgs {
                            key: orch_proto::bounded::Id::new("live").unwrap(),
                        })
                        .await
                })
                .await;
                let read_done = Instant::now();
                let entry = match read {
                    Ok(entry) => entry,
                    Err(err) => {
                        violations.push(format!("live observer read: {err:?}"));
                        break;
                    }
                };
                if let Some((n, sent, _)) = renewal
                    && certainly_alive(sent, read_done)
                {
                    checks += 1;
                    shared.live_checks.store(checks, Ordering::SeqCst);
                    let age = read_done.saturating_duration_since(sent).as_millis();
                    let seq = client.last_commit_seq().unwrap_or(0);
                    match entry
                        .as_ref()
                        .and_then(|e| parse_counter("live-", &e.value))
                    {
                        None => violations.push(format!(
                            "LOST RENEWAL: `live` reads {entry:?} {age}ms after renewal #{n} \
                             was sent (ttl {LIVE_TTL_MS}ms, commit_seq {seq})"
                        )),
                        Some(m) if m < n => violations.push(format!(
                            "LOST RENEWAL: `live` rolled back to live-{m} after renewal #{n} \
                             was acknowledged (commit_seq {seq})"
                        )),
                        Some(m) if m > shared.live.attempted.load(Ordering::SeqCst) => {
                            violations.push(format!("`live` reads live-{m}, a value never sent"));
                        }
                        Some(_) => {}
                    }
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            (checks, violations)
        })
    })
}

// ── the TUI client ─────────────────────────────────────────────────────────

fn spawn_tui_driver(pane: Arc<TuiPane>, shared: Arc<Shared>) -> JoinHandle<()> {
    std::thread::spawn(move || {
        // A panic here (a tmux call over its deadline, a screen that never
        // came) must fail the run now, with the stage it died in, instead of
        // surfacing 60 s later as "tui created a task: false".
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drive_tui(&pane, &shared);
        }));
        if let Err(payload) = outcome {
            let (stage, since) = shared.tui_stage.lock().unwrap().clone();
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                .unwrap_or_default();
            shared.fail(format!(
                "tui driver died at `{stage}` after {}ms: {message}",
                since.elapsed().as_millis()
            ));
        }
    })
}

const TUI_ADMISSION_REFUSAL: &str = "✕ daemon operation queue is full or admission timed out";

fn tui_admission_refused(code: i32, screen: &str) -> bool {
    code == 7
        && screen
            .lines()
            .any(|line| line.trim() == TUI_ADMISSION_REFUSAL)
}

/// An exit takes precedence over a screen match, including when the wizard
/// disappears because the client died. The exit is classified by the driver.
fn wait_tui_screen(
    pane: &TuiPane,
    what: &str,
    deadline: Instant,
    ready: impl Fn(&str) -> bool,
) -> Option<()> {
    let mut screen = String::new();
    loop {
        if pane.has_exited() {
            return None;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}; screen:\n{screen}"
        );
        screen = pane.screen_until(deadline);
        if !pane.has_exited() && ready(&screen) {
            return Some(());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn drive_tui(pane: &TuiPane, shared: &Shared) {
    let mut n = 0;
    let mut restart_until = None;
    loop {
        let quit = drive_tui_session(pane, shared, &mut n, restart_until);
        let code = pane.exit_code();
        let screen = pane.screen();
        if code == 0 && quit.is_some() {
            return;
        }
        assert!(
            tui_admission_refused(code, &screen),
            "the TUI exited unexpectedly with status {code}; screen:\n{screen}"
        );
        let deadline = *restart_until.get_or_insert_with(|| Instant::now() + hang::HANG_LIMIT);
        assert!(
            Instant::now() < deadline,
            "the TUI exhausted its {:?} admission restart budget; screen:\n{screen}",
            hang::HANG_LIMIT
        );
        if !pane.restart(deadline) {
            return;
        }
        let restarts = shared.tui_restarts.fetch_add(1, Ordering::SeqCst) + 1;
        eprintln!("TUI restart #{restarts} after daemon admission refusal");
    }
}

fn drive_tui_session(
    pane: &TuiPane,
    shared: &Shared,
    n: &mut u64,
    restart_until: Option<Instant>,
) -> Option<()> {
    let stage = |what: String| *shared.tui_stage.lock().unwrap() = (what, Instant::now());
    stage("waiting for the dashboard".into());
    let deadline = Instant::now() + READY;
    wait_tui_screen(
        pane,
        "the dashboard",
        restart_until.map_or(deadline, |until| until.min(deadline)),
        |s| s.contains("ORCH") && !s.contains("No orch daemon"),
    )?;
    stage("sending t".into());
    pane.keys(&["t"]);
    while !shared.stopped() {
        *n += 1;
        let title = format!("tui-{n}");
        let wait = |ready: &dyn Fn(&str) -> bool, what: &str| {
            stage(format!("#{n} waiting for {what}"));
            wait_tui_screen(pane, what, Instant::now() + READY, ready)
        };
        let send = |what: &str, keys: &[&str]| {
            stage(format!("#{n} sending {what}"));
            pane.keys(keys);
        };
        send("n", &["n"]);
        wait(&|s| s.contains("Task title"), "the title step")?;
        stage(format!("#{n} typing the title"));
        pane.type_text(&title);
        wait(&|s| s.contains(&format!("> {title}")), "the typed title")?;
        send("Enter", &["Enter"]);
        wait(&|s| s.contains("Priority"), "the priority step")?;
        send("Enter", &["Enter"]);
        wait(&|s| s.contains("Assignee"), "the assignee step")?;
        send("Enter", &["Enter"]);
        wait(&|s| s.contains("Description"), "the description step")?;
        send("Tab", &["Tab"]);
        wait(
            &|s| {
                s.contains("ORCH")
                    && !s.contains("NEW TASK — step")
                    && !s.contains("No orch daemon")
            },
            "the wizard to close",
        )?;
        shared.created.lock().unwrap().tui_titles.push(title);
        stage(format!("#{n} created, pausing"));
        std::thread::sleep(Duration::from_millis(800));
    }
    stage("quitting the TUI".into());
    let screen = pane.screen();
    assert!(
        !screen.contains("No orch daemon"),
        "the TUI lost the daemon:\n{screen}"
    );
    pane.keys(&["q"]);
    Some(())
}

/// The least evidence a run must collect before it may end: hot-task reads by
/// the observer (more than) and `live` reads judged inside its TTL.
const MIN_READS: u64 = 20;
const MIN_LIVE_CHECKS: u64 = 10;
/// How far past `ORCH_STRESS_SECS` a run is extended to collect that evidence.
const EXTENSION_CAP: Duration = Duration::from_secs(120);

/// `None` when the observers have the evidence the assertions demand.
fn evidence_missing(shared: &Shared) -> Option<String> {
    let (reads, live) = (
        shared.reads.load(Ordering::SeqCst),
        shared.live_checks.load(Ordering::SeqCst),
    );
    (reads <= MIN_READS || live < MIN_LIVE_CHECKS)
        .then(|| format!("{reads} reads, {live} judged live reads"))
}

/// How long a leg may take to get going before the run is declared broken.
const LEGS_READY: Duration = hang::HANG_LIMIT;

/// Block until the run has evidence from every leg its assertions speak
/// about: the TUI has created a task (processes fleet), a never-renewed short
/// key has been set, and `live` has been renewed at least once.
fn wait_until_every_leg_works(
    shared: &Shared,
    pane: Option<&TuiPane>,
    fleet: Fleet,
    daemon: &DaemonChild,
) {
    let deadline = Instant::now() + LEGS_READY;
    loop {
        let (tui, short, live) = {
            let created = shared.created.lock().unwrap();
            (
                !created.tui_titles.is_empty(),
                !created.short_keys.is_empty(),
                shared.live_times.lock().unwrap().is_some(),
            )
        };
        let tui = tui || fleet != Fleet::Processes;
        if tui && short && live {
            return;
        }
        let failures = shared.failures.lock().unwrap().clone();
        assert!(
            failures.is_empty(),
            "a client failed before every leg was running: {failures:#?}"
        );
        assert!(
            Instant::now() < deadline,
            "after {LEGS_READY:?} not every leg was working (tui created a task: {tui}, \
             short key set: {short}, live renewed: {live}); TUI screen:\n{}\n\
             CLI creator: {}; TUI driver: {}; orch processes:\n{}\ndaemon log tail:\n{}",
            pane.map_or_else(|| "(no TUI)".to_owned(), TuiPane::screen),
            {
                let (stage, since) = &*shared.creator_stage.lock().unwrap();
                format!("{stage} {}ms ago", since.elapsed().as_millis())
            },
            {
                let (stage, since) = &*shared.tui_stage.lock().unwrap();
                format!("{stage} {}ms ago", since.elapsed().as_millis())
            },
            {
                let orch = orch_exe();
                // A child forked by this test and not yet exec'd shows as a
                // copy of the test binary.
                let this_test = std::env::current_exe().unwrap();
                process_table()
                    .iter()
                    .filter(|p| {
                        runs(p.pid, &orch)
                            || pane.is_some_and(|pane| pane.holds(p.pid))
                            || runs(p.pid, &this_test)
                    })
                    .map(|p| {
                        let exe = executable(p.pid);
                        format!("  pid {} ppid {} {exe:?}", p.pid, p.ppid)
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            },
            daemon
                .stderr()
                .lines()
                .rev()
                .take(30)
                .collect::<Vec<_>>()
                .join("\n")
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Named instants of one run, for the failure messages: a judgement that
/// depends on elapsed time must say how much elapsed.
struct Marks {
    started: Instant,
    marks: Vec<(&'static str, Instant)>,
}

impl Marks {
    fn new(started: Instant) -> Self {
        Self {
            started,
            marks: Vec::new(),
        }
    }
    fn note(&mut self, name: &'static str) {
        self.marks.push((name, Instant::now()));
    }
    fn at(&self, name: &str) -> Instant {
        self.marks
            .iter()
            .find(|(n, _)| *n == name)
            .unwrap_or_else(|| panic!("mark {name} was never taken"))
            .1
    }
    /// `name=+ms` since the clients started, in the order taken.
    fn render(&self) -> String {
        self.marks
            .iter()
            .map(|(name, at)| format!("{name}=+{}ms", at.duration_since(self.started).as_millis()))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

// ── offline judgement ──────────────────────────────────────────────────────

/// `(id → record)` of an entity directory's files.
fn entities(dir: &Path, ext: &str) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    for entry in fs::read_dir(dir).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') || name == "_index.json" || !name.ends_with(ext) {
            continue;
        }
        let body = fs::read_to_string(entry.path()).unwrap();
        let value: Value = if ext == ".yml" {
            serde_yaml_ng::from_str(&body).unwrap_or_else(|e| panic!("{name}: {e}"))
        } else {
            serde_json::from_str(&body).unwrap_or_else(|e| panic!("{name}: {e}"))
        };
        out.insert(name.trim_end_matches(ext).to_owned(), value);
    }
    out
}

fn index(dir: &Path, key: &str) -> BTreeMap<String, Value> {
    let body = fs::read_to_string(dir.join("_index.json")).unwrap();
    let rows: Vec<Value> = serde_json::from_str(&body).unwrap();
    rows.into_iter()
        .map(|row| (row[key].as_str().unwrap().to_owned(), row))
        .collect()
}

/// Entity files and index agree, id for id, and each indexed record is the
/// record in the file.
fn assert_store_consistent(
    state: &Path,
    store: &str,
    ext: &str,
    key: &str,
) -> BTreeMap<String, Value> {
    let dir = state.join(store);
    let files = entities(&dir, ext);
    let indexed = index(&dir, key);
    let only_files: Vec<_> = files.keys().filter(|k| !indexed.contains_key(*k)).collect();
    let only_index: Vec<_> = indexed.keys().filter(|k| !files.contains_key(*k)).collect();
    assert!(
        only_files.is_empty() && only_index.is_empty(),
        "{store}: entity files and index disagree: {} files not indexed {only_files:?}; \
         {} indexed without a file {only_index:?}",
        only_files.len(),
        only_index.len()
    );
    for (id, record) in &files {
        assert_eq!(
            &indexed[id], record,
            "{store}/{id}: index row != entity file"
        );
    }
    files
}

/// Which clients mutate the project.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fleet {
    /// The real thing: `orch tui` in tmux, four `orch` CLI processes, two
    /// `orch mcp` bridges.
    Processes,
    /// The same operations from in-process `orch-client` connections: four
    /// field writers, a creator and a renewer. No process fan-out, so it is
    /// quick and does not depend on the frontend cutover.
    InProcess,
}

struct Fixtures {
    worker: String,
    parked: String,
    hot: String,
}

fn fixtures(sandbox: &Sandbox, resends: &AtomicU64) -> Fixtures {
    let worker = cli(
        sandbox,
        resends,
        &[
            "agent",
            "add",
            "worker",
            "--adapter",
            "shell",
            "--command",
            "true",
            "--quiet",
        ],
    )
    .unwrap();
    let parked = cli(
        sandbox,
        resends,
        &[
            "agent",
            "add",
            "parked",
            "--adapter",
            "shell",
            "--command",
            "true",
            "--quiet",
        ],
    )
    .unwrap();
    cli(sandbox, resends, &["agent", "disable", &parked]).unwrap();
    // The hot task is assigned to the disabled agent, so the dispatcher never
    // runs it: only the clients write its fields.
    let hot = cli(
        sandbox,
        resends,
        &[
            "task",
            "add",
            "c1-0",
            "-d",
            "c2-0",
            "-l",
            "c3-0",
            "-p",
            "1",
            "--assignee",
            &parked,
            "--quiet",
        ],
    )
    .unwrap();
    for i in 0..4 {
        cli(
            sandbox,
            resends,
            &["context", "set", &format!("keep-{i}"), "seed"],
        )
        .unwrap();
    }
    cli(
        sandbox,
        resends,
        &[
            "context",
            "set",
            "live",
            "live-0",
            "--ttl",
            &LIVE_TTL_MS.to_string(),
        ],
    )
    .unwrap();
    Fixtures {
        worker,
        parked,
        hot,
    }
}

/// One more renewal of `live`, sent by the test thread itself.
struct FinalRenewal {
    runtime: tokio::runtime::Runtime,
    client: Result<orch_client::Client, orch_client::ClientError>,
}

impl FinalRenewal {
    fn connect(sandbox: &Sandbox) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let config = client_config(sandbox, orch_proto::handshake::CallerKind::Cli);
        let client = runtime.block_on(orch_client::Client::connect(&config));
        Self { runtime, client }
    }

    /// Renewal `acked + 1`, recorded exactly like the renewer's. Call only
    /// once the renewer has been joined.
    fn renew(&mut self, shared: &Shared) {
        use orch_proto::bounded::{Id, Text};
        use orch_proto::ops::args::ContextSetArgs;
        let n = shared.live.acked.load(Ordering::SeqCst) + 1;
        let client = match &mut self.client {
            Ok(client) => client,
            Err(err) => return shared.fail(format!("final renewal connect: {err:?}")),
        };
        shared.live.attempted.store(n, Ordering::SeqCst);
        let args = ContextSetArgs {
            key: Id::new("live").unwrap(),
            value: Text::new(format!("live-{n}")).unwrap(),
            ttl_ms: Some(LIVE_TTL_MS),
        };
        let mut sent = Instant::now();
        let result = self
            .runtime
            .block_on(retry_request(shared.retry_until, async || {
                sent = Instant::now();
                client.context_set(args.clone()).await
            }));
        match result {
            Ok(_) => shared.live_acked(n, sent),
            Err(err) => shared.fail(format!("final renewal #{n}: {err:?}")),
        }
    }
}

/// Whatever way `run_stress` ends, stop the client threads and kill the TUI
/// leg. A failed assertion unwinds only the test thread: the TUI driver
/// thread still holds the pane, so its `Drop` never runs and `orch tui`
/// (with its pane script and tmux server) would outlive the test and fail
/// the process-table assertions of unrelated tests (F-B2b-3).
struct RunGuard {
    shared: Arc<Shared>,
    pane: Option<Arc<TuiPane>>,
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        self.shared.renew_stop.store(true, Ordering::SeqCst);
        if let Some(pane) = &self.pane {
            pane.terminate();
        }
    }
}

fn stress_shared() -> Arc<Shared> {
    Arc::new(Shared {
        stop: AtomicBool::new(false),
        title: Writer::default(),
        description: Writer::default(),
        labels: Writer::default(),
        priority: Writer::default(),
        live: Writer::default(),
        renew_stop: AtomicBool::new(false),
        reads: AtomicU64::new(0),
        live_checks: AtomicU64::new(0),
        gate: PriorityGate::default(),
        priority_acks: Mutex::default(),
        creator_stage: Mutex::new(("not started".into(), Instant::now())),
        tui_stage: Mutex::new(("not started".into(), Instant::now())),
        tui_restarts: AtomicU64::new(0),
        resends: AtomicU64::new(0),
        live_times: Mutex::new(None),
        retry_until: Instant::now() + LEGS_READY + stress_duration() + EXTENSION_CAP,
        failures: Mutex::default(),
        created: Mutex::default(),
    })
}

fn run_stress(fleet: Fleet) {
    let sandbox = Arc::new(Sandbox::new());
    sandbox.init_project();
    let mut daemon = start_ready(&sandbox, &["--dispatch", "on"], "owner");
    let shared = stress_shared();
    let fixtures = fixtures(&sandbox, &shared.resends);
    let (worker, hot) = (fixtures.worker.clone(), fixtures.hot.clone());

    let patch_dir = sandbox.root().join("stress-patches");
    fs::create_dir(&patch_dir).unwrap();

    // ── launch every client ──
    let mut marks = Marks::new(Instant::now());
    let mut guard = RunGuard {
        shared: shared.clone(),
        pane: None,
    };
    let mut threads = Vec::new();
    let renewer;
    match fleet {
        Fleet::Processes => {
            let tui = Arc::new(TuiPane::launch_at(
                &sandbox.root(),
                &sandbox.socket(),
                sandbox.short_dir(),
                "tui",
                &[],
            ));
            guard.pane = Some(tui.clone());
            for (field, counter) in [
                ("title", (|s: &Shared| &s.title) as fn(&Shared) -> &Writer),
                ("description", |s| &s.description),
                ("labels", |s| &s.labels),
            ] {
                threads.push(spawn_field_writer(
                    sandbox.clone(),
                    shared.clone(),
                    patch_dir.clone(),
                    hot.clone(),
                    field,
                    counter,
                ));
            }
            threads.push(spawn_cli_creator(
                sandbox.clone(),
                shared.clone(),
                worker.clone(),
            ));
            threads.push(spawn_mcp_priority_writer(
                sandbox.clone(),
                shared.clone(),
                patch_dir.clone(),
                hot.clone(),
            ));
            renewer = spawn_mcp_creator(sandbox.clone(), shared.clone());
            threads.push(spawn_tui_driver(tui.clone(), shared.clone()));
        }
        Fleet::InProcess => {
            for (field, counter) in [
                ("title", (|s: &Shared| &s.title) as fn(&Shared) -> &Writer),
                ("description", |s| &s.description),
                ("labels", |s| &s.labels),
                ("priority", |s| &s.priority),
            ] {
                threads.push(spawn_client_field_writer(
                    &sandbox,
                    shared.clone(),
                    hot.clone(),
                    field,
                    counter,
                ));
            }
            threads.push(spawn_client_creator(
                &sandbox,
                shared.clone(),
                worker.clone(),
            ));
            renewer = spawn_client_renewer(&sandbox, shared.clone());
        }
    }

    // ── the clock starts when every leg is really running ──
    // A leg that is slow to start (a TUI in a cold tmux, an emulated CPU)
    // must not eat the run: the assertions below claim that the TUI created
    // a task, that a short key outlived its TTL and that `live` was renewed,
    // so the run is `duration` of ALL of them working, not of whoever was
    // ready first.
    wait_until_every_leg_works(&shared, guard.pane.as_deref(), fleet, &daemon);
    marks.note("legs_ready");
    let started = Instant::now();
    let observer = spawn_observer(&sandbox, shared.clone(), hot.clone(), fleet);
    let live_observer = spawn_live_observer(&sandbox, shared.clone());

    // ── let them fight ──
    // At least `duration`, and until the observers have the evidence the
    // assertions below demand. How many reads fit in a second is the host's
    // business (a read queues behind every durable write, and a loaded or
    // emulated machine makes both slow); how many are JUDGED is the test's.
    // So the run is extended, up to `EXTENSION_CAP`, rather than failed for
    // being slow, and it still fails if the evidence never comes.
    let duration = stress_duration();
    while shared.failures.lock().unwrap().is_empty() {
        let elapsed = started.elapsed();
        if elapsed >= duration + EXTENSION_CAP
            || (elapsed >= duration && evidence_missing(&shared).is_none())
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    shared.stop.store(true, Ordering::SeqCst);
    marks.note("stop_flag");
    let mut panicked = Vec::new();
    for thread in threads {
        if let Err(payload) = thread.join() {
            panicked.push(format!("{payload:?}"));
        }
    }
    let mut report = observer.join().unwrap();
    if fleet == Fleet::InProcess {
        let writes = shared.priority_acks.lock().unwrap().clone();
        // Every priority write sent was acknowledged: an unresolved send would
        // leave a commit the oracle has no sequence for.
        if writes.last().map_or(0, |w| w.0) != shared.priority.attempted.load(Ordering::SeqCst) {
            report.violations.push(format!(
                "priority write #{} was sent but never acknowledged (last acknowledged: #{})",
                shared.priority.attempted.load(Ordering::SeqCst),
                writes.last().map_or(0, |w| w.0)
            ));
        }
        report
            .violations
            .extend(exact_priority_violations(&writes, &report.priority_reads));
    }
    let (live_checks, live_violations) = live_observer.join().unwrap();
    marks.note("clients_joined");

    marks.note("tui_quit");

    // The renewer ran through all of the above; stop it only now so `live`
    // was renewed as close to the daemon stop as it can be. Its last renewal
    // can be a full renewal period (and a slow join) older than the stop, so
    // one more is sent from here, on a connection made beforehand, right
    // before the stop: the post-stop assertion is only worth anything if the
    // stop can be acknowledged inside the key's TTL.
    let mut last = FinalRenewal::connect(&sandbox);
    shared.renew_stop.store(true, Ordering::SeqCst);
    if let Err(payload) = renewer.join() {
        panicked.push(format!("{payload:?}"));
    }
    marks.note("renewer_joined");
    last.renew(&shared);
    marks.note("final_renewal_acked");

    // ── stop the owner so every write is on disk, then judge offline ──
    marks.note("daemon_stop_sent");
    let stop = sandbox.run(&["daemon", "stop"]);
    assert!(stop.status.success(), "{}", text(&stop.stderr));
    marks.note("daemon_stop_acked");
    let status = daemon.wait_exit(READY);
    marks.note("daemon_exited");
    assert_eq!(status.code(), Some(0), "daemon: {}", daemon.stderr());

    let failures = shared.failures.lock().unwrap().clone();
    assert!(panicked.is_empty(), "client threads panicked: {panicked:?}");
    assert!(
        failures.is_empty(),
        "client operations failed: {failures:#?}"
    );
    assert!(
        report.reads > MIN_READS,
        "the observer barely ran: {} reads in {}ms (needed more than {MIN_READS}; the run was \
         extended to at most {}ms before giving up); {}",
        report.reads,
        started.elapsed().as_millis(),
        (duration + EXTENSION_CAP).as_millis(),
        marks.render()
    );
    assert!(
        report.violations.is_empty(),
        "{} ordering violations in {} reads, first: {:#?}",
        report.violations.len(),
        report.reads,
        &report.violations[..report.violations.len().min(10)]
    );
    assert!(
        live_violations.is_empty(),
        "{} lost renewals in {live_checks} judged reads, first: {:#?}",
        live_violations.len(),
        &live_violations[..live_violations.len().min(10)]
    );
    assert!(
        live_checks >= MIN_LIVE_CHECKS,
        "`live` was judged only {live_checks}/{MIN_LIVE_CHECKS} times in {}ms (the run was \
         extended to at most {}ms): the renewals never kept it provably alive; \
         last renewal #{}; {}",
        started.elapsed().as_millis(),
        (duration + EXTENSION_CAP).as_millis(),
        shared.live.acked.load(Ordering::SeqCst),
        marks.render()
    );
    // The priority check says something only where its window is one write
    // wide; the gate makes that every read, so most reads must be.
    assert!(
        fleet == Fleet::InProcess || report.priority_wide * 5 <= report.reads,
        "the priority check was blind: {} of {} reads had a window wider than one write",
        report.priority_wide,
        report.reads
    );

    let strong = judge(&sandbox, &shared, &fixtures, duration, fleet, &marks);
    // Greppable run summary (`--nocapture`): the strong branch is the
    // post-stop "renewed key present" assertion, which only applies when the
    // stop was acknowledged inside the key's TTL; its rate over a batch of
    // runs is the evidence that the assertion is not vacuous.
    eprintln!(
        "STRESS_SUMMARY fleet={} elapsed_ms={} reads={} priority_wide={} priority_writes={} \
         live_checks={} tui_restarts={} resends={} strong_branch={strong}",
        if fleet == Fleet::Processes {
            "processes"
        } else {
            "in-process"
        },
        started.elapsed().as_millis(),
        report.reads,
        report.priority_wide,
        shared.priority.acked.load(Ordering::SeqCst),
        live_checks,
        shared.tui_restarts.load(Ordering::SeqCst),
        shared.resends.load(Ordering::SeqCst)
    );
    let log = daemon.stderr();
    let bad: Vec<_> = log
        .lines()
        .filter(|line| {
            let line = line.to_ascii_lowercase();
            line.contains("error") || line.contains("panicked")
        })
        .collect();
    assert!(bad.is_empty(), "daemon log carries errors: {bad:#?}");
}

fn judge(
    sandbox: &Sandbox,
    shared: &Shared,
    fixtures: &Fixtures,
    duration: Duration,
    fleet: Fleet,
    marks: &Marks,
) -> bool {
    let Fixtures {
        worker,
        parked,
        hot,
    } = fixtures;
    let state = sandbox.state_dir();
    let tasks = assert_store_consistent(&state, "tasks", ".yml", "id");
    let goals = assert_store_consistent(&state, "goals", ".yml", "id");
    let agents = assert_store_consistent(&state, "agents", ".yml", "id");
    let messages = assert_store_consistent(&state, "messages", ".json", "id");
    let context = assert_store_consistent(&state, "context", ".json", "key");

    // The hot task: the last acknowledged write of each field is its value.
    let acked = |writer: &Writer| writer.acked.load(Ordering::SeqCst);
    let hot_task = &tasks[hot];
    assert_eq!(hot_task["title"], format!("c1-{}", acked(&shared.title)));
    assert_eq!(
        hot_task["description"],
        format!("c2-{}", acked(&shared.description))
    );
    assert_eq!(
        hot_task["labels"],
        json!([format!("c3-{}", acked(&shared.labels))])
    );
    assert_eq!(
        hot_task["priority"],
        json!(priority_of(acked(&shared.priority)))
    );
    assert_eq!(
        hot_task["status"], "todo",
        "the dispatcher touched the hot task"
    );
    for (name, writer) in [
        ("title", &shared.title),
        ("description", &shared.description),
        ("labels", &shared.labels),
        ("priority", &shared.priority),
        ("live", &shared.live),
    ] {
        assert!(acked(writer) > 3, "{name} writer made no progress");
    }

    // Everything any client was told about exists.
    let created = shared.created.lock().unwrap();
    for id in &created.tasks {
        assert!(tasks.contains_key(id), "acknowledged task {id} is missing");
    }
    for id in &created.goals {
        assert!(goals.contains_key(id), "acknowledged goal {id} is missing");
    }
    for id in &created.messages {
        assert!(
            messages.contains_key(id),
            "acknowledged message {id} is missing"
        );
    }
    assert!(
        agents.contains_key(worker) && agents.contains_key(parked),
        "seeded agents are missing"
    );
    assert!(created.tasks.len() > 5, "creators made no progress");
    if fleet == Fleet::Processes {
        let titles: BTreeSet<_> = tasks.values().filter_map(|t| t["title"].as_str()).collect();
        assert!(!created.tui_titles.is_empty(), "the TUI created nothing");
        for title in &created.tui_titles {
            assert!(
                titles.contains(title.as_str()),
                "TUI task {title} is missing"
            );
        }
    }

    // Context: nothing lost on renewal, expiry really ran.
    for i in 0..4 {
        assert!(
            context.contains_key(&format!("keep-{i}")),
            "seed key keep-{i} lost"
        );
    }
    for key in &created.context {
        assert!(context.contains_key(key), "no-TTL key {key} lost");
    }
    // `live` after the stop. The daemon's sweep stops when the stop is
    // handled (before the stop command returns), so a renewal sent at `sent`
    // is certain to be there only if the stop was acknowledged inside its TTL.
    // Later than that it may legitimately have expired (a slow join, a slow
    // emulated CPU): then it may be gone, but it must never be a value that
    // is not the last acknowledged renewal. The in-run check in the observer
    // is what proves no renewal is lost while the sweeps run.
    let live_acked = acked(&shared.live);
    let (n, live_sent, live_ack_at) = shared
        .live_times
        .lock()
        .unwrap()
        .expect("live was never renewed");
    assert_eq!(n, live_acked, "the renewal record and the counter disagree");
    let rel = |at: Instant| at.duration_since(marks.started).as_millis();
    let stop_acked = marks.at("daemon_stop_acked");
    let live_now = context.get("live").map(|record| record["value"].clone());
    let timeline = format!(
        "last renewal live-{live_acked} sent +{}ms acked +{}ms (ttl {LIVE_TTL_MS}ms); \
         stop acked {}ms after it was sent; {}",
        rel(live_sent),
        rel(live_ack_at),
        stop_acked.saturating_duration_since(live_sent).as_millis(),
        marks.render()
    );
    let strong = certainly_alive(live_sent, stop_acked);
    if strong {
        assert_eq!(
            live_now,
            Some(json!(format!("live-{live_acked}"))),
            "the renewed key was lost or rolled back inside its TTL: {timeline}"
        );
    } else if let Some(value) = live_now {
        assert_eq!(
            value,
            json!(format!("live-{live_acked}")),
            "the renewed key was rolled back: {timeline}"
        );
    }
    // The sweep stopped when the daemon was stopped, not when we looked.
    let ended = stop_acked;
    let expired: Vec<_> = created
        .short_keys
        .iter()
        .filter(|(_, set_at)| ended.duration_since(*set_at) > Duration::from_secs(4))
        .collect();
    for (key, _) in &expired {
        assert!(
            !context.contains_key(key),
            "never-renewed {key} survived its TTL"
        );
    }
    if duration >= Duration::from_secs(8) {
        assert!(!expired.is_empty(), "no short key was old enough to expire");
    }
    strong
}

#[test]
fn tui_cli_and_mcp_clients_mutating_one_project_leave_files_equal_to_the_index_and_lose_nothing() {
    run_stress(Fleet::Processes);
}

#[test]
fn daemon_client_writers_mutating_one_project_leave_files_equal_to_the_index_and_lose_nothing() {
    run_stress(Fleet::InProcess);
}

// ── the checker's own contract (pure, no daemon) ───────────────────────────

#[test]
fn priority_window_accepts_every_write_that_can_commit_during_the_read() {
    // F-S2: write #5 acknowledged before the read, #6 and #7 committed while
    // it ran. priority_of(7) = 4 is legitimate.
    assert!(priority_may_read(priority_of(7), 5, 7));
    assert!(priority_may_read(priority_of(5), 5, 7));
    assert!(priority_may_read(priority_of(6), 5, 7));
}

#[test]
fn priority_window_accepts_the_seed_before_any_write() {
    assert!(priority_may_read(priority_of(0), 0, 0));
    assert!(priority_may_read(priority_of(1), 0, 1));
}

#[test]
fn priority_window_rejects_a_value_older_than_the_last_acknowledged_write() {
    // Rolled back to write #4 after #5 was acknowledged and #6 sent.
    assert!(!priority_may_read(priority_of(4), 5, 6));
    // A value of a write never sent.
    assert!(!priority_may_read(priority_of(6), 5, 5));
}

#[test]
fn priority_window_is_blind_only_once_it_spans_a_full_cycle() {
    let values = |acked, attempted| -> BTreeSet<u64> {
        (1..=4)
            .filter(|v| priority_may_read(*v, acked, attempted))
            .collect()
    };
    assert_eq!(values(5, 5).len(), 1);
    assert_eq!(values(5, 6).len(), 2);
    assert_eq!(values(5, 8).len(), 4, "a 4-write window allows everything");
}

#[test]
fn priority_gate_holds_the_writer_until_a_read_that_began_after_its_ack_finished() {
    let gate = PriorityGate::default();
    assert!(!gate.open(None), "no write before the observer runs");
    gate.observer_running();
    assert!(gate.open(None), "the first write needs no read");
    gate.read_begins(); // read 1 is in flight when write #n is acknowledged
    let target = Some(gate.target_after_ack());
    assert!(!gate.open(target));
    gate.read_ends(); // read 1 began before the ack: not enough
    assert!(!gate.open(target));
    gate.read_begins(); // read 2 began after the ack
    assert!(!gate.open(target));
    gate.read_ends();
    assert!(gate.open(target));
    gate.observer_gone();
    assert!(
        gate.open(Some(u64::MAX)),
        "a dead observer never blocks the writer"
    );
}

// ── the exact priority oracle's own contract (pure, no daemon) ─────────────

#[test]
fn exact_priority_oracle_accepts_the_f_s2_shape_two_writes_after_the_acked_one() {
    // F-S2: #5 acknowledged at 60; #6 and #7 committed (64, 66) while a slow
    // read ran and it returned at sequence 69 with priority_of(7) = 4.
    let writes = [(5, 60), (6, 64), (7, 66)];
    assert!(exact_priority_violations(&writes, &[(69, priority_of(7))]).is_empty());
}

#[test]
fn exact_priority_oracle_rejects_a_stale_value_however_many_writes_came_after() {
    let writes = [(5, 60), (6, 64), (7, 66)];
    // At sequence 69 the latest committed write is #7 (4): #5's value (2) and
    // #6's (3) are lost updates, even though both were acknowledged earlier.
    assert_eq!(
        exact_priority_violations(&writes, &[(69, priority_of(5)), (69, priority_of(6))]).len(),
        2
    );
}

#[test]
fn exact_priority_oracle_counts_a_write_that_committed_before_the_read_but_was_acked_after() {
    // #6 committed at 64; its reply reached the writer later than the read's
    // reply, so no counter had it acknowledged. A read at sequence 65 must
    // already show it (ack-lag form of the F-S2 hits).
    let writes = [(5, 60), (6, 64)];
    assert!(exact_priority_violations(&writes, &[(65, priority_of(6))]).is_empty());
    assert_eq!(
        exact_priority_violations(&writes, &[(65, priority_of(5))]).len(),
        1
    );
}

#[test]
fn exact_priority_oracle_does_not_count_a_write_committed_after_the_read() {
    // A read at sequence 63 predates #6 (64): it must still show #5.
    let writes = [(5, 60), (6, 64)];
    assert!(exact_priority_violations(&writes, &[(63, priority_of(5))]).is_empty());
    assert_eq!(
        exact_priority_violations(&writes, &[(63, priority_of(6))]).len(),
        1
    );
}

#[test]
fn exact_priority_oracle_treats_a_read_at_a_writes_own_sequence_as_seeing_it() {
    let writes = [(1, 40)];
    assert!(exact_priority_violations(&writes, &[(40, priority_of(1))]).is_empty());
    assert_eq!(
        exact_priority_violations(&writes, &[(40, priority_of(0))]).len(),
        1
    );
}

#[test]
fn exact_priority_oracle_expects_the_seed_before_any_write() {
    assert!(exact_priority_violations(&[], &[(30, priority_of(0))]).is_empty());
    assert_eq!(
        exact_priority_violations(&[(1, 40)], &[(30, priority_of(1))]).len(),
        1
    );
}

#[test]
fn exact_priority_oracle_stays_informative_when_many_writes_pile_up_between_reads() {
    // The case the window cannot do: 12 writes between two reads. The second
    // read must show #12, and #8 (same value as #12 mod 4) is the one stale
    // value it cannot tell apart; #11 is caught.
    let writes: Vec<_> = (1..=12).map(|n| (n, 100 + n)).collect();
    assert!(exact_priority_violations(&writes, &[(112, priority_of(12))]).is_empty());
    assert_eq!(
        exact_priority_violations(&writes, &[(112, priority_of(11))]).len(),
        1
    );
}

#[test]
fn exact_priority_oracle_rejects_acknowledgements_that_are_not_in_commit_order() {
    assert_eq!(exact_priority_violations(&[(1, 40), (2, 40)], &[]).len(), 1);
    assert_eq!(exact_priority_violations(&[(1, 40), (3, 50)], &[]).len(), 1);
}

// ── the refusal retry's own contract (pure, no daemon) ─────────────────────

fn remote_error(
    code: orch_proto::error::ErrorCode,
    execution: orch_proto::error::Execution,
) -> orch_client::ClientError {
    orch_client::ClientError::Remote(orch_proto::error::ErrorBody::new(
        code, "refused", execution,
    ))
}

fn refusal() -> orch_client::ClientError {
    remote_error(
        orch_proto::error::ErrorCode::Overloaded,
        orch_proto::error::Execution::NotExecuted,
    )
}

/// What `retry_request` returns, and how often it asked, when attempt `n`
/// returns `outcome(n)`.
fn retried(
    window: Duration,
    mut outcome: impl FnMut(u32) -> Result<(), orch_client::ClientError>,
) -> (u32, Result<(), orch_client::ClientError>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut attempts = 0;
    let last = runtime.block_on(retry_request(Instant::now() + window, async || {
        attempts += 1;
        outcome(attempts)
    }));
    (attempts, last)
}

#[test]
fn a_refused_operation_is_sent_again_until_it_is_admitted() {
    let (attempts, outcome) = retried(Duration::from_secs(10), |n| {
        if n < 3 { Err(refusal()) } else { Ok(()) }
    });
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(attempts, 3);
}

#[test]
fn a_refusal_that_outlasts_the_deadline_is_returned() {
    let window = Duration::from_millis(400);
    let started = Instant::now();
    let (attempts, outcome) = retried(window, |_| Err(refusal()));
    assert!(client_refused(&outcome), "{outcome:?}");
    // It waited for the deadline, give or take the last pause, and backed
    // off instead of spinning.
    assert!(started.elapsed() >= window - LONGEST_PAUSE);
    assert!((3..=16).contains(&attempts), "{attempts} attempts");

    let (attempts, _) = retried(Duration::ZERO, |_| Err(refusal()));
    assert_eq!(attempts, 1, "no attempt follows the deadline");
}

#[test]
fn a_pause_that_ends_after_the_deadline_sends_nothing_more() {
    let window = Duration::from_secs(1);
    let (attempts, outcome) = retried(window, |n| {
        if n > 1 {
            return Ok(());
        }
        // Runs as soon as the pause yields and holds the runtime's only
        // thread past the deadline, so the pause ends late.
        tokio::spawn(async move { std::thread::sleep(window) });
        Err(refusal())
    });
    assert_eq!(attempts, 1, "sent again after the deadline");
    assert!(client_refused(&outcome), "{outcome:?}");
}

#[test]
fn only_an_unexecuted_overload_is_sent_again() {
    use orch_proto::error::{ErrorCode, Execution};
    let others: [fn() -> orch_client::ClientError; 5] = [
        // The outcome of these is not known to be "nothing ran".
        || remote_error(ErrorCode::Overloaded, Execution::Unknown),
        || remote_error(ErrorCode::Overloaded, Execution::Completed),
        // Nothing ran, but it is not an overload.
        || remote_error(ErrorCode::ShuttingDown, Execution::NotExecuted),
        || remote_error(ErrorCode::Conflict, Execution::NotExecuted),
        // A lost reply.
        || {
            orch_client::ClientError::Connection(orch_client::NoDaemon::no_daemon(
                "/p",
                orch_proto::error::NoDaemonDetail::RequestOutcomeUnknown,
            ))
        },
    ];
    for error in others {
        let (attempts, outcome) = retried(Duration::from_secs(10), |_| Err(error()));
        assert!(outcome.is_err());
        assert_eq!(attempts, 1, "{}", error().render(false));
    }
}

// ── the CLI and MCP resend's own contract ──────────────────────────────────

/// Exit 7 answers that must never be sent again: the outcome is open, the
/// change ran, the refusal was no admission refusal, or nothing says which.
const NOT_RESENT: [&str; 9] = [
    "Change was not executed: the daemon is shutting down.",
    "Change was not executed: storage unavailable.",
    "Change was not executed: storage quota exceeded.",
    "The daemon could not establish whether the change ran.",
    "Change outcome is unknown because no usable reply arrived.",
    "Change committed. Its result is unavailable.",
    "Change was not executed.",
    "Could not open a usable daemon session. No change was sent.",
    "storage overloaded",
];

#[test]
fn only_exit_7_with_the_admission_refusal_alone_counts_as_a_refused_command() {
    let refusal = format!("  ✕ {}\n", admission::NOT_ADMITTED);
    assert!(admission::cli_not_admitted(Some(7), refusal.as_bytes()));
    for code in [Some(0), Some(1), None] {
        assert!(!admission::cli_not_admitted(code, refusal.as_bytes()));
    }
    for other in [
        String::new(),
        "  ✕ daemon is stopping\n".into(),
        format!("{refusal}  ✕ another error\n"),
        format!("  ✕ store: {}\n", admission::NOT_ADMITTED),
        format!("  ✕ {} after a write\n", admission::NOT_ADMITTED),
    ] {
        assert!(
            !admission::cli_not_admitted(Some(7), other.as_bytes()),
            "{other:?}"
        );
    }
}

#[test]
fn only_a_tool_error_that_is_the_admission_refusal_counts_as_a_refused_call() {
    let answer = |is_error: bool, text: &str| json!({"result": {"isError": is_error, "content": [{"type": "text", "text": text}], "structuredContent": {"exit_code": 7}}});
    let mut no_exit = answer(true, admission::NOT_ADMITTED);
    no_exit["result"]
        .as_object_mut()
        .expect("a result")
        .remove("structuredContent");
    let mut other_exit = answer(true, admission::NOT_ADMITTED);
    other_exit["result"]["structuredContent"]["exit_code"] = json!(1);
    let mut second_block = answer(true, admission::NOT_ADMITTED);
    second_block["result"]["content"]
        .as_array_mut()
        .expect("the content")
        .push(json!({"type": "text", "text": "and another"}));
    assert!(admission::mcp_not_admitted(&answer(
        true,
        admission::NOT_ADMITTED
    )));
    assert!(admission::mcp_not_admitted(&answer(
        true,
        admission::JOINED_NOT_ADMITTED
    )));
    for message in NOT_RESENT {
        assert!(
            !admission::mcp_not_admitted(&answer(true, message)),
            "{message}"
        );
    }
    for other in [
        answer(false, admission::NOT_ADMITTED),
        answer(false, admission::JOINED_NOT_ADMITTED),
        answer(true, "daemon is stopping"),
        answer(true, "Not executed: the store queue is full"),
        json!({"error": {"message": admission::NOT_ADMITTED}}),
        no_exit,
        other_exit,
        second_block,
    ] {
        assert!(!admission::mcp_not_admitted(&other), "{other}");
    }
}

/// A refused call as `orch mcp` writes it on stdout.
fn refused_call(message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "content": [{"type": "text", "text": message}],
            "structuredContent": {"exit_code": 7},
            "isError": true,
        },
    })
}

/// The queue refusal as `orch mcp` writes it, with `change` made to it.
fn altered(change: impl FnOnce(&mut Value)) -> Value {
    let mut reply = refused_call(admission::NOT_ADMITTED);
    change(&mut reply);
    reply
}

/// The names of the `replies` that a client would send again.
fn sent_again<'a>(replies: &[(&'a str, Value)]) -> Vec<&'a str> {
    replies
        .iter()
        .filter(|(_, reply)| admission::mcp_not_admitted(reply))
        .map(|(name, _)| *name)
        .collect()
}

#[test]
fn both_admission_refusals_as_orch_mcp_writes_them_count_as_refused_calls() {
    for message in [admission::NOT_ADMITTED, admission::JOINED_NOT_ADMITTED] {
        let older_peer = refused_call(message);
        let mut newer_peer = older_peer.clone();
        newer_peer["result"]["resultType"] = json!("complete");
        let replies = [("older peer", older_peer), ("newer peer", newer_peer)];
        assert_eq!(
            sent_again(&replies),
            ["older peer", "newer peer"],
            "{message}"
        );
    }
}

#[test]
fn a_reply_that_also_carries_an_error_is_not_a_refused_call() {
    let error = json!({"code": -32603, "message": "internal error"});
    let replies = [
        (
            "an error beside the result",
            altered(|reply| reply["error"] = error.clone()),
        ),
        (
            "a null error beside the result",
            altered(|reply| reply["error"] = Value::Null),
        ),
        (
            "an error inside the result",
            altered(|reply| reply["result"]["error"] = error.clone()),
        ),
        (
            "a null error inside the result",
            altered(|reply| reply["result"]["error"] = Value::Null),
        ),
    ];
    assert_eq!(sent_again(&replies), Vec::<&str>::new());
}

#[test]
fn a_refusal_that_is_not_one_plain_text_block_is_not_a_refused_call() {
    let block = json!({"type": "text", "text": admission::NOT_ADMITTED});
    let replies = [
        (
            "a block without a type",
            altered(|reply| {
                reply["result"]["content"][0] = json!({"text": admission::NOT_ADMITTED});
            }),
        ),
        (
            "an image block",
            altered(|reply| reply["result"]["content"][0]["type"] = json!("image")),
        ),
        (
            "a block whose type is null",
            altered(|reply| reply["result"]["content"][0]["type"] = Value::Null),
        ),
        (
            "a text that is not a string",
            altered(|reply| {
                reply["result"]["content"][0]["text"] = json!([admission::NOT_ADMITTED]);
            }),
        ),
        (
            "a block with another member",
            altered(|reply| reply["result"]["content"][0]["data"] = json!("more")),
        ),
        (
            "the same block twice",
            altered(|reply| reply["result"]["content"] = json!([block, block])),
        ),
        (
            "no block",
            altered(|reply| reply["result"]["content"] = json!([])),
        ),
        (
            "a block outside an array",
            altered(|reply| reply["result"]["content"] = block.clone()),
        ),
    ];
    assert_eq!(sent_again(&replies), Vec::<&str>::new());
}

#[test]
fn a_malformed_or_padded_reply_is_not_a_refused_call() {
    let replies = [
        (
            "an unknown member beside the result",
            altered(|reply| reply["method"] = json!("tools/call")),
        ),
        (
            "an unknown member inside the result",
            altered(|reply| reply["result"]["more"] = json!(true)),
        ),
        (
            "a result type that is not complete",
            altered(|reply| reply["result"]["resultType"] = json!("input_required")),
        ),
        (
            "a second member in the structured content",
            altered(|reply| reply["result"]["structuredContent"]["retry"] = json!(false)),
        ),
        (
            "an exit code that is a string",
            altered(|reply| reply["result"]["structuredContent"]["exit_code"] = json!("7")),
        ),
        (
            "an exit code that is not an integer",
            altered(|reply| reply["result"]["structuredContent"]["exit_code"] = json!(7.0)),
        ),
        (
            "an error flag that is a string",
            altered(|reply| reply["result"]["isError"] = json!("true")),
        ),
        (
            "a result that is an array",
            altered(|reply| reply["result"] = json!([reply["result"].clone()])),
        ),
        (
            "a reply that is an array",
            json!([refused_call(admission::NOT_ADMITTED)]),
        ),
        ("no reply", Value::Null),
    ];
    assert_eq!(sent_again(&replies), Vec::<&str>::new());
}

#[test]
fn a_message_that_only_contains_an_admission_refusal_is_not_a_refused_call() {
    let queue = admission::NOT_ADMITTED;
    let joined = admission::JOINED_NOT_ADMITTED;
    let replies = [
        ("a trailing newline", refused_call(&format!("{queue}\n"))),
        ("a leading space", refused_call(&format!(" {joined}"))),
        (
            "a hint",
            refused_call(&format!("{joined}\nHint: try again")),
        ),
        ("a prefix", refused_call(&format!("store: {queue}"))),
        ("both refusals", refused_call(&format!("{queue}\n{joined}"))),
        ("another case", refused_call(&queue.to_uppercase())),
        ("an empty text", refused_call("")),
    ];
    assert_eq!(sent_again(&replies), Vec::<&str>::new());
}

/// Refused twice, then admitted, against a resend deadline of `until`: the
/// last answer and the number of resends.
fn admitted_on_third_send(until: Instant) -> (u32, u64) {
    let resends = AtomicU64::new(0);
    let mut sends = 0;
    let answer = admission::until_admitted(
        until,
        &resends,
        &"call",
        |n: &u32| *n < 3,
        || {
            sends += 1;
            sends
        },
    );
    (answer, resends.load(Ordering::SeqCst))
}

#[test]
fn a_refused_call_is_sent_again_and_counted_until_it_is_admitted() {
    let until = Instant::now() + hang::HANG_LIMIT;
    assert_eq!(admitted_on_third_send(until), (3, 2));
}

#[test]
fn a_refusal_that_outlasts_the_resend_limit_is_returned() {
    assert_eq!(admitted_on_third_send(Instant::now()), (1, 0));
}

/// A real daemon holds its state permit in a `status` read of a FIFO
/// `config.yml`, so it refuses one CLI and one MCP write when their admission
/// wait ends. The stall is lifted after both refusals.
#[test]
fn a_write_the_busy_daemon_did_not_admit_is_sent_again_and_runs_once() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let _daemon = start_ready(&sandbox, &[], "owner");
    let mut holder = mcp_client(&sandbox);
    let mut writer = mcp_client(&sandbox);

    let config = sandbox.state_dir().join("config.yml");
    let real = sandbox.state_dir().join("config.yml.real");
    let body = fs::read(&config).unwrap();
    fs::rename(&config, &real).unwrap();
    let mut mkfifo = Command::new("mkfifo");
    mkfifo.arg(&config);
    assert!(output_with_deadline(mkfifo, CALL).status.success());

    let (cli_resends, mcp_resends) = (AtomicU64::new(0), AtomicU64::new(0));
    std::thread::scope(|scope| {
        scope.spawn(|| holder.call_tool("status", json!({})));
        // A write end opens only once the daemon is reading.
        let mut feeder = wait_for(hang::HANG_LIMIT, "the status read of config.yml", || {
            fs::OpenOptions::new()
                .write(true)
                .custom_flags(nix::libc::O_NONBLOCK)
                .open(&config)
                .ok()
        });
        let from_cli = scope.spawn(|| {
            cli(
                &sandbox,
                &cli_resends,
                &["task", "add", "from cli", "--quiet"],
            )
        });
        let from_mcp = scope.spawn(|| {
            let arguments = json!({"title": "from mcp"});
            mcp_call(&mut writer, &mcp_resends, "task_add", &arguments).1
        });
        wait_for(hang::HANG_LIMIT, "a refusal of each write", || {
            (cli_resends.load(Ordering::SeqCst) > 0 && mcp_resends.load(Ordering::SeqCst) > 0)
                .then_some(())
        });
        fs::rename(&real, &config).unwrap();
        feeder.write_all(&body).unwrap();
        drop(feeder);
        from_cli.join().unwrap().unwrap();
        mcp_ok(&from_mcp.join().unwrap()).unwrap();
    });

    let mut titles: Vec<_> = entities(&sandbox.state_dir().join("tasks"), ".yml")
        .values()
        .map(|task| task["title"].as_str().unwrap().to_owned())
        .collect();
    titles.sort();
    assert_eq!(titles, ["from cli", "from mcp"]);
    assert_eq!(holder.finish(), Some(0));
    assert_eq!(writer.finish(), Some(0));
}

// A subprocess gives the regression a watchdog: the old Drop hangs forever,
// and a panicking deadline helper would abort instead of preserving exit 101.
#[test]
fn stopped_private_tmux_is_cleaned_up_during_unwind_without_resuming_it() {
    const CHILD: &str = "ORCH_TEST_STOPPED_TMUX_CHILD";
    const NAME: &str = "stopped_private_tmux_is_cleaned_up_during_unwind_without_resuming_it";
    if let Some(record) = std::env::var_os(CHILD) {
        fail_with_private_tmux(&record, true);
    }
    assert_cleanup_child(NAME, CHILD, 101);
}

#[test]
fn missing_private_tmux_still_cleans_its_retained_pane_during_unwind() {
    const CHILD: &str = "ORCH_TEST_MISSING_TMUX_CHILD";
    const NAME: &str = "missing_private_tmux_still_cleans_its_retained_pane_during_unwind";
    if let Some(record) = std::env::var_os(CHILD) {
        fail_with_private_tmux(&record, false);
    }
    assert_cleanup_child(NAME, CHILD, 101);
}

/// Shells may exec the wrapper (macOS) or keep a shell between the private
/// server and the pane (Linux). Command text alone never establishes ownership.
fn descends_from(table: &[Proc], mut pid: u32, ancestor: u32) -> bool {
    let mut seen = BTreeSet::new();
    while seen.insert(pid) {
        let Some(process) = table.iter().find(|p| p.pid == pid) else {
            return false;
        };
        if process.ppid == ancestor {
            return true;
        }
        pid = process.ppid;
    }
    false
}

#[test]
fn private_pane_readiness_accepts_descendants_at_any_depth_only_of_its_server() {
    let process = |pid, ppid| Proc {
        pid,
        ppid,
        pgid: pid,
    };
    // Two servers (10, 20), shells below the first (12, 13) and a cycle
    // (30, 31). The sleeping panes are picked by number.
    let table = vec![
        process(10, 1),
        process(11, 10),
        process(12, 10),
        process(13, 12),
        process(14, 13),
        process(20, 1),
        process(21, 20),
        process(30, 31),
        process(31, 30),
    ];
    let sleepers = [11, 14, 21, 30];
    let owned: Vec<_> = table
        .iter()
        .filter(|p| sleepers.contains(&p.pid) && descends_from(&table, p.pid, 10))
        .map(|p| p.pid)
        .collect();
    assert_eq!(owned, vec![11, 14]);
}

fn fail_with_private_tmux(record: &std::ffi::OsStr, stop: bool) -> ! {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let _daemon = start_ready(&sandbox, &[], "cleanup-owner");
    let _mcp = mcp_client(&sandbox);
    let pane = Arc::new(TuiPane::launch_at(
        &sandbox.root(),
        &sandbox.socket(),
        sandbox.short_dir(),
        if stop {
            "tui"
        } else {
            "--help; trap '' HUP; exec sleep 600"
        },
        &[],
    ));
    if stop {
        pane.wait_screen("the dashboard", |s| {
            s.contains("ORCH") && !s.contains("No orch daemon")
        });
    } else {
        // A stubborn pane stand-in survives server hangup. Otherwise the OS
        // may clean it up itself, proving nothing about retained ownership.
        let server = pane.server_pid().expect("the private tmux server");
        let sleep = canonical(Path::new("/bin/sleep"));
        wait_for(READY, "the HUP-ignoring pane", || {
            let table = process_table();
            table
                .iter()
                .any(|p| runs(p.pid, &sleep) && descends_from(&table, p.pid, server))
                .then_some(())
        });
    }
    let _guard = RunGuard {
        shared: stress_shared(),
        pane: Some(pane.clone()),
    };
    let server = pane.server_pid().expect("the private tmux server");
    assert!(pane.holds(server), "pid {server} is not the private server");
    let table = process_table();
    let private = [sandbox.root(), canonical(sandbox.short_dir())];
    let mut owned = vec![server];
    owned.extend(
        table
            .iter()
            .filter(|p| p.ppid == std::process::id() || works_in(p.pid, &private))
            .map(|p| p.pid),
    );
    let mut i = 0;
    while i < owned.len() {
        let parent = owned[i];
        let children: Vec<_> = table
            .iter()
            .filter(|p| p.ppid == parent && !owned.contains(&p.pid))
            .map(|p| p.pid)
            .collect();
        owned.extend(children);
        i += 1;
    }
    fs::write(record, serde_json::to_vec(&owned).unwrap()).unwrap();
    if stop {
        signal(server, nix::sys::signal::Signal::SIGSTOP);
    } else {
        force_kill(server);
        wait_dead(server, "private tmux server");
    }
    panic!("intentional failure with an unresponsive private tmux server");
}

fn assert_cleanup_child(name: &str, child_env: &str, expected_code: i32) {
    let dir = tempfile::tempdir().unwrap();
    let record = dir.path().join("owned.json");
    let log = dir.path().join("child.log");
    let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
    cmd.args([name, "--exact", "--nocapture"])
        .env(child_env, &record)
        .env_remove("ORCH_AGENT_ID")
        .env_remove("ORCH_AGENT_NAME")
        .env_remove("ORCH_TASK_ID")
        .stdout(fs::File::create(&log).unwrap())
        .stderr(std::process::Stdio::from(
            fs::File::create(dir.path().join("child.err")).unwrap(),
        ));
    let mut child = cmd.spawn().unwrap();
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if start.elapsed() > Duration::from_secs(15) {
            break None;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let owned: Vec<u32> = fs::read(&record)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default();
    let deadline = Instant::now() + Duration::from_secs(3);
    let left = loop {
        let left: Vec<_> = owned.iter().copied().filter(|p| is_alive(*p)).collect();
        if left.is_empty() || Instant::now() >= deadline {
            break left;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    // Watchdog cleanup also makes the RED run hermetic; never SIGCONT.
    for pid in &left {
        force_kill(*pid);
    }
    if status.is_none() {
        let _ = child.kill();
        let _ = child.wait();
    }
    eprintln!(
        "cleanup regression {name}: elapsed={:?} status={status:?} owned={owned:?} survivors={left:?}",
        start.elapsed()
    );
    assert!(
        status.is_some_and(|s| s.code() == Some(expected_code))
            && !owned.is_empty()
            && left.is_empty(),
        "{name} must exit {expected_code} within 15s and leave no owned processes; elapsed={:?}, status={status:?}, owned={owned:?}, survivors={left:?}; stdout={} stderr={}",
        start.elapsed(),
        fs::read_to_string(log).unwrap_or_default(),
        fs::read_to_string(dir.path().join("child.err")).unwrap_or_default()
    );
}

#[test]
fn cleanup_output_does_not_wait_for_eof_held_by_a_descendant() {
    use std::os::unix::process::CommandExt;
    const CHILD: &str = "ORCH_TEST_CLEANUP_EOF_CHILD";
    const NAME: &str = "cleanup_output_does_not_wait_for_eof_held_by_a_descendant";
    if let Some(record) = std::env::var_os(CHILD) {
        let mut cmd = std::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("sleep 600 & printf '[%s]' $! > \"$1\"; printf done")
            .arg("cleanup-holder")
            .arg(&record)
            .process_group(0);
        let start = Instant::now();
        let result = cleanup_output(cmd);
        let pids: Vec<u32> = serde_json::from_slice(&fs::read(&record).unwrap()).unwrap();
        for pid in pids {
            force_kill(pid);
        }
        let out = result.unwrap();
        assert!(
            out.status.success()
                && out.stdout == b"done"
                && start.elapsed() < Duration::from_secs(1),
            "finished child output was delayed by its descendant: {out:?}"
        );
        return;
    }
    assert_cleanup_child(NAME, CHILD, 0);
}

#[test]
fn cleanup_output_times_out_and_reaps_an_unresponsive_command() {
    use std::os::unix::process::CommandExt;
    const CHILD: &str = "ORCH_TEST_CLEANUP_TIMEOUT_CHILD";
    const NAME: &str = "cleanup_output_times_out_and_reaps_an_unresponsive_command";
    if let Some(record) = std::env::var_os(CHILD) {
        let mut cmd = std::process::Command::new("/bin/sh");
        cmd.arg("-c")
            .arg("printf '[%s]' $$ > \"$1\"; exec sleep 600")
            .arg("cleanup-timeout")
            .arg(&record)
            .process_group(0);
        let start = Instant::now();
        let result = cleanup_output(cmd);
        let pids: Vec<u32> = serde_json::from_slice(&fs::read(&record).unwrap()).unwrap();
        let pid = pids[0];
        let alive = is_alive(pid);
        if alive {
            force_kill(pid);
        }
        assert!(
            result.is_err_and(|err| err.kind() == std::io::ErrorKind::TimedOut)
                && !alive
                && start.elapsed() < Duration::from_secs(2),
            "timed-out cleanup command must be killed and reaped within 2s (alive={alive})"
        );
        return;
    }
    assert_cleanup_child(NAME, CHILD, 0);
}

// Regression: F-S1 / review F1 — guard the command used by run/keys and teardown.
// std at 58cf8f9c, library/std/src/sys/process/unix/unix.rs:467-474, falls back
// to fork when env_saw_path() && !program_is_path(). Require an absolute program
// on the actual pane route: Command::get_envs cannot reveal env_clear by itself.
#[test]
fn private_tui_pane_command_avoids_the_f_s1_fork_handshake_precondition() {
    let sandbox = Sandbox::new();
    let pane = TuiPane::launch_at(
        &sandbox.root(),
        &sandbox.socket(),
        sandbox.short_dir(),
        "--help",
        &[],
    );
    let cmd = pane.cmd();
    assert!(
        Path::new(cmd.get_program()).is_absolute(),
        "F-S1: TuiPane::cmd must use an absolute program; PATH search with a changed \
         or cleared child PATH selects std's fork fallback, whose exec-handshake read \
         can wait on a writer inherited by a concurrent MCP child before CALL starts: \
         program={:?}, PATH edit={:?}, current_dir={:?}",
        cmd.get_program(),
        cmd.get_envs().find(|(key, _)| *key == "PATH"),
        cmd.get_current_dir(),
    );
}

// Regression: F-S1 — the first send blocked inside Command::spawn, before CALL.
// A resolved executable remains launchable with no tmux on the child's PATH.
#[test]
fn private_tmux_commands_launch_without_searching_the_childs_path() {
    let home = tempfile::tempdir().unwrap();
    let mut cmd = tmux_command().expect("tmux is required for this regression");
    cmd.arg("-V")
        .env("PATH", home.path())
        .env("HOME", home.path());
    let output = output_with_deadline(cmd, Duration::from_secs(2));
    assert!(
        output.status.success() && text(&output.stdout).starts_with("tmux "),
        "resolved tmux must launch with an empty child search path: {output:?}"
    );
}

#[test]
fn tui_driver_reports_a_startup_error_with_its_stage_before_startup_can_pass() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let pane = Arc::new(TuiPane::launch_at(
        &sandbox.root(),
        &sandbox.socket(),
        sandbox.short_dir(),
        "--help",
        &[],
    ));
    pane.terminate();
    let shared = stress_shared();
    spawn_tui_driver(pane, shared.clone()).join().unwrap();
    let failures = shared.failures.lock().unwrap();
    assert!(
        failures.len() == 1
            && failures[0].contains("tui driver died at `waiting for the dashboard`"),
        "a failed startup must fail the run with its exact stage: {failures:?}"
    );
}

#[test]
fn tui_driver_restarts_only_the_exact_queue_refusal() {
    let screen = format!("\n  {TUI_ADMISSION_REFUSAL}\n");
    assert!(tui_admission_refused(7, &screen));
    assert!(!tui_admission_refused(1, &screen));
    assert!(!tui_admission_refused(7, "  ✕ No orch daemon is running"));
    assert!(!tui_admission_refused(
        7,
        &format!("earlier: {TUI_ADMISSION_REFUSAL}")
    ));
}
