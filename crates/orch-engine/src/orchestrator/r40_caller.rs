//! R40 caller proof, in the crate, on both stores.
//!
//! The spec names one retry test for the whole queue: no row is ever evicted,
//! so the 101st distinct failure keeps all 101 rows, and the first deadline's
//! row is the one an ordinary automatic start consumes. The earlier 101-row
//! evidence wrote its rows straight into a store (`put_retry`); this module
//! produces every row the way the product does. An ordinary local child fails,
//! its original owner reaps it, and the finish commit both settles the run and
//! writes the retry row in one unit of work. A separate three-attempt case
//! proves the second failure schedules a fresh deadline that survives reopening
//! the store and admits exactly one final attempt.
//!
//! Both arms drive one lifecycle assembly: the compiled SQLite owner
//! (`build_with_seam`) and the reference file owner (`build_file_native`). The
//! automatic caller is the native dispatch with `explicit: false`, which is
//! all that exists below the daemon tick today. A clock the test owns fixes
//! every deadline, so each expected row is computed here from the clock and the
//! configured backoff, never read back from the row under test. Every child is
//! a synthetic shell command in a private 0700 root; nothing touches a real
//! agent CLI, network, daemon or the developer's home.
//!
//! What this does not cover: no daemon tick selects the task here (the live
//! daemon still runs the capped legacy queue), so the caller names the task;
//! and the file reference has no commit-fault control, so a claim whose commit
//! is rolled back after the retry row's deletion is driven on SQLite only. The
//! file arm proves the writer's refusal of an early tick instead.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Principal, ReadSnapshot, Record,
    Storage, StorageExt, StoreError, retries::Retry,
};
use orch_core::test_support::FixedClock;
use orch_domain::{AgentStatus, RunStatus, TaskStatus, WorkspaceMode};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::Instant;

use crate::container::{
    EngineSeams,
    assembly::{
        CommitControl, CommitFault, ElapsedSeam, FileInactive, Inactive, TestSeam,
        build_file_native, build_with_seam,
    },
    held_launch::{HoldAck, HoldGate},
};
use crate::orchestrator::lifecycle_v2::assembly::{
    Lifecycle, Request,
    typed::{Core, Failure, Finish, Settled, Start, Store},
};

/// The queue the old daemon capped, and the one more failure that exposed it.
const CAP: usize = 100;
const FAILURES: usize = CAP + 1;
/// The configured backoff: base and cap are equal, so every first retry waits
/// exactly this long and the deadline needs no knowledge of the formula.
const DELAY_MS: i64 = 60_000;
/// Each failure finishes this much later than the one before, so deadlines
/// are distinct and the first failure holds the earliest one.
const STEP_MS: i64 = 1_000;
const WAIT: Duration = Duration::from_secs(60);
// Leave the fixture's 60 s wait budget intact. Each SQLite request already
// has a 200 ms admission bound. This deadline also covers the retry pauses.
const SNAPSHOT_BUDGET: Duration = Duration::from_secs(1);
const SNAPSHOT_PAUSE: Duration = Duration::from_millis(20);

async fn open_snapshot<T, F: Future<Output = Result<T, StoreError>>>(
    deadline: Instant,
    mut read: impl FnMut() -> F,
) -> Result<T, String> {
    let mut attempts = 0;
    while Instant::now() < deadline {
        attempts += 1;
        let opened = tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline) => break,
            result = read() => result,
        };
        if Instant::now() >= deadline {
            break;
        }
        match opened {
            Ok(view) => {
                if attempts > 1 {
                    eprintln!("R40 snapshot opened after {attempts} attempts");
                }
                return Ok(view);
            }
            // The SQLite port maps both a full and a disconnected queue to
            // this exact error. A persistently disconnected reader expires.
            Err(StoreError::Backend(orch_core::Error::Domain(
                orch_domain::DomainError::Other(reason),
            ))) if reason == "overloaded" => {
                tokio::time::sleep_until((Instant::now() + SNAPSHOT_PAUSE).min(deadline)).await;
            }
            Err(error) => {
                return Err(format!(
                    "R40 snapshot open failed after {attempts} attempt(s): {error:?}"
                ));
            }
        }
    }
    Err(format!(
        "R40 snapshot open deadline expired after {attempts} attempt(s)"
    ))
}

const AGENT: &str = "r40-agent";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Backend {
    Sqlite,
    File,
}

fn caller() -> Caller {
    Caller {
        project: "synthetic-r40".into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic".into(),
    }
}

/// The task a failure `index` belongs to.
fn task_id(index: usize) -> String {
    format!("tsk_r40_{index:03}")
}

/// The exit code the child of task `index` reports. Distinct per task and
/// clear of the shell's own reserved codes, so every failure is its own.
fn code(index: usize) -> usize {
    3 + index
}

/// The instant failure `index` finishes.
fn finished_at(index: usize) -> i64 {
    orch_core::test_support::FIXED_NOW_MS + i64::try_from(index).unwrap() * STEP_MS
}

/// What the finish of failure `index` must leave in the queue, derived from the
/// clock script, the configured delay and the child's exit code alone.
fn expected(index: usize) -> Retry {
    Retry {
        task: task_id(index),
        attempt: 2,
        due_at: finished_at(index) + DELAY_MS,
        error: format!("Shell command exited with code {}", code(index)),
    }
}

/// A private 0700 directory, created exclusively under the process's own
/// temporary directory and owned by the caller.
fn fixture_root() -> tempfile::TempDir {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    let parent = std::env::temp_dir();
    assert!(parent.is_absolute(), "fixture TMPDIR must be absolute");
    let root = tempfile::Builder::new()
        .permissions(std::fs::Permissions::from_mode(0o700))
        .tempdir_in(parent)
        .unwrap();
    let meta = std::fs::symlink_metadata(root.path()).unwrap();
    assert!(meta.is_dir());
    assert_eq!(meta.mode() & 0o7777, 0o700);
    root
}

/// The held-launch helper image: the `orch` binary this test run was built with.
fn install_image(root: &Path) -> PathBuf {
    let image = root.join("held-image");
    crate::container::held_image::place(&image);
    image
}

/// A PATH of the fixture root alone, with the one `bash` the shell adapter asks
/// for answered by `/bin/sh`.
fn environment(root: &Path) -> orch_infra::process::EnvSnapshot {
    use std::os::unix::fs::PermissionsExt;
    assert!(root.is_absolute(), "fixture PATH requires an absolute root");
    let path = std::env::join_paths([root]).expect("fixture root must be one PATH entry");
    let alias = root.join("bash");
    std::fs::write(&alias, b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").unwrap();
    std::fs::set_permissions(alias, std::fs::Permissions::from_mode(0o700)).unwrap();
    orch_infra::process::EnvSnapshot {
        base: vec![
            ("PATH".into(), path),
            ("HOME".into(), root.as_os_str().into()),
        ],
        forced: vec![],
    }
}

/// The project configuration: a backoff with the supplied base and cap, and a
/// prompt that supplies the synthetic agent's exit code.
fn config(base_delay_ms: i64, max_delay_ms: i64, prompt: &str) -> String {
    format!(
        "scheduling:
  poll_interval_ms: 1000
  max_concurrent_agents: 2
  retry_base_delay_ms: {base_delay_ms}
  retry_max_delay_ms: {max_delay_ms}
prompt:
  template: '{prompt}'
"
    )
}

/// A private project root and the controlled clock both owners share.
struct Site {
    root: tempfile::TempDir,
    clock: Arc<FixedClock>,
}

impl Site {
    fn new(base_delay_ms: i64, max_delay_ms: i64, prompt: &str) -> Self {
        let root = fixture_root();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        std::fs::write(
            root.path().join(".orchestry/config.yml"),
            config(base_delay_ms, max_delay_ms, prompt),
        )
        .unwrap();
        Self {
            root,
            clock: Arc::new(FixedClock::new()),
        }
    }

    fn path(&self) -> &Path {
        self.root.path()
    }

    /// Acquire the data directory, waiting out an earlier owner's workers, and
    /// build one owner over it.
    async fn open(&self, backend: Backend) -> Owner {
        let last = std::sync::Mutex::new(String::new());
        let data = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match DataDir::acquire(&self.path().join("data"), &holder()) {
                    Ok(data) => break Arc::new(data),
                    Err(error) => *last.lock().unwrap() = format!("{error:?}"),
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the previous owner must release its data lock: {}",
                last.lock().unwrap()
            )
        });
        let seams = EngineSeams {
            clock: self.clock.clone(),
            global_config_path: Some(self.path().join("global.yml")),
            claude_prompt_directory: Some(self.path().join("claude-prompts")),
            ..Default::default()
        };
        let (gate, holds) = HoldGate::new();
        let root = self.path().to_path_buf();
        let image = install_image(&root);
        let environment = environment(&root);
        match backend {
            Backend::Sqlite => {
                let (sink, control) = std::sync::mpsc::channel();
                let plan = Arc::new(std::sync::Mutex::new(None));
                let slot: Arc<std::sync::Mutex<Option<CommitControl>>> = Default::default();
                let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
                // The elapsed read is part of every owned write and runs on the
                // storage's writer before that write commits, so a fault armed
                // there lands on that write's own COMMIT.
                let elapsed = ElapsedSeam::scripted({
                    let (plan, slot, reads) = (plan.clone(), slot.clone(), reads);
                    move |session| {
                        let index = reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        // Only the writer's own read may take the plan.
                        if std::thread::current().name() == Some("sqlite-writer")
                            && let Some(fault) = plan.lock().unwrap().take()
                        {
                            slot.lock()
                                .unwrap()
                                .as_ref()
                                .expect("the fault control exists once the store is open")
                                .arm(fault)
                                .unwrap();
                        }
                        Ok(orch_core::clock::ElapsedSample {
                            origin: orch_core::clock::ElapsedOrigin {
                                boot_id: "00000000-0000-4000-8000-000000000001".into(),
                                session: session.into(),
                            },
                            millis: 1_000 + index,
                        })
                    }
                });
                let inactive = build_with_seam(
                    root,
                    data,
                    caller(),
                    image,
                    environment,
                    seams,
                    elapsed,
                    TestSeam {
                        gate: Some(gate),
                        faults: Some(sink),
                    },
                )
                .await
                .unwrap();
                *slot.lock().unwrap() = Some(control.recv().expect("the storage's fault control"));
                Owner {
                    lifecycle: inactive.lifecycle.clone(),
                    storage: inactive.storage.clone(),
                    holds,
                    faults: Some(Faults { plan }),
                    close: Close::Sqlite(Box::new(inactive)),
                }
            }
            Backend::File => {
                let inactive = build_file_native(
                    root,
                    data,
                    caller(),
                    image,
                    environment,
                    seams,
                    ElapsedSeam::default(),
                    Some(gate),
                )
                .await
                .unwrap();
                Owner {
                    lifecycle: inactive.lifecycle.clone(),
                    storage: inactive.storage.clone(),
                    holds,
                    faults: None,
                    close: Close::File(inactive),
                }
            }
        }
    }
}

enum Close {
    Sqlite(Box<Inactive>),
    File(FileInactive),
}

/// One owner of the project: its lifecycle, the store it was built over, the
/// held-launch gate and, for SQLite, the storage's commit-fault control.
struct Owner {
    lifecycle: Arc<Lifecycle>,
    storage: Arc<dyn Storage>,
    holds: UnboundedReceiver<HoldAck>,
    faults: Option<Faults>,
    close: Close,
}

/// The storage's commit-fault control, armed by the writer itself: the next
/// owned write, which is a start's claim, arms the planned fault from its own
/// elapsed read, before that write commits.
#[derive(Clone)]
struct Faults {
    plan: Arc<std::sync::Mutex<Option<CommitFault>>>,
}

impl Faults {
    /// The next claim commit fails with `fault`.
    fn at_next_claim(&self, fault: CommitFault) {
        let mut plan = self.plan.lock().unwrap();
        assert!(plan.replace(fault).is_none(), "a fault is already planned");
    }

    fn planned(&self) -> bool {
        self.plan.lock().unwrap().is_some()
    }
}

/// Everything the proof reads about the store, in one comparable value.
#[derive(Debug, Clone, PartialEq)]
struct World {
    tasks: Vec<Record>,
    runs: Vec<Record>,
    retries: Vec<Retry>,
    leases: usize,
    agent: Record,
}

impl Owner {
    /// Stop the lifecycle, settle every duty and release the data directory.
    async fn close(self) {
        let Self {
            lifecycle,
            storage,
            close,
            ..
        } = self;
        match close {
            Close::Sqlite(inactive) => {
                lifecycle.shutdown().await;
                drop((lifecycle, storage, inactive));
            }
            Close::File(inactive) => {
                drop((lifecycle, storage));
                inactive.shutdown().await.unwrap();
            }
        }
    }

    async fn seed(&self, task_count: usize, max_attempts: u32) {
        self.storage
            .transaction(caller(), Lane::Entities, move |u| {
                for index in 0..task_count {
                    let mut task = orch_core::test_support::make_task();
                    task.id = task_id(index);
                    task.description = code(index).to_string();
                    task.status = TaskStatus::Todo;
                    task.attempts = 0;
                    task.max_attempts = max_attempts;
                    task.assignee = None;
                    task.workspace_mode = Some(WorkspaceMode::Shared);
                    u.create(Entity::Task(Box::new(task)))?;
                }
                let mut agent = orch_core::test_support::make_agent();
                agent.id = AGENT.into();
                agent.adapter = "shell".into();
                agent.status = AgentStatus::Idle;
                agent.current_task = None;
                // Every child takes its exit code from the prompt using only
                // the shell's own builtins.
                agent.config.command =
                    Some("p=$ORCHESTRY_TASK_PROMPT; exit \"${p%%[!0-9]*}\"".into());
                u.create(Entity::Agent(Box::new(agent)))?;
                Ok(())
            })
            .await
            .unwrap();
    }

    async fn snapshot(&self) -> Box<dyn ReadSnapshot> {
        open_snapshot(Instant::now() + SNAPSHOT_BUDGET, || {
            self.storage.read(caller())
        })
        .await
        .unwrap_or_else(|error| panic!("{error}"))
    }

    async fn retries(&self) -> Vec<Retry> {
        let view = self.snapshot().await;
        let mut rows = Vec::new();
        let mut after = None;
        loop {
            let page = view.read_retries(after.as_ref(), 25).await.unwrap();
            rows.extend(page.rows);
            match page.next {
                Some(next) => after = Some(next),
                None => return rows,
            }
        }
    }

    async fn world(&self) -> World {
        let view = self.snapshot().await;
        let all = PageRequest {
            limit: 1000,
            ..Default::default()
        };
        let tasks = view
            .list(
                &Filter::Tasks {
                    status: None,
                    goal: None,
                },
                &all,
            )
            .await
            .unwrap();
        let runs = view
            .list(
                &Filter::Runs {
                    task: None,
                    agent: None,
                    finished_since: None,
                },
                &all,
            )
            .await
            .unwrap();
        assert!(tasks.next_cursor.is_none() && runs.next_cursor.is_none());
        // The store's default order moves a task as it changes; identity does not.
        let (mut tasks, mut runs) = (tasks.items, runs.items);
        tasks.sort_by_key(|r| r.entity.id().to_owned());
        runs.sort_by_key(|r| r.entity.id().to_owned());
        World {
            tasks,
            runs,
            retries: self.retries().await,
            leases: view.read_leases().await.unwrap().len(),
            agent: view.get(EntityKind::Agent, AGENT).await.unwrap().unwrap(),
        }
    }

    async fn task(&self, id: &str) -> orch_domain::Task {
        let view = self.snapshot().await;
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

    async fn runs_of(&self, id: &str) -> Vec<orch_domain::Run> {
        let view = self.snapshot().await;
        let page = view
            .list(
                &Filter::Runs {
                    task: Some(id.into()),
                    agent: None,
                    finished_since: None,
                },
                &PageRequest::default(),
            )
            .await
            .unwrap();
        page.items
            .into_iter()
            .map(|record| match record.entity {
                Entity::Run(run) => *run,
                other => panic!("{other:?}"),
            })
            .collect()
    }

    fn request(task: &str, key: &str) -> Request {
        Request {
            task: task.into(),
            agent: AGENT.into(),
            key: format!("synthetic-r40-{key}"),
            explicit: false,
        }
    }

    /// No helper was launched since the last one was taken.
    fn no_helper(&mut self) {
        assert!(
            matches!(
                self.holds.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "a child was launched"
        );
    }

    /// One automatic call. It either launches a child, which stays held after
    /// its claim committed, or settles without one, or is refused at admission.
    async fn tick(&mut self, task: &str, key: &str) -> Tick {
        let job = match self.lifecycle.dispatch(Self::request(task, key)).await {
            Ok(job) => job,
            Err(error) => return Tick::Refused(error.typed()),
        };
        let mut wait: Wait = Box::pin(job.wait());
        let raced = tokio::time::timeout(WAIT, async {
            tokio::select! {
                ack = self.holds.recv() => Ok(ack.expect("the owner outlives its helper")),
                done = &mut wait => Err(done),
            }
        })
        .await
        .expect("the call must launch a child or settle");
        match raced {
            Ok(ack) => Tick::Started(wait, ack),
            Err(Ok(done)) => Tick::Settled(done.typed()),
            Err(Err(error)) => Tick::Settled(Settled::Failed(error.typed())),
        }
    }

    /// One ordinary first failure of task `index`: the child is released from
    /// its hold, exits with its own code, is reaped by its original owner and
    /// the finish commits.
    async fn fail(&mut self, index: usize) {
        let (wait, held) = self
            .tick(&task_id(index), &format!("first-{index}"))
            .await
            .started();
        held.proceed();
        assert_eq!(
            settle(wait).await,
            Settled::Finished(Finish::Committed),
            "{index}"
        );
    }
}

type Wait = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<
                    crate::orchestrator::lifecycle_v2::assembly::Completion,
                    crate::orchestrator::lifecycle_v2::assembly::Error,
                >,
            > + Send,
    >,
>;

/// How one automatic call ended its admission.
enum Tick {
    /// A child was launched; it is held, its claim committed.
    Started(Wait, HoldAck),
    /// The call settled and launched no child.
    Settled(Settled),
    /// The call was refused before any job existed.
    Refused(Failure),
}

impl Tick {
    fn started(self) -> (Wait, HoldAck) {
        match self {
            Self::Started(wait, held) => (wait, held),
            Self::Settled(settled) => panic!("no child was launched: {settled:?}"),
            Self::Refused(failure) => panic!("the call was refused: {failure:?}"),
        }
    }

    fn settled(self) -> Settled {
        match self {
            Self::Settled(settled) => settled,
            Self::Started(..) => panic!("a child was launched"),
            Self::Refused(failure) => panic!("the call was refused: {failure:?}"),
        }
    }

    fn refused(self) -> Failure {
        match self {
            Self::Refused(failure) => failure,
            Self::Started(..) => panic!("a child was launched"),
            Self::Settled(settled) => panic!("the call settled: {settled:?}"),
        }
    }
}

/// The typed end of a job a test released itself.
async fn settle(wait: Wait) -> Settled {
    match tokio::time::timeout(WAIT, wait)
        .await
        .expect("the job must settle")
    {
        Ok(done) => done.typed(),
        Err(error) => Settled::Failed(error.typed()),
    }
}

/// Failure `index` through the lifecycle, then the queue it must leave behind.
async fn fail_and_check(owner: &mut Owner, site: &Site, index: usize) {
    site.clock.set_ms(finished_at(index));
    owner.fail(index).await;
    let rows = owner.retries().await;
    // The queue is exactly the failures so far, each as the clock script and
    // the exit codes dictate: nothing evicted, nothing reordered.
    let want = (0..=index).map(expected).collect::<Vec<_>>();
    assert_eq!(rows, want, "the queue after failure {index}");
}

/// Every task is one failed first attempt waiting on its own row, with its
/// child launched and reaped and no lease left behind.
async fn assert_every_failure_is_whole(owner: &Owner, count: usize) {
    for index in 0..count {
        let id = task_id(index);
        let task = owner.task(&id).await;
        assert_eq!(
            (task.status, task.attempts, task.max_attempts),
            (TaskStatus::Retrying, 1, 2),
            "{id}"
        );
        assert_eq!(task.assignee.as_deref(), Some(AGENT), "{id}");
        let runs = owner.runs_of(&id).await;
        assert_eq!(runs.len(), 1, "{id}");
        let run = &runs[0];
        assert_eq!(
            (run.status, run.attempt, run.agent_id.as_str()),
            (RunStatus::Failed, 1, AGENT),
            "{id}"
        );
        assert_eq!(run.error, Some(expected(index).error), "{id}");
        assert_eq!(
            run.finished_at.as_deref(),
            Some(orch_core::clock::iso_from_epoch_ms(finished_at(index)).as_str()),
            "{id}"
        );
        assert!(run.pid.is_some() && run.process_start.is_some(), "{id}");
    }
    assert_eq!(owner.world().await.leases, 0);
}

/// The 101st distinct failure keeps every retry, across a drain and a reopen,
/// and the first deadline's row is then consumed by exactly one automatic
/// start at its exact due instant, and by nothing earlier or again.
async fn prove(backend: Backend) {
    let site = Site::new(DELAY_MS, DELAY_MS, "{{ task.description }}");
    let mut owner = site.open(backend).await;
    owner.seed(FAILURES, 2).await;

    // 100 failures fill the queue the old daemon capped; the 101st must not
    // push the oldest out.
    for index in 0..CAP {
        fail_and_check(&mut owner, &site, index).await;
    }
    assert_eq!(owner.retries().await.len(), CAP);
    fail_and_check(&mut owner, &site, CAP).await;
    let rows = owner.retries().await;
    assert_eq!(rows.len(), FAILURES);
    assert_eq!(rows.first(), Some(&expected(0)), "the first deadline's row");
    assert_eq!(rows.last(), Some(&expected(CAP)), "the 101st failure's row");
    assert_every_failure_is_whole(&owner, FAILURES).await;
    let written = owner.world().await;

    // Drain the owner, release the store and reopen the same data directory:
    // not one row, task or run moved.
    owner.close().await;
    let mut owner = site.open(backend).await;
    assert_eq!(owner.lifecycle.drain().await.restart_remaining(), 0);
    let reopened = owner.world().await;
    assert_eq!(reopened.retries, rows, "the queue after the reopen");
    assert_eq!(reopened, written, "the store after the reopen");

    let first = expected(0).due_at;
    let key = "tick";

    // One millisecond before the first deadline the writer refuses the
    // selected task: no run, lease, attempt, child or row changes.
    site.clock.set_ms(first - 1);
    let early = owner.tick(&task_id(0), key).await.settled();
    assert_eq!(early, Settled::Blocked("unavailable"));
    owner.no_helper();
    assert_eq!(owner.world().await, reopened, "the refused early tick");

    // A claim whose commit fails after the retry row's deletion and the new
    // run, and is rolled back, leaves the store exactly as it was and starts no
    // child. The owner stops admitting after that failure; its recovery is a
    // restart, which finds nothing to settle. The file reference has no
    // commit-fault control to arm.
    site.clock.set_ms(first);
    if let Some(faults) = owner.faults.clone() {
        faults.at_next_claim(CommitFault::RolledBackUnknown);
        let refused = owner.tick(&task_id(0), key).await.settled();
        assert_eq!(
            refused,
            Settled::Failed(Failure::Start(Start::PrepareUnknown {
                primary: Store::Backend(Core::DomainOther(
                    "SQLite storage operation failed".into()
                )),
                settlement: None,
            })),
        );
        assert!(!faults.planned(), "the claim's own write took the fault");
        owner.no_helper();
        assert_eq!(owner.world().await, reopened, "the rolled-back claim");
        let stopped = owner.tick(&task_id(0), key).await.refused();
        assert_eq!(stopped, Failure::Stopped, "admission after the failure");
        owner.close().await;
        owner = site.open(backend).await;
        assert_eq!(owner.lifecycle.drain().await.restart_remaining(), 0);
        assert_eq!(owner.world().await, reopened, "the store after recovery");
    }

    // At the exact deadline the same call reserves the task once. The claim is
    // committed while its child is still held: one new run and lease, the
    // second attempt, and only the selected row gone.
    let (wait, held) = owner.tick(&task_id(0), key).await.started();
    let reserved = owner.world().await;
    assert_eq!(reserved.leases, 1);
    assert_eq!(reserved.runs.len(), FAILURES + 1);
    assert_eq!(reserved.retries, rows[1..], "the 100 neighbours' rows");
    let neighbours = |tasks: &[Record]| {
        tasks
            .iter()
            .filter(|r| r.entity.id() != task_id(0))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(neighbours(&reserved.tasks), neighbours(&reopened.tasks));
    let task = owner.task(&task_id(0)).await;
    assert_eq!(
        (task.status, task.attempts),
        (TaskStatus::InProgress, 2),
        "the selected task"
    );
    let second = owner.runs_of(&task_id(0)).await;
    assert_eq!(second.len(), 2);
    assert_eq!(
        (
            second[0].attempt,
            second[0].status,
            second[0].agent_id.as_str()
        ),
        (2, RunStatus::Preparing, AGENT),
        "the new run, newest first"
    );
    // Every earlier run is byte for byte as it was.
    let earlier = reserved
        .runs
        .iter()
        .filter(|r| r.entity.id() != second[0].id)
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(earlier, reopened.runs, "the 101 first-attempt runs");

    // The same tick again starts nothing: another key finds the task's job
    // still in flight, and the same key replays the committed start.
    let again = owner.tick(&task_id(0), "tick-again").await.refused();
    assert_eq!(again, Failure::Stopped);
    let replay = owner.tick(&task_id(0), key).await.settled();
    assert_eq!(replay, Settled::Replay);
    owner.no_helper();
    assert_eq!(owner.world().await, reserved, "the repeated tick");

    // The held child is released, fails once more and is reaped; with its
    // attempts spent no further row is written.
    held.proceed();
    assert_eq!(settle(wait).await, Settled::Finished(Finish::Committed));
    let settled = owner.world().await;
    assert_eq!(settled.leases, 0);
    assert_eq!(
        settled.retries,
        rows[1..],
        "the queue after the second attempt"
    );
    let task = owner.task(&task_id(0)).await;
    assert_eq!(
        (task.status, task.attempts),
        (TaskStatus::Failed, 2),
        "the selected task after its second failure"
    );

    // At the same instant neither the finished task nor a neighbour whose row
    // is still in the future starts.
    for target in [0, 1] {
        let refused = owner
            .tick(&task_id(target), &format!("after-{target}"))
            .await
            .settled();
        assert_eq!(refused, Settled::Blocked("unavailable"), "{target}");
        owner.no_helper();
        assert_eq!(owner.world().await, settled, "the tick for task {target}");
    }
    owner.close().await;
}

#[tokio::test]
async fn the_101st_failure_keeps_every_retry_and_the_first_due_one_starts_once_on_sqlite() {
    prove(Backend::Sqlite).await;
}

#[tokio::test]
async fn the_101st_failure_keeps_every_retry_and_the_first_due_one_starts_once_on_the_file_reference()
 {
    prove(Backend::File).await;
}

/// The second failure renews the retry from its own finish time, applying the
/// next delay in the configured policy. The reopened owner consumes it once.
async fn prove_retry_renewal(backend: Backend) {
    const BASE_MS: i64 = 17_000;
    const CAP_MS: i64 = 51_000;
    let second_code = code(1);
    let prompt = format!(
        "{{% if attempt == 2 %}}{second_code}{{% else %}}{{{{ task.description }}}}{{% endif %}}"
    );
    let site = Site::new(BASE_MS, CAP_MS, &prompt);
    let mut owner = site.open(backend).await;
    owner.seed(1, 3).await;
    let id = task_id(0);
    let first_error = expected(0).error;
    let second_error = format!("Shell command exited with code {second_code}");

    let first_finish = finished_at(0);
    site.clock.set_ms(first_finish);
    owner.fail(0).await;
    let first_due = first_finish + 17_000;
    assert_eq!(
        owner.retries().await,
        [Retry {
            task: id.clone(),
            attempt: 2,
            due_at: first_due,
            error: first_error.clone(),
        }]
    );

    site.clock.set_ms(first_due);
    let (wait, held) = owner.tick(&id, "renew-second").await.started();
    assert!(
        owner.retries().await.is_empty(),
        "the second claim consumed the first row"
    );
    let second_finish = first_due + STEP_MS;
    site.clock.set_ms(second_finish);
    held.proceed();
    assert_eq!(settle(wait).await, Settled::Finished(Finish::Committed));

    let renewed_due = second_finish + 34_000;
    let renewed = owner.world().await;
    assert_eq!(
        renewed.retries,
        [Retry {
            task: id.clone(),
            attempt: 3,
            due_at: renewed_due,
            error: second_error.clone(),
        }],
        "the second finish must write exactly one renewed retry"
    );
    let second = renewed
        .runs
        .iter()
        .find_map(|record| match &record.entity {
            Entity::Run(run) if run.task_id == id && run.attempt == 2 => Some(run),
            _ => None,
        })
        .expect("the second attempt has a persisted run");
    assert_eq!(second.status, RunStatus::Failed);
    assert_eq!(
        second.error.as_deref(),
        Some(second_error.as_str()),
        "the second run must retain its own diagnostic"
    );
    let task = owner.task(&id).await;
    assert_eq!(
        (task.status, task.attempts, task.max_attempts),
        (TaskStatus::Retrying, 2, 3)
    );
    assert_eq!(task.assignee.as_deref(), Some(AGENT));
    assert_eq!(renewed.leases, 0);

    owner.close().await;
    let mut owner = site.open(backend).await;
    assert_eq!(owner.lifecycle.drain().await.restart_remaining(), 0);
    assert_eq!(
        owner.world().await,
        renewed,
        "the renewed state survived reopen"
    );

    let key = "renew-third";
    site.clock.set_ms(renewed_due - 1);
    assert_eq!(
        owner.tick(&id, key).await.settled(),
        Settled::Blocked("unavailable")
    );
    owner.no_helper();
    assert_eq!(
        owner.world().await,
        renewed,
        "the refused early third attempt"
    );

    site.clock.set_ms(renewed_due);
    let (wait, held) = owner.tick(&id, key).await.started();
    let reserved = owner.world().await;
    assert!(
        reserved.retries.is_empty(),
        "the third claim consumed the renewed row"
    );
    assert_eq!(reserved.leases, 1);
    let task = owner.task(&id).await;
    assert_eq!((task.status, task.attempts), (TaskStatus::InProgress, 3));
    let runs = owner.runs_of(&id).await;
    assert_eq!(runs.len(), 3);
    let third = &runs[0];
    assert_eq!(
        (
            third.task_id.as_str(),
            third.agent_id.as_str(),
            third.attempt,
            third.status
        ),
        (id.as_str(), AGENT, 3, RunStatus::Preparing)
    );
    assert_eq!(
        reserved
            .runs
            .iter()
            .filter(|r| r.entity.id() != third.id)
            .cloned()
            .collect::<Vec<_>>(),
        renewed.runs,
        "the third claim kept both earlier runs"
    );
    assert_eq!(owner.tick(&id, key).await.settled(), Settled::Replay);
    assert_eq!(
        owner.tick(&id, "renew-third-again").await.refused(),
        Failure::Stopped
    );
    owner.no_helper();
    assert_eq!(owner.world().await, reserved, "duplicate third dispatches");

    held.proceed();
    assert_eq!(settle(wait).await, Settled::Finished(Finish::Committed));
    let exhausted = owner.world().await;
    assert!(exhausted.retries.is_empty());
    assert_eq!(exhausted.leases, 0);
    let Entity::Agent(agent) = &exhausted.agent.entity else {
        panic!("the fixture agent disappeared");
    };
    assert_eq!(
        (agent.status, agent.current_task.as_deref()),
        (AgentStatus::Idle, None)
    );
    let task = owner.task(&id).await;
    assert_eq!((task.status, task.attempts), (TaskStatus::Failed, 3));
    let mut runs = owner.runs_of(&id).await;
    runs.sort_by_key(|run| run.attempt);
    assert_eq!(runs.len(), 3);
    for (run, (attempt, finish, error)) in runs.iter().zip([
        (1, first_finish, &first_error),
        (2, second_finish, &second_error),
        (3, renewed_due, &first_error),
    ]) {
        assert_eq!(
            (
                run.task_id.as_str(),
                run.agent_id.as_str(),
                run.attempt,
                run.status
            ),
            (id.as_str(), AGENT, attempt, RunStatus::Failed)
        );
        assert_eq!(run.error.as_deref(), Some(error.as_str()));
        assert_eq!(
            run.finished_at.as_deref(),
            Some(orch_core::clock::iso_from_epoch_ms(finish).as_str())
        );
        assert!(run.pid.is_some() && run.process_start.is_some());
    }
    assert_eq!(runs[2].id, third.id);

    assert_eq!(
        owner.tick(&id, "renew-after-exhaustion").await.settled(),
        Settled::Blocked("unavailable")
    );
    owner.no_helper();
    assert_eq!(owner.world().await, exhausted);
    owner.close().await;
}

#[tokio::test]
async fn the_second_failure_renews_the_retry_for_one_exact_due_third_attempt_on_sqlite() {
    prove_retry_renewal(Backend::Sqlite).await;
}

#[tokio::test]
async fn the_second_failure_renews_the_retry_for_one_exact_due_third_attempt_on_the_file_reference()
{
    prove_retry_renewal(Backend::File).await;
}

async fn prove_retry_cap(backend: Backend) {
    let site = Site::new(17_000, 25_000, "{{ task.description }}");
    let mut owner = site.open(backend).await;
    owner.seed(1, 3).await;
    let id = task_id(0);
    let error = expected(0).error;
    let first_finish = finished_at(0);
    site.clock.set_ms(first_finish);
    owner.fail(0).await;
    let first_due = first_finish + 17_000;
    assert_eq!(
        owner.retries().await,
        [Retry {
            task: id.clone(),
            attempt: 2,
            due_at: first_due,
            error: error.clone(),
        }]
    );

    site.clock.set_ms(first_due);
    let (wait, held) = owner.tick(&id, "cap-second-attempt").await.started();
    let second_finish = first_due + STEP_MS;
    site.clock.set_ms(second_finish);
    held.proceed();
    assert_eq!(settle(wait).await, Settled::Finished(Finish::Committed));
    assert_eq!(
        owner.retries().await,
        [Retry {
            task: id,
            attempt: 3,
            due_at: second_finish + 25_000,
            error,
        }],
        "the second backoff exceeds the configured cap before clamping"
    );
    owner.close().await;
}

#[tokio::test]
async fn the_second_failure_caps_the_retry_delay_on_sqlite() {
    prove_retry_cap(Backend::Sqlite).await;
}

#[tokio::test]
async fn the_second_failure_caps_the_retry_delay_on_the_file_reference() {
    prove_retry_cap(Backend::File).await;
}

mod snapshot_controls {
    use super::*;
    use std::future::ready;
    use std::sync::mpsc;

    fn refused(reason: &str) -> StoreError {
        StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(
            reason.into(),
        )))
    }

    #[tokio::test(start_paused = true)]
    async fn a_transient_snapshot_refusal_opens_on_the_second_attempt() {
        let (tx, rx) = mpsc::sync_channel(1);
        tx.try_send(()).unwrap();
        let mut attempts = 0;
        let opened = open_snapshot(Instant::now() + SNAPSHOT_BUDGET, || {
            attempts += 1;
            let sent = tx.try_send(());
            rx.try_recv().unwrap();
            ready(sent.map_err(|_| refused("overloaded")))
        })
        .await;
        assert_eq!((opened, attempts), (Ok(()), 2));
    }

    #[tokio::test(start_paused = true)]
    async fn full_and_disconnected_snapshot_queues_both_expire_at_the_deadline() {
        for disconnected in [false, true] {
            let (tx, rx) = mpsc::sync_channel(1);
            tx.try_send(()).unwrap();
            let _receiver = if disconnected {
                drop(rx);
                None
            } else {
                Some(rx)
            };
            let deadline = Instant::now() + SNAPSHOT_PAUSE * 3;
            let error = open_snapshot(deadline, || {
                let refusal = tx.try_send(()).unwrap_err();
                assert_eq!(
                    matches!(refusal, mpsc::TrySendError::Disconnected(())),
                    disconnected
                );
                ready(Err::<(), _>(refused("overloaded")))
            })
            .await
            .unwrap_err();
            assert_eq!(
                (Instant::now(), error.as_str()),
                (
                    deadline,
                    "R40 snapshot open deadline expired after 3 attempt(s)"
                )
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_different_snapshot_error_returns_on_its_first_attempt() {
        let error = open_snapshot(Instant::now() + SNAPSHOT_BUDGET, || {
            ready(Err::<(), _>(refused("overloaded elsewhere")))
        })
        .await
        .unwrap_err();
        assert!(
            error.contains("failed after 1 attempt(s)") && error.contains("overloaded elsewhere"),
            "{error}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_late_retry_wake_never_starts_another_snapshot_open() {
        let deadline = Instant::now() + SNAPSHOT_PAUSE * 2;
        let mut attempts = 0;
        let mut opening = Box::pin(open_snapshot(deadline, || {
            attempts += 1;
            ready(Err::<(), _>(refused("overloaded")))
        }));
        assert!(futures::poll!(opening.as_mut()).is_pending());
        tokio::time::advance(SNAPSHOT_PAUSE * 3).await;
        assert_eq!(
            opening.await.unwrap_err(),
            "R40 snapshot open deadline expired after 1 attempt(s)"
        );
        assert_eq!(attempts, 1);
    }
}
