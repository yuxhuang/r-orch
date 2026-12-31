//! What a run durably keeps when its Pi child reports part of its usage and
//! then fails or is interrupted (spec R86 and R87, issue 123).
//!
//! The real native coordinator supervises a real child on the file and the
//! SQLite stores. The child is a synthetic Pi executable written into the
//! test's own directory: it emits one `message_end` record and then exits with
//! an error, or stays up until the run is stopped from outside. No finish is
//! built by hand and no real agent CLI runs. The evidence
//! is `read_run_usage`, `read_totals` and the leases after the coordinator's
//! own finish, and again after the same dispatch key is replayed.
//!
//! The R37 scenes also keep the run's events: a line seen live before the
//! cancel is stored once under its number on both stores (E534).
//!
//! A scenario failure is reported before shutdown. Cleanup independently
//! checks the coordinator, the original child's reap proof, admission idle
//! and (for SQLite) the storage worker join.

use super::*;
use crate::orchestrator::collect::custody::{
    ClaimCustody, CustodyBudget, CustodyInventory, Handover, Refused,
};
use orch_core::store::events::EventGap;
use std::future::Future;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;
mod adapters;
mod reported_model;
mod routes;

const TASK: &str = "tsk_usage001";
const AGENT: &str = "agent";
const CANARY: &str = "tsk_usage_canary";
pub(super) const RUN: &str = "run_0000001";
const KEY: &str = "synthetic-interrupted-usage";
pub(super) const REQUESTED: &str = "synthetic-requested-model";
pub(super) const REPORTED: &str = "synthetic-reported-model";
pub(super) const BACKENDS: [&str; 2] = ["file", "sqlite"];
const STAGE_WAIT: Duration = Duration::from_secs(30);
const COMPLETION_WAIT: Duration = Duration::from_secs(30);
const STORAGE_WAIT: Duration = Duration::from_secs(15);
const CLEANUP_WAIT: Duration = Duration::from_secs(15);
const JOIN_GRACE: Duration = Duration::from_secs(15);

type Check<T> = std::result::Result<T, String>;

/// The line a child that stays up prints after its report. Seeing it as an
/// event proves the report before it was observed.
const UP: &str = "synthetic-up";

/// What ends a run from outside its child.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Interrupt {
    /// Nothing: the child ends itself.
    Never,
    /// No further event within the agent's stall limit.
    Stall,
    /// The agent's total time limit.
    Timeout,
    /// The coordinator's own cancel, which its shutdown asks of every run.
    Stop,
    /// The R37 cancel of the task, committed while the run holds its claim.
    Cancel,
    /// The same cancel before the released child's mail is acknowledged, with
    /// an empty mailbox.
    CancelEarly,
    LateCancel(WriterExit),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriterExit {
    Release,
    Abort,
    Timeout,
}

impl Interrupt {
    fn late_writer(self) -> Option<WriterExit> {
        match self {
            Self::LateCancel(exit) => Some(exit),
            _ => None,
        }
    }
}

/// One private FIFO, kept open at both ends so a release or abort never waits
/// for the writer to open it. The script's own timed read is the fallback if
/// the test process exits without dropping this guard.
struct LateUsageWriter(std::fs::File);

impl LateUsageWriter {
    fn new(bin: &Path) -> Self {
        let fifo = bin.join("control");
        let status = std::process::Command::new("/usr/bin/mkfifo")
            .env_clear()
            .args(["-m", "600"])
            .arg(&fifo)
            .status()
            .expect("create the private writer FIFO");
        assert!(status.success(), "mkfifo failed: {status}");
        Self(
            std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(fifo)
                .expect("open the private writer FIFO"),
        )
    }

    fn send(&self, message: &[u8]) -> std::io::Result<()> {
        (&self.0).write_all(message)
    }
}

impl Drop for LateUsageWriter {
    fn drop(&mut self) {
        let _ = self.send(b"abort\n");
    }
}

/// A partial report: input and cache read counted, output an explicit zero,
/// reasoning and cache write never named. The run was aborted after it.
const PARTIAL: &str = r#"printf '%s\n' '{"type":"message_end","message":{"role":"assistant","content":[],"model":"synthetic-reported-model","stopReason":"aborted","usage":{"input":17,"output":0,"cacheRead":4}}}'"#;
/// A record that names neither a model nor a counter.
const SILENT: &str =
    r#"printf '%s\n' '{"type":"message_end","message":{"role":"assistant","content":[]}}'"#;

/// What became durable for the one run.
#[derive(Debug, PartialEq)]
pub(super) struct Landed {
    pub(super) events: Vec<SequencedEvent>,
    gaps: Vec<EventGap>,
    pub(super) status: RunStatus,
    pub(super) error: Option<String>,
    revision: orch_core::store::Revision,
    result: Option<orch_core::store::finish::RunResult>,
    pub(super) usage: Option<orch_core::RunUsage>,
    pub(super) totals: orch_core::store::finish::ProjectTotals,
    pub(super) second_run: bool,
    pub(super) leases: usize,
    retried: bool,
}

/// One run's durable record at three points.
pub(super) struct Seen {
    pub(super) settled: Landed,
    /// After the same dispatch key was submitted again.
    pub(super) replayed: Landed,
    /// After shutdown, from a new storage instance over the same files.
    pub(super) reopened: Landed,
    pub(super) exit: orch_core::process::ExitOutcome,
}

async fn within<T>(stage: &str, limit: Duration, operation: impl Future<Output = T>) -> Check<T> {
    tokio::time::timeout(limit, operation)
        .await
        .map_err(|_| format!("{stage} exceeded {limit:?}"))
}

/// An already admitted blocking operation may outlive its async caller. Keep
/// polling the same future after a deadline, including SQLite's close join.
/// These deadlines require the operation to yield. Fixture setup and the
/// synchronous seal check are outside the bounds. On hard expiry, preserve
/// the fixture and exit: Nextest isolates this test in its own process.
/// Direct libtest execution would exit the whole test binary. Unwinding
/// into Tokio's blocking pool could hang and lose the failure deadline.
async fn owned_within<T>(
    kind: &str,
    stage: &str,
    limit: Duration,
    operation: impl Future<Output = T>,
    on_unresolved: impl FnOnce(),
) -> Check<T> {
    let mut operation = pin!(operation);
    let deadline = match within(stage, limit, operation.as_mut()).await {
        Ok(value) => return Ok(value),
        Err(deadline) => deadline,
    };
    eprintln!("{kind}: {deadline}; waiting for the owned operation");
    match within(stage, JOIN_GRACE, operation.as_mut()).await {
        Ok(_) => Err(format!("{deadline}; joined during grace")),
        Err(_) => {
            eprintln!("{kind}: {deadline}; still unjoined after {JOIN_GRACE:?} grace");
            on_unresolved();
            std::process::exit(1);
        }
    }
}

async fn checked<T, E>(
    stage: &str,
    limit: Duration,
    operation: impl Future<Output = std::result::Result<T, E>>,
) -> Check<T> {
    within(stage, limit, operation)
        .await?
        .map_err(|_| format!("{stage} failed"))
}

/// The only PATH entry the child sees: one absolute directory that holds the
/// synthetic `pi` and nothing else.
fn sealed_path(bin: &std::path::Path) -> String {
    assert!(bin.is_absolute(), "a fixture PATH entry must be absolute");
    std::env::join_paths([bin])
        .expect("a fixture PATH entry holds no separator")
        .into_string()
        .expect("a fixture PATH entry is text")
}

async fn read(storage: &dyn Storage) -> Check<Landed> {
    fn stored<T>(stage: &str, result: std::result::Result<T, StoreError>) -> Check<T> {
        result.map_err(|_| format!("{stage} failed"))
    }

    let view = stored("open usage snapshot", storage.read(caller()).await)?;
    let Some(Record {
        entity: Entity::Run(run),
        revision,
        ..
    }) = stored("read run", view.get(EntityKind::Run, RUN).await)?
    else {
        return Err("the run was not stored".into());
    };
    // The synthetic scripts emit fewer than a page of events. Refuse a full
    // page so callers never prove absence from a truncated readback.
    const EVENT_LIMIT: usize = 100;
    let events = stored(
        "read run events",
        view.read_events(RUN, 0, EVENT_LIMIT).await,
    )?;
    if events.len() >= EVENT_LIMIT {
        return Err("run event readback reached the fixture limit".into());
    }
    Ok(Landed {
        events,
        gaps: stored("read run event gaps", view.read_event_gaps(RUN).await)?,
        status: run.status,
        error: run.error.clone(),
        revision,
        result: stored("read run result", view.read_run_result(RUN).await)?,
        usage: stored("read run usage", view.read_run_usage(RUN).await)?,
        totals: stored("read project totals", view.read_totals().await)?,
        second_run: stored(
            "read second run",
            view.get(EntityKind::Run, "run_0000002").await,
        )?
        .is_some(),
        leases: stored("read leases", view.read_leases().await)?.len(),
        retried: stored("read retry", view.read_retry(TASK).await)?.is_some(),
    })
}

/// Records a usage-only write must leave alone after the release commits.
async fn cancelled_run_related_rows(
    storage: &dyn Storage,
) -> Check<(
    Option<Record>,
    Option<Record>,
    Option<Record>,
    Vec<orch_core::store::intents::Intent>,
)> {
    let view = storage.read(caller()).await.map_err(|e| e.to_string())?;
    Ok((
        view.get(EntityKind::Task, TASK)
            .await
            .map_err(|e| e.to_string())?,
        view.get(EntityKind::Agent, AGENT)
            .await
            .map_err(|e| e.to_string())?,
        view.get(EntityKind::Task, CANARY)
            .await
            .map_err(|e| e.to_string())?,
        view.read_pending_intents(0, 32)
            .await
            .map_err(|e| e.to_string())?,
    ))
}

/// Reads the run again from storage opened anew.
async fn reopened(kind: &str, f: Fixture) -> Check<Landed> {
    let reopened = reopen_fixture(kind, f)?;
    let retain =
        || eprintln!("{kind}: reopened storage fixture retained after an unjoined operation");
    let landed = owned_within(
        kind,
        "reopened storage readback",
        STORAGE_WAIT,
        read(reopened.storage.as_ref()),
        retain,
    )
    .await
    .and_then(|read| read);

    // Even a read that fails or joins during grace must close SQLite before
    // Reopened drops the directory. A hard timeout exits without dropping it.
    if let Some(sql) = &reopened.sqlite {
        let closed = owned_within(
            kind,
            "reopened SQLite close",
            CLEANUP_WAIT,
            sql.close(),
            retain,
        )
        .await
        .and_then(|result| result.map_err(|_| "reopened SQLite close failed".into()));
        return match (landed, closed) {
            (Ok(landed), Ok(())) => Ok(landed),
            (Err(read), Err(close)) => Err(format!("{read}; {close}")),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
    }
    landed
}

/// One dispatched run of `adapter`, whose synthetic child `command` runs the
/// shell `body`.
pub(super) async fn run_once(kind: &str, adapter: &str, command: &str, body: &str) -> Seen {
    run_with_attempts(kind, adapter, command, body, 1, Interrupt::Never).await
}

async fn run_with_attempts(
    kind: &str,
    adapter: &str,
    command: &str,
    body: &str,
    max_attempts: u32,
    interrupt: Interrupt,
) -> Seen {
    run_requesting(
        Some(REQUESTED),
        kind,
        adapter,
        command,
        body,
        max_attempts,
        interrupt,
    )
    .await
}

/// [`run_with_attempts`] for an agent that asks for `requested`, or for none.
async fn run_requesting(
    requested: Option<&'static str>,
    kind: &str,
    adapter: &str,
    command: &str,
    body: &str,
    max_attempts: u32,
    interrupt: Interrupt,
) -> Seen {
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let child = bin.join(command);
    let late = interrupt.late_writer();
    let interpreter = if late.is_some() {
        "/bin/bash"
    } else {
        "/bin/sh"
    };
    std::fs::write(&child, format!("#!{interpreter}\n{body}\n")).unwrap();
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o700)).unwrap();
    let env: indexmap::IndexMap<String, String> = [("PATH".to_owned(), sealed_path(&bin))].into();
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let f = Fixture::new(kind).await;
    // Only the cancel transaction needs a restart authority. The file kind
    // then has a native store of its own, so every access goes through this.
    let held = match interrupt {
        Interrupt::Cancel | Interrupt::CancelEarly | Interrupt::LateCancel(_) => {
            Some(steady_authority(&f, kind).await)
        }
        _ => None,
    };
    let storage = held
        .as_ref()
        .map_or_else(|| f.storage.clone(), |held| held.storage.clone());
    // A limit under test is short. The others only stop a run that never ends,
    // and not by the wait that watches it.
    let (stall_ms, timeout_ms) = match interrupt {
        Interrupt::Stall => (5_000, 20_000),
        Interrupt::Timeout => (15_000, 5_000),
        _ => (15_000, 20_000),
    };
    let adapter = adapter.to_owned();
    let seed = storage.transaction(caller(), Lane::Entities, move |u| {
        let mut task = orch_core::test_support::make_task();
        task.id = TASK.into();
        task.status = TaskStatus::Todo;
        task.assignee = None;
        task.attempts = 0;
        task.max_attempts = max_attempts;
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
        if late.is_some() {
            let mut canary = task.clone();
            canary.id = CANARY.into();
            u.create(Entity::Task(Box::new(canary)))?;
        }
        u.create(Entity::Task(Box::new(task)))?;
        let mut agent = orch_core::test_support::make_agent();
        agent.id = AGENT.into();
        agent.adapter = adapter;
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        agent.config.model = requested.map(str::to_owned);
        agent.config.env = Some(env);
        agent.config.stall_timeout_ms = Some(stall_ms);
        agent.config.timeout_ms = Some(timeout_ms);
        u.create(Entity::Agent(Box::new(agent)))?;
        let ClaimOutcome::Granted(lease) = u.claim_lease(
            &NewLease {
                task: "probe".into(),
                agent: "probe".into(),
                run: "probe".into(),
            },
            0,
        )?
        else {
            panic!("the lineage probe was refused");
        };
        u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
        Ok(lease.lineage)
    });
    let lineage = owned_within(kind, "seed transaction", STORAGE_WAIT, seed, || {
        eprintln!("{kind}: storage fixture retained after an unjoined operation");
    })
    .await
    .and_then(|seeded| seeded.map_err(|_| "seed transaction failed".into()));

    let (manager, work, seal) = real(root.path());
    let mut seal = Some(seal);
    let writer = late.map(|_| LateUsageWriter::new(&bin));
    let mut retain = || {
        eprintln!("{kind}: process and storage fixtures retained after an unjoined operation");
        if let Some(writer) = &writer {
            let _ = writer.send(b"abort\n");
        }
        if let Some(seal) = seal.take() {
            seal.expect_retention();
            drop(seal);
        }
    };
    let (proof_tx, mut proof_rx) = oneshot::channel();
    let (supervision_tx, mut supervision_rx) = tokio::sync::mpsc::unbounded_channel();
    let (finish_tx, mut finish_rx) = tokio::sync::mpsc::unbounded_channel();
    let (reached_tx, reached_rx) = oneshot::channel::<()>();
    let (resume_tx, resume_rx) = oneshot::channel::<()>();
    let early = (interrupt == Interrupt::CancelEarly).then_some((reached_tx, resume_rx));
    let runtime = async {
        let lineage = lineage?;
        let dependencies = Dependencies {
            normal: None,
            inbound: None,
            storage: storage.clone(),
            caller: caller(),
            scratch: f.scratch.clone(),
            process: manager.clone(),
            factory: Arc::new(factory_for(ports.process, manager.clone(), 2)),
            workspace: ports.workspace,
            admission: Arc::new(orch_core::process::NoopSpawnAdmission),
            config: orch_domain::default_config(),
            templates: ports.templates,
            skills: Arc::new(FakeSkillLoader::new()),
            clock: Arc::new(FixedClock::new()),
            ids: Arc::new(SeqIdGenerator::new()),
            events: Arc::new(crate::events::EventBus::new()),
            drop_completion_workspace: false,
        };
        let mut runtime = match &held {
            Some(held) => {
                Runtime::new_bound(dependencies, ports.spool, held.authority.clone()).await
            }
            None => Runtime::new(dependencies, ports.spool, lineage),
        }
        .map_err(|_| "construct coordinator failed".to_owned())?;
        // The SQLite cancel scenes retain through the storage's one writer.
        if let (Some(_), Some(sql)) = (&held, &f.sqlite) {
            runtime.retain_through(super::super::super::assembly::retainer(sql.clone()));
        }
        let probe = Arc::new(BoundProbe::default());
        probe.controls.lock().unwrap().insert(
            TASK.into(),
            Box::new(move |control| {
                *control.seams.original_proof.lock().unwrap() = Some(proof_tx);
                *control.seams.before_acknowledgement.lock().unwrap() = early;
                if late.is_some() {
                    *control.seams.supervision_events.lock().unwrap() = Some(supervision_tx);
                }
            }),
        );
        runtime.bound_test = Some(probe);
        if late.is_some() {
            *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                let _ = finish_tx.send(event);
            }));
        }
        Ok::<_, String>(runtime)
    }
    .await;
    let request = || Dispatch {
        task: TASK.into(),
        agent: AGENT.into(),
        key: KEY.into(),
        explicit: false,
    };
    let primary = async {
        let runtime = runtime.as_ref().map_err(Clone::clone)?;
        // A dispatch can be in a file-store transaction before it registers
        // any worker. Keep the dispatch itself through grace. If it admits
        // a worker late, shutdown below still cancels and joins that worker.
        let job = owned_within(
            kind,
            "dispatch",
            STAGE_WAIT,
            runtime.dispatch(request()),
            &mut retain,
        )
        .await?
        .map_err(|_| "dispatch failed".to_owned())?;
        let mut witnessed = None;
        if matches!(interrupt, Interrupt::Stop | Interrupt::Cancel) {
            let seen = within("the child's report", STAGE_WAIT, async {
                loop {
                    let live = runtime.live_events(TASK, RUN);
                    if let Some(seen) = live.into_iter().find(is_up) {
                        break seen;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            witnessed = Some(seen);
        }
        if interrupt == Interrupt::Stop && !runtime.cancel(TASK).await {
            return Err("the run refused its cancel".into());
        }
        if interrupt == Interrupt::CancelEarly {
            within(
                "the released child before its acknowledgement",
                STAGE_WAIT,
                reached_rx,
            )
            .await?
            .map_err(|_| "the run never reached its acknowledgement".to_owned())?;
        }
        let mut original = None;
        let mut unchanged = None;
        let mut writer_identity = None;
        if late.is_some() {
            within(
                "supervisor confirms original process exit",
                STAGE_WAIT,
                async {
                    while let Some(event) = supervision_rx.recv().await {
                        if matches!(event, SupervisionEvent::OriginalExitConfirmed) {
                            return Ok::<_, String>(());
                        }
                    }
                    Err("supervision ended before original exit confirmation".into())
                },
            )
            .await??;
            let writer_pid = within("late writer announces its PID", STAGE_WAIT, async {
                loop {
                    match std::fs::read_to_string(bin.join("writer.pid")) {
                        Ok(text) if text.ends_with('\n') => {
                            break text.trim().parse::<u32>().map_err(|e| e.to_string());
                        }
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => break Err(e.to_string()),
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await??;
            let start = manager
                .observe(writer_pid)
                .map_err(|e| e.to_string())?
                .ok_or("late writer ended before R37 could cancel")?;
            writer_identity = Some((writer_pid, start));
            let view = storage.read(caller()).await.map_err(|e| e.to_string())?;
            original = view.read_lease(TASK).await.map_err(|e| e.to_string())?;
            if original.is_none() {
                return Err("no original claim at the release boundary".into());
            }
        }
        let mut retained = None;
        if let Some(held) = &held {
            retained = runtime
                .cancels
                .lock()
                .unwrap()
                .get(TASK)
                .and_then(|control| control.retained());
            if retained.is_none() {
                return Err("the running child has no retained output".into());
            }
            cancel_claimed(runtime, held).await?;
        }
        if interrupt == Interrupt::CancelEarly {
            // The report is in the pipe before the worker goes on to read.
            within("the child's report is written", STAGE_WAIT, async {
                while !bin.join("printed").is_file() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
            resume_tx
                .send(())
                .map_err(|_| "the run left its acknowledgement".to_owned())?;
        }
        if let Some(exit) = late {
            let before = read(storage.as_ref()).await?;
            if before.status != RunStatus::Cancelled
                || before.leases != 0
                || before.usage != Some(orch_core::RunUsage::default())
                || finish_rx.try_recv().is_ok()
            {
                return Err(format!(
                    "expected committed R37 before late observation: {before:?}"
                ));
            }
            unchanged = Some(cancelled_run_related_rows(storage.as_ref()).await?);
            let writer = writer.as_ref().expect("late writer has a control FIFO");
            let message: &[u8] = match exit {
                WriterExit::Release => {
                    std::fs::write(bin.join("release"), []).map_err(|e| e.to_string())?;
                    b"release\n"
                }
                WriterExit::Abort => b"abort\n",
                WriterExit::Timeout => b"",
            };
            writer.send(message).map_err(|e| e.to_string())?;

            let (writer_pid, start) =
                writer_identity.expect("late writer has an observed identity");
            let wait = if exit == WriterExit::Timeout {
                STAGE_WAIT
            } else {
                Duration::from_secs(5)
            };
            within("the observed late writer exits", wait, async {
                while manager
                    .observe(writer_pid)
                    .map_err(|e| e.to_string())?
                    .as_ref()
                    == Some(&start)
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Ok::<_, String>(())
            })
            .await??;
            let decision =
                std::fs::read_to_string(bin.join("writer.exit")).map_err(|e| e.to_string())?;
            let expected = match exit {
                WriterExit::Release => "release",
                WriterExit::Abort => "abort",
                WriterExit::Timeout => "timeout",
            };
            if decision != expected {
                return Err(format!(
                    "late writer took {decision:?}, expected {expected:?}"
                ));
            }
            if bin.join("release").is_file() != (exit == WriterExit::Release) {
                return Err("unexpected release marker state".into());
            }
        }
        // The coordinator owns the worker. Timing out this receiver leaves
        // the worker registered for checked shutdown.
        let completion = checked("run completion", COMPLETION_WAIT, job.wait()).await?;
        // A cancelled task's finish only fills in the run's usage, and the
        // worker answers that its run was cancelled.
        let finished = match completion.as_ref() {
            Ok(Outcome::Cancelled) => matches!(
                interrupt,
                Interrupt::Cancel | Interrupt::CancelEarly | Interrupt::LateCancel(_)
            ),
            Ok(Outcome::Finished(Disposition::Committed)) => !matches!(
                interrupt,
                Interrupt::Cancel | Interrupt::CancelEarly | Interrupt::LateCancel(_)
            ),
            _ => false,
        };
        if !finished {
            return Err(format!("the finish was not committed: {completion:?}"));
        }
        let report = owned_within(kind, "drain", STAGE_WAIT, runtime.drain(), &mut retain).await?;
        if (report.completed, report.failed) != (1, 0) {
            return Err(format!("unexpected drain report: {report:?}"));
        }
        if let Some((_, collector)) = &retained
            && collector.inventory() != 0
        {
            return Err("the finished run's output is still held in memory".into());
        }
        if interrupt == Interrupt::CancelEarly
            && retained
                .as_ref()
                .is_none_or(|(_, collector)| collector.last_sequence() != 0)
        {
            return Err("a line was numbered after the cancel".into());
        }
        let settled = owned_within(
            kind,
            "settled storage readback",
            STORAGE_WAIT,
            read(storage.as_ref()),
            &mut retain,
        )
        .await??;

        if let Some(original) = original {
            if settled.status != RunStatus::Cancelled {
                return Err(format!(
                    "late finish rewrote the cancelled outcome: {settled:?}"
                ));
            }
            use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
            let events: Vec<_> = std::iter::from_fn(|| finish_rx.try_recv().ok()).collect();
            let [
                FinishEvent::Published(published),
                FinishEvent::SettlementConsumed(settled_record),
                FinishEvent::Ack(acked, Ok(())),
                FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
                ..,
            ] = events.as_slice()
            else {
                return Err(format!("missing guarded publication/ack: {events:?}"));
            };
            if published != settled_record
                || published != acked
                || (
                    published.run.as_str(),
                    published.lineage.as_str(),
                    published.epoch,
                ) != (
                    original.run.as_str(),
                    original.lineage.as_str(),
                    original.epoch,
                )
                || returned.usage != published.usage
                || published.usage.tokens_input != (late == Some(WriterExit::Release)).then_some(17)
            {
                return Err(format!("unexpected original-claim observation: {events:?}"));
            }
            let record = published.clone();
            let replay = runtime.finish.submit(record).await;
            if replay != Ok(Disposition::Committed)
                || read(storage.as_ref()).await? != settled
                || Some(cancelled_run_related_rows(storage.as_ref()).await?) != unchanged
            {
                return Err("exact R129 record replay changed durable state".into());
            }
        }

        let job = owned_within(
            kind,
            "replay dispatch",
            STAGE_WAIT,
            runtime.dispatch(request()),
            &mut retain,
        )
        .await?
        .map_err(|_| "replay dispatch failed".to_owned())?;
        let replay = checked("replay completion", STAGE_WAIT, job.wait()).await?;
        if !matches!(replay.as_ref(), Ok(Outcome::Replay(Some(run))) if run == RUN) {
            return Err("unexpected replay outcome".into());
        }
        let replayed = owned_within(
            kind,
            "replayed storage readback",
            STORAGE_WAIT,
            read(storage.as_ref()),
            &mut retain,
        )
        .await??;
        Ok((settled, replayed, witnessed))
    }
    .await;

    if let Err(error) = &primary {
        eprintln!("{kind}: primary failure: {error}");
        if let Some(writer) = &writer {
            let _ = writer.send(b"abort\n");
        }
    }
    // Shutdown closes admission and requests cancellation before joining the
    // coordinator and finish workers. The proof receiver survives any earlier
    // deadline, including a timeout waiting for the original job.
    let mut cleanup = Vec::new();
    let mut shutdown = None;
    let mut retained_errors = None;
    if let Ok(runtime) = &runtime {
        match owned_within(
            kind,
            "coordinator shutdown",
            CLEANUP_WAIT,
            runtime.shutdown(),
            &mut retain,
        )
        .await
        {
            Ok(report) => {
                if !report.stopping
                    || report.failed != 0
                    || report.finish.failed
                    || report.finish.active != 0
                    || report.finish.last_error.is_some()
                {
                    cleanup.push(format!("coordinator shutdown failed: {report:?}"));
                }
                shutdown = Some(report);
            }
            Err(error) => cleanup.push(error),
        }
        match within(
            "worker outcome inventory",
            CLEANUP_WAIT,
            runtime.take_results(),
        )
        .await
        {
            Ok(results) => {
                retained_errors = Some(results.len());
                if !results.is_empty() {
                    cleanup.push(format!(
                        "coordinator retained {} worker errors",
                        results.len()
                    ));
                }
            }
            Err(error) => cleanup.push(error),
        }
    }

    let (binding, proof_state) = match proof_rx.try_recv() {
        Ok((lease, result)) if lease.task == TASK && lease.run == RUN && lease.agent == AGENT => {
            ("matched", result.ok().map(|proof| proof.state()))
        }
        Ok(_) => ("mismatched", None),
        Err(_) => ("missing", None),
    };
    let proof = match proof_state {
        Some(Proof::Reaped(exit)) => Some(exit),
        _ => {
            cleanup.push(format!(
                "original child proof: binding={binding}; state={proof_state:?}"
            ));
            None
        }
    };
    let idle = work.is_idle();
    if !idle {
        cleanup.push("held-launch admission is not idle".into());
    }

    let mut sqlite_joined = None;
    if let Some(sql) = &f.sqlite {
        // The ordered stop's part for the retained writer, before the storage.
        if held.is_some()
            && let Ok(owner) = sql.custody_owner()
            && !owner.close(std::time::Instant::now() + CLEANUP_WAIT).await
        {
            cleanup.push("the retained writer did not drain".into());
        }
        let closed = owned_within(
            kind,
            "SQLite worker close",
            CLEANUP_WAIT,
            sql.close(),
            &mut retain,
        )
        .await;
        match closed {
            Ok(Ok(())) => sqlite_joined = Some(true),
            Ok(Err(_)) => cleanup.push("SQLite worker close failed".into()),
            Err(error) => cleanup.push(error),
        }
    }

    if primary.is_err() || !cleanup.is_empty() {
        eprintln!(
            "{kind}: cleanup report: shutdown={shutdown:?}; retained_errors={retained_errors:?}; \
             binding={binding}; reaped={proof:?}; idle={idle}; \
             sqlite_joined={sqlite_joined:?}; errors={cleanup:?}"
        );
    }
    let (settled, replayed, witnessed) = primary.unwrap_or_else(|error| panic!("{kind}: {error}"));
    assert!(cleanup.is_empty(), "{kind}: cleanup failed: {cleanup:?}");
    drop(runtime);
    drop(storage);
    let reopened = match held {
        // The native file store is not the fixture's own: open it again over
        // the data directory the authority's fixture still holds.
        Some(held) if kind == "file" => {
            let reopened = held.reopen_file();
            owned_within(
                kind,
                "reopened storage readback",
                STORAGE_WAIT,
                read(reopened.storage.as_ref()),
                || {
                    eprintln!(
                        "{kind}: reopened storage fixture retained after an unjoined operation"
                    )
                },
            )
            .await
            .and_then(|read| read)
        }
        held => {
            drop(held);
            reopened(kind, f).await
        }
    }
    .unwrap_or_else(|error| panic!("{kind}: {error}"));
    if interrupt == Interrupt::Cancel {
        let seen = witnessed.expect("the report was seen live before the cancel");
        witnessed_once(&reopened.events, &reopened.gaps, &seen)
            .unwrap_or_else(|error| panic!("{kind}: {error}"));
        // Nothing was lost here, so no number has a gap and none is missing.
        assert!(reopened.gaps.is_empty(), "{kind}: {:?}", reopened.gaps);
        assert!(
            reopened
                .events
                .iter()
                .map(|entry| entry.seq)
                .eq(1..=reopened.events.len() as u64),
            "{kind}: {:?}",
            reopened.events
        );
    }
    Seen {
        settled,
        replayed,
        reopened,
        exit: proof.expect("cleanup checked original child proof"),
    }
}

fn is_up(entry: &SequencedEvent) -> bool {
    entry
        .event
        .data
        .get("text")
        .and_then(serde_json::Value::as_str)
        == Some(UP)
}

/// The mailbox is empty, so the acknowledgement answers at once and the worker
/// goes on to read a run that R37 has already released. Its collector is
/// registered before the startup gate unlocks, so no line is numbered.
#[tokio::test]
async fn a_cancel_before_the_acknowledgement_numbers_no_later_line() {
    let body = format!(
        "{PARTIAL}\nprintf '%s\\n' '{UP}'\n: > \"${{0%/*}}/printed\"\n\
         while [ -f \"$0\" ]; do /bin/sleep 0.02; done"
    );
    for kind in BACKENDS {
        let Seen {
            settled,
            replayed,
            reopened,
            ..
        } = run_with_attempts(kind, "pi", "pi", &body, 1, Interrupt::CancelEarly).await;
        assert_eq!(settled.status, RunStatus::Cancelled, "{kind}");
        assert_eq!(settled.leases, 0, "{kind}");
        assert!(settled.events.is_empty(), "{kind}: {:?}", settled.events);
        assert!(settled.gaps.is_empty(), "{kind}: {:?}", settled.gaps);
        // The worker did read the child's report.
        assert_eq!(
            settled.usage.as_ref().and_then(|usage| usage.tokens_input),
            Some(17),
            "{kind}"
        );
        assert_eq!(replayed, settled, "{kind}: the replay changed a record");
        assert_eq!(reopened, settled, "{kind}: the reopen changed a record");
    }
}

/// The task's R37 cancel, under the gate the coordinator's own transitions
/// take.
async fn cancel_claimed(runtime: &Runtime, held: &SteadyAuthority) -> Check<()> {
    let gate = within("cancel gate", STAGE_WAIT, runtime.admit_transition())
        .await?
        .map_err(|_| "the cancel gate was refused".to_owned())?
        .map_err(|_| "the cancel was blocked".to_owned())?;
    let view = checked(
        "open cancel snapshot",
        STORAGE_WAIT,
        held.storage.read(caller()),
    )
    .await?;
    let task = checked("read task", STORAGE_WAIT, view.get(EntityKind::Task, TASK))
        .await?
        .ok_or("the task was not stored")?;
    drop(view);
    let transaction = Arc::new(super::super::super::cancel::Transaction::new(
        held.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    ));
    let answer = checked(
        "cancel transaction",
        STORAGE_WAIT,
        runtime.cancel_retained(
            gate,
            transaction,
            super::super::super::cancel::Request {
                task: TASK.into(),
                revision: task.revision,
                key: "synthetic-interrupted-cancel".into(),
            },
        ),
    )
    .await?;
    if answer != super::super::super::cancel::Outcome::Cancelled {
        return Err("the task was not cancelled".into());
    }
    Ok(())
}

/// A Pi child that prints `report`, then fails.
async fn failed_after(kind: &str, report: &str) -> Seen {
    let body = format!("{report}\nprintf '%s\\n' 'synthetic interrupted stream' >&2\nexit 1");
    run_once(kind, "pi", "pi", &body).await
}

pub(super) fn counters(usage: &orch_core::RunUsage) -> [Option<i64>; 5] {
    [
        usage.tokens_input,
        usage.tokens_output,
        usage.tokens_reasoning,
        usage.tokens_cache_read,
        usage.tokens_cache_write,
    ]
}

pub(super) fn charged(totals: &orch_core::store::finish::ProjectTotals) -> [Option<u64>; 5] {
    [
        totals.tokens_input,
        totals.tokens_output,
        totals.tokens_reasoning,
        totals.tokens_cache_read,
        totals.tokens_cache_write,
    ]
}

/// A partial report before a failure is kept as reported: a counted value, an
/// explicit zero and unknown counters stay three different things, the model
/// the CLI named replaces the requested one, and the version stays unknown.
#[tokio::test]
async fn a_failure_after_a_partial_pi_report_keeps_that_usage_once() {
    for kind in BACKENDS {
        let Seen {
            settled,
            replayed,
            reopened,
            exit,
        } = failed_after(kind, PARTIAL).await;
        assert_eq!(reopened, settled, "{kind}: the reopen changed a record");
        assert_eq!(settled.status, RunStatus::Failed, "{kind}");
        assert_eq!(settled.leases, 0, "{kind}: the finish released the claim");
        let usage = settled
            .usage
            .clone()
            .unwrap_or_else(|| panic!("{kind}: no usage was recorded"));
        assert_eq!(
            counters(&usage),
            [Some(17), Some(0), None, Some(4), None],
            "{kind}: counted, explicit zero and unknown are three values"
        );
        assert_eq!(usage.model.as_deref(), Some(REPORTED), "{kind}");
        assert_ne!(usage.model.as_deref(), Some(REQUESTED), "{kind}");
        assert_eq!(usage.adapter_version, None, "{kind}: no version was learnt");
        // One finish, one charge: the total is this run's usage and nothing
        // else, and a counter that was never reported is still unknown.
        assert!(!settled.second_run, "{kind}: a second run appeared");
        assert_eq!(settled.totals.runs, 1, "{kind}");
        assert_eq!(
            charged(&settled.totals),
            [Some(17), Some(0), None, Some(4), None],
            "{kind}"
        );
        assert_eq!(replayed, settled, "{kind}: the replay changed a record");
        assert_eq!(
            exit,
            orch_core::process::ExitOutcome {
                code: Some(1),
                signal: None
            },
            "{kind}: the original Pi child must exit with code 1"
        );
    }
}

/// A child that fails before it reports anything has no counter and no model
/// of its own: every counter stays unknown, never zero, and the requested
/// model stands in the usage.
#[tokio::test]
async fn a_failure_with_no_pi_report_keeps_unknown_counters_and_the_requested_model() {
    for kind in BACKENDS {
        let Seen {
            settled,
            replayed,
            reopened,
            exit,
        } = failed_after(kind, SILENT).await;
        assert_eq!(reopened, settled, "{kind}: the reopen changed a record");
        assert_eq!(settled.status, RunStatus::Failed, "{kind}");
        assert_eq!(settled.leases, 0, "{kind}: the finish released the claim");
        assert_eq!(
            settled.usage,
            Some(orch_core::RunUsage {
                model: Some(REQUESTED.into()),
                ..Default::default()
            }),
            "{kind}: unknown is not zero, and the request stands"
        );
        assert!(!settled.second_run, "{kind}: a second run appeared");
        assert_eq!(settled.totals.runs, 1, "{kind}");
        assert_eq!(
            charged(&settled.totals),
            [None; 5],
            "{kind}: nothing reported, nothing charged"
        );
        assert_eq!(replayed, settled, "{kind}: the replay changed a record");
        assert_eq!(
            exit,
            orch_core::process::ExitOutcome {
                code: Some(1),
                signal: None
            },
            "{kind}: the original Pi child must exit with code 1"
        );
    }
}

#[tokio::test]
async fn reported_terminal_outcomes_file() {
    assert_reported_terminal_outcomes("file", Some(0)).await;
}

#[tokio::test]
async fn reported_terminal_outcomes_sqlite() {
    assert_reported_terminal_outcomes("sqlite", Some(0)).await;
}

#[tokio::test]
async fn reported_terminal_outcomes_exit_one_file() {
    assert_reported_terminal_outcomes("file", Some(1)).await;
}

#[tokio::test]
async fn reported_terminal_outcomes_exit_one_sqlite() {
    assert_reported_terminal_outcomes("sqlite", Some(1)).await;
}

#[tokio::test]
async fn reported_terminal_outcomes_signalled_file() {
    assert_reported_terminal_outcomes("file", None).await;
}

#[tokio::test]
async fn reported_terminal_outcomes_signalled_sqlite() {
    assert_reported_terminal_outcomes("sqlite", None).await;
}

/// Runs the fixture rows whose child exits with `exit_code`, or with `None`
/// the rows whose child a signal kills. Each row is a real child process, so
/// each ending is a separate test.
async fn assert_reported_terminal_outcomes(backend: &str, exit_code: Option<i32>) {
    #[derive(serde::Deserialize)]
    struct Case {
        name: String,
        adapter: String,
        reports: Vec<serde_json::Value>,
        diagnostic: serde_json::Value,
        kind: String,
        failed: bool,
        #[serde(default)]
        exit_code: i32,
        signal: Option<i32>,
        error: Option<String>,
        model: Option<String>,
        input: Option<i64>,
        output: Option<i64>,
        reasoning: Option<i64>,
        cache_read: Option<i64>,
        cache_write: Option<i64>,
    }

    for line in include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/adapters/terminal-outcomes.jsonl"
    ))
    .lines()
    {
        let case: Case = serde_json::from_str(line).unwrap();
        assert!(
            matches!((case.exit_code, case.signal), (0 | 1, None) | (0, Some(9))),
            "{}",
            case.name
        );
        // A child that a signal killed has no exit code.
        let code = case.signal.is_none().then_some(case.exit_code);
        if code != exit_code {
            continue;
        }
        let mut script = String::from("/bin/cat <<'REPORTS'\n");
        for report in &case.reports {
            script.push_str(&report.to_string());
            script.push('\n');
        }
        script.push_str("REPORTS\n");
        let command = if case.adapter == "cursor" {
            "cursor-agent"
        } else {
            &case.adapter
        };
        // The shell's builtin kills only the fixture child itself, after its
        // reports are written.
        let ending = match case.signal {
            Some(_) => "kill -KILL $$".to_owned(),
            None => format!("exit {}", case.exit_code),
        };
        let body = format!("{script}printf '%s\\n' 'synthetic interrupted stream' >&2\n{ending}");
        let Seen {
            settled,
            replayed,
            exit,
            ..
        } = run_with_attempts(backend, &case.adapter, command, &body, 2, Interrupt::Never).await;
        let label = format!("{backend}: {}", case.name);
        let status = if case.failed {
            RunStatus::Failed
        } else {
            RunStatus::Succeeded
        };
        assert_eq!(
            exit,
            orch_core::process::ExitOutcome {
                code,
                signal: case.signal
            },
            "{label}"
        );
        assert_eq!(settled.status, status, "{label}");
        assert_eq!(settled.retried, case.failed, "{label}");
        assert_eq!(settled.leases, 0, "{label}");
        assert_eq!(settled, replayed, "{label}");
        let diagnostic = settled
            .events
            .iter()
            .map(|entry| &entry.event)
            .find(|event| event.event_type.as_str() == case.kind);
        assert_eq!(
            diagnostic.map(|event| &event.data),
            Some(&case.diagnostic),
            "{label}"
        );
        // The run's summary is the failure the collector settled on, not the
        // provider payload above. An exit failure also carries the child's
        // synthetic stderr tail, which is not part of the case.
        let summary = settled.error.as_deref().map(|error| {
            error
                .split_once("\n--- ")
                .map_or(error, |(message, _)| message)
        });
        assert_eq!(
            summary,
            case.error.as_deref().filter(|_| case.failed),
            "{label}: run summary"
        );
        let usage = settled.usage.unwrap();
        assert_eq!(
            usage.model.as_deref(),
            case.model.as_deref().or(Some(REQUESTED)),
            "{label}"
        );
        // A counter that no report states stays unknown: never zero, and never
        // a copy of another counter.
        assert_eq!(
            counters(&usage),
            [
                case.input,
                case.output,
                case.reasoning,
                case.cache_read,
                case.cache_write
            ],
            "{label}: input, output, reasoning, cache read, cache write"
        );
    }
}

/// A Pi child that prints `report` and stays up, ended by `interrupt`. The run
/// keeps what was reported, or the requested model and unknown counters when
/// nothing was, and is settled once.
async fn assert_interrupted(kind: &str, interrupt: Interrupt) {
    let reports = [
        (PARTIAL, [Some(17), Some(0), None, Some(4), None], REPORTED),
        (SILENT, [None; 5], REQUESTED),
    ];
    for (report, counts, model) in reports {
        let label = format!("{kind} {interrupt:?} {model}");
        // Ends with its own test directory if nothing else stops it.
        let body = format!(
            "{report}\nprintf '%s\\n' '{UP}'\nwhile [ -f \"$0\" ]; do /bin/sleep 0.02; done"
        );
        let Seen {
            settled,
            replayed,
            reopened,
            exit,
        } = run_with_attempts(kind, "pi", "pi", &body, 1, interrupt).await;

        assert!(
            settled.events.iter().any(is_up),
            "{label}: the run ended before its child had reported"
        );
        assert!(
            exit.signal.is_some(),
            "{label}: the child was not interrupted: {exit:?}"
        );
        let (status, error) = match interrupt {
            Interrupt::Never => unreachable!("the child of this scene stays up"),
            Interrupt::Stall => (RunStatus::Failed, Some("Agent stalled (no events)")),
            Interrupt::Timeout => (RunStatus::TimedOut, Some("Agent execution timed out")),
            Interrupt::Stop
            | Interrupt::Cancel
            | Interrupt::CancelEarly
            | Interrupt::LateCancel(_) => (RunStatus::Cancelled, None),
        };
        assert_eq!(settled.status, status, "{label}");
        assert_eq!(settled.error.as_deref(), error, "{label}");
        assert_eq!(settled.leases, 0, "{label}");
        assert_eq!(
            settled.usage,
            Some(orch_core::RunUsage {
                tokens_input: counts[0],
                tokens_output: counts[1],
                tokens_reasoning: counts[2],
                tokens_cache_read: counts[3],
                tokens_cache_write: counts[4],
                model: Some(model.into()),
                adapter_version: None,
            }),
            "{label}: counted, explicit zero and unknown are three values"
        );
        // A finish after the task's cancel writes only the run's row (R36).
        // Every other finish charges the run's own usage, once.
        let (runs, total) = if interrupt == Interrupt::Cancel {
            (0, [None; 5])
        } else {
            (1, counts.map(|count| count.map(i64::unsigned_abs)))
        };
        assert_eq!(settled.totals.runs, runs, "{label}");
        assert_eq!(charged(&settled.totals), total, "{label}");
        assert!(!settled.second_run, "{label}: a second run appeared");
        assert_eq!(replayed, settled, "{label}: the replay changed a record");
        assert_eq!(reopened, settled, "{label}: the reopen changed a record");
    }
}

#[tokio::test]
async fn a_stalled_run_keeps_its_partial_usage_once_file() {
    assert_interrupted("file", Interrupt::Stall).await;
}

#[tokio::test]
async fn a_stalled_run_keeps_its_partial_usage_once_sqlite() {
    assert_interrupted("sqlite", Interrupt::Stall).await;
}

#[tokio::test]
async fn a_timed_out_run_keeps_its_partial_usage_once_file() {
    assert_interrupted("file", Interrupt::Timeout).await;
}

#[tokio::test]
async fn a_timed_out_run_keeps_its_partial_usage_once_sqlite() {
    assert_interrupted("sqlite", Interrupt::Timeout).await;
}

#[tokio::test]
async fn a_stopped_run_keeps_its_partial_usage_once_file() {
    assert_interrupted("file", Interrupt::Stop).await;
}

#[tokio::test]
async fn a_stopped_run_keeps_its_partial_usage_once_sqlite() {
    assert_interrupted("sqlite", Interrupt::Stop).await;
}

#[tokio::test]
async fn a_cancelled_task_keeps_its_runs_partial_usage_file() {
    assert_interrupted("file", Interrupt::Cancel).await;
}

#[tokio::test]
async fn a_cancelled_task_keeps_its_runs_partial_usage_sqlite() {
    assert_interrupted("sqlite", Interrupt::Cancel).await;
}

async fn sqlite_r37_writer(exit: WriterExit) -> Seen {
    // Bash's timed read needs no child of the writer. Open its FIFO read/write
    // so the deadline still starts if the test process already exited.
    let script = format!(
        r#"
dir=${{0%/*}}
(
    exec 3<> "$dir/control" || exit 1
    printf '%s\n' "$BASHPID" > "$dir/writer.pid" || exit 1
    IFS= read -r -t 12 decision <&3
    status=$?
    if [ "$status" -gt 128 ]; then
        printf timeout > "$dir/writer.exit"
        exit 0
    fi
    [ "$status" -eq 0 ] || exit 1
    if [ "$decision" != release ] || [ ! -f "$dir/release" ]; then
        printf abort > "$dir/writer.exit"
        exit 0
    fi
    {PARTIAL}
    printf release > "$dir/writer.exit"
) & exit 0
"#
    );
    run_with_attempts(
        "sqlite",
        "pi",
        "pi",
        &script,
        1,
        Interrupt::LateCancel(exit),
    )
    .await
}

#[tokio::test]
async fn sqlite_cancel_commits_before_live_pi_usage_arrives() {
    let seen = sqlite_r37_writer(WriterExit::Release).await;
    assert_eq!(
        seen.settled.usage,
        Some(orch_core::RunUsage {
            tokens_input: Some(17),
            tokens_output: Some(0),
            tokens_cache_read: Some(4),
            model: Some(REPORTED.into()),
            ..Default::default()
        })
    );
    assert_eq!(seen.settled.totals, Default::default());
    assert_eq!(seen.settled, seen.replayed);
    assert_eq!(seen.settled, seen.reopened);
}

#[tokio::test]
async fn sqlite_cancel_aborts_live_pi_writer_without_usage() {
    assert_cancelled_without_report(sqlite_r37_writer(WriterExit::Abort).await);
}

#[tokio::test]
async fn sqlite_cancel_waiting_pi_writer_times_out_without_usage() {
    assert_cancelled_without_report(sqlite_r37_writer(WriterExit::Timeout).await);
}

fn assert_cancelled_without_report(seen: Seen) {
    assert_eq!(
        seen.settled.usage,
        Some(orch_core::RunUsage {
            model: Some(REQUESTED.into()),
            ..Default::default()
        })
    );
    assert_eq!(seen.settled.totals, Default::default());
    assert_eq!(seen.settled, seen.replayed);
    assert_eq!(seen.settled, seen.reopened);
}

/// What a cancel may leave of a line that was seen live: its own row, under the
/// same number and with the same payload, once, and no gap over that number.
fn witnessed_once(
    events: &[SequencedEvent],
    gaps: &[EventGap],
    seen: &SequencedEvent,
) -> Check<()> {
    let copies = events
        .iter()
        .filter(|entry| entry.event.data == seen.event.data)
        .count();
    if copies != 1 {
        return Err(format!("the witnessed line is stored {copies} times"));
    }
    if !events.contains(seen) {
        return Err("the witnessed line is not stored under its number".into());
    }
    if gaps
        .iter()
        .any(|gap| gap.after_seq < seen.seq && seen.seq <= gap.after_seq + gap.dropped)
    {
        return Err("a gap covers the witnessed line".into());
    }
    Ok(())
}

fn marker() -> orch_domain::RunEvent {
    orch_domain::RunEvent {
        timestamp: "2025-01-01T00:00:00.000Z".into(),
        event_type: orch_domain::RunEventType::AgentOutput,
        data: serde_json::json!({ "text": UP }),
    }
}

#[test]
fn the_cancel_oracle_refuses_a_dropped_moved_repeated_or_covered_line() {
    let line = |seq| SequencedEvent {
        seq,
        event: marker(),
    };
    let seen = line(2);
    let mut before = line(1);
    before.event.data = serde_json::json!({ "text": "synthetic-before" });
    let blanket = [EventGap {
        after_seq: 0,
        dropped: 2,
    }];
    let elsewhere = [EventGap {
        after_seq: 0,
        dropped: 1,
    }];

    assert_eq!(
        witnessed_once(&[before.clone(), seen.clone()], &[], &seen),
        Ok(())
    );
    assert_eq!(
        witnessed_once(std::slice::from_ref(&seen), &elsewhere, &seen),
        Ok(())
    );
    // A gap over every number does not stand in for the dropped line.
    assert!(witnessed_once(&[], &blanket, &seen).is_err());
    assert!(witnessed_once(std::slice::from_ref(&before), &blanket, &seen).is_err());
    assert!(witnessed_once(std::slice::from_ref(&seen), &blanket, &seen).is_err());
    assert!(witnessed_once(&[seen.clone(), line(3)], &[], &seen).is_err());
    assert!(witnessed_once(&[line(3)], &[], &seen).is_err());
}

#[test]
fn a_cut_gives_no_number_until_it_is_released_or_given_up() {
    let mut collector = Collector::default();
    assert_eq!(collector.keep(marker()).unwrap(), Some(1));
    let cut = collector.cut();
    assert_eq!(collector.keep(marker()).unwrap(), None);
    assert_eq!(collector.last_sequence(), 1);
    cut.give_up();
    // The line behind the given-up cut took number 2, which holds no row.
    assert_eq!(collector.keep(marker()).unwrap(), Some(3));
    collector.cut().release();
    assert_eq!(collector.keep(marker()).unwrap(), None);
    assert_eq!(collector.last_sequence(), 3);
    // A cut that nobody ends stays.
    let mut unended = Collector::default();
    drop(unended.cut());
    assert_eq!(unended.keep(marker()).unwrap(), None);
}

/// A claimed, running task with no child: what R37 needs, and nothing that
/// could finish the run behind the test.
async fn claimed(storage: &dyn Storage) -> Lease {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: TASK.into(),
                    agent: AGENT.into(),
                    run: RUN.into(),
                },
                0,
            )?
            else {
                panic!("the claim was refused");
            };
            let mut task = orch_core::test_support::make_task();
            task.id = TASK.into();
            task.status = TaskStatus::InProgress;
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = AGENT.into();
            agent.current_task = Some(TASK.into());
            unit.create(Entity::Agent(Box::new(agent)))?;
            let mut run = orch_core::test_support::make_run();
            run.id = RUN.into();
            run.task_id = TASK.into();
            run.agent_id = AGENT.into();
            unit.create(Entity::Run(Box::new(run)))?;
            Ok(lease)
        })
        .await
        .unwrap()
}

/// [`claimed`], with the claim made by the store's allocation. Only that records
/// a claim for the run: without one the store answers the run's finish with
/// `NotTheClaim`, and the run is closed instead of finished.
async fn allocated(storage: &dyn Storage) -> Lease {
    use orch_core::store::leases::ClaimedRunOutcome;

    storage
        .transaction(caller(), Lane::Claims, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = TASK.into();
            task.status = TaskStatus::InProgress;
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = AGENT.into();
            agent.current_task = Some(TASK.into());
            unit.create(Entity::Agent(Box::new(agent)))?;
            let mut run = orch_core::test_support::make_run();
            run.id = RUN.into();
            run.task_id = TASK.into();
            run.agent_id = AGENT.into();
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("the claim was refused");
            };
            Ok(lease)
        })
        .await
        .expect("allocate the claimed run")
}

/// How a direct R37 cancel goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Release {
    Committed,
    /// Stopped after the settlement and before the release.
    Interrupted,
    /// Without the run's collector, as the route was before E534.
    Unretained,
}

struct Stored {
    leases: Vec<Lease>,
    status: RunStatus,
    events: Vec<SequencedEvent>,
    gaps: Vec<EventGap>,
}

/// The collector a run on this backend uses: the retained writer's on SQLite.
fn collector_for(f: &Fixture, lease: &Lease) -> Collector {
    match &f.sqlite {
        Some(sql) => {
            super::super::super::assembly::retainer(sql.clone())(&caller(), lease, 0).unwrap()
        }
        None => Collector::default(),
    }
}

/// Closes the storage behind `f` and `held` and reads the run from storage
/// opened anew. The caller has dropped its other handles.
async fn reopen_stored(kind: &str, f: Fixture, held: SteadyAuthority) -> Stored {
    if let Some(sql) = &f.sqlite {
        if let Ok(owner) = sql.custody_owner() {
            assert!(owner.close(std::time::Instant::now() + CLEANUP_WAIT).await);
        }
        sql.close().await.unwrap();
    }
    let reopened = if kind == "file" {
        held.reopen_file()
    } else {
        drop(held);
        reopen_fixture(kind, f).unwrap()
    };
    let view = reopened.storage.read(caller()).await.unwrap();
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = view.get(EntityKind::Run, RUN).await.unwrap()
    else {
        panic!("{kind}: the run was not stored");
    };
    let stored = Stored {
        leases: view.read_leases().await.unwrap(),
        status: run.status,
        events: view.read_events(RUN, 0, 513).await.unwrap(),
        gaps: view.read_event_gaps(RUN).await.unwrap(),
    };
    drop(view);
    if let Some(sql) = &reopened.sqlite {
        sql.close().await.unwrap();
    }
    stored
}

fn direct_request() -> super::super::super::cancel::Request {
    super::super::super::cancel::Request {
        task: TASK.into(),
        revision: orch_core::store::Revision::ONE,
        key: "synthetic-direct-cancel".into(),
    }
}

/// One R37 cancel of a run whose collector `fill` filled, read back from
/// storage opened anew, with the lease it was claimed under. Only handles are
/// dropped and storage closed between the route's answer and the reopen.
async fn cancel_directly(
    kind: &str,
    release: Release,
    fill: impl FnOnce(&mut Collector),
) -> (Lease, Stored) {
    use super::super::super::cancel;

    let f = Fixture::new(kind).await;
    let held = steady_authority(&f, kind).await;
    let lease = claimed(held.storage.as_ref()).await;
    let mut collector = collector_for(&f, &lease);
    fill(&mut collector);
    let transaction = cancel::Transaction::new(
        held.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    );
    transaction
        .interrupt
        .store(release == Release::Interrupted, Ordering::SeqCst);
    let retained = (release != Release::Unretained).then(|| (lease.clone(), collector.share()));
    let answer = transaction.apply_retained(direct_request(), retained).await;
    if release == Release::Interrupted {
        assert!(
            matches!(&answer, Err(StoreError::Backend(cause))
                if cause.to_string().contains("interrupted before release")),
            "{kind}: {answer:?}"
        );
    } else {
        assert_eq!(answer.unwrap(), cancel::Outcome::Cancelled, "{kind}");
    }
    if release != Release::Unretained {
        assert_eq!(collector.inventory(), 0, "{kind} {release:?}");
    }
    drop((collector, transaction));
    (lease, reopen_stored(kind, f, held).await)
}

fn one_line(collector: &mut Collector) {
    collector.push(marker()).unwrap();
}

/// E534: seal, confirmed settlement, release. Stopping between the last two
/// leaves a run that is still owned and has its events. The route without the
/// collector releases a run without them, which the oracle refuses.
#[tokio::test]
async fn a_cancel_never_releases_a_retained_run_without_its_events() {
    let seen = SequencedEvent {
        seq: 1,
        event: marker(),
    };
    for kind in BACKENDS {
        for (release, owned, status) in [
            (Release::Interrupted, true, RunStatus::Preparing),
            (Release::Committed, false, RunStatus::Cancelled),
        ] {
            let (lease, stored) = cancel_directly(kind, release, one_line).await;
            let surviving = owned.then_some(lease);
            assert_eq!(
                stored.leases,
                surviving.into_iter().collect::<Vec<_>>(),
                "{kind} {release:?}"
            );
            assert_eq!(stored.status, status, "{kind} {release:?}");
            assert_eq!(
                witnessed_once(&stored.events, &stored.gaps, &seen),
                Ok(()),
                "{kind} {release:?}"
            );
            assert!(stored.gaps.is_empty(), "{kind} {release:?}");
        }
        let (_, stored) = cancel_directly(kind, Release::Unretained, one_line).await;
        assert!(stored.leases.is_empty(), "{kind}");
        assert!(
            witnessed_once(&stored.events, &stored.gaps, &seen).is_err(),
            "{kind}: the oracle accepted a release without the run's events"
        );
    }
}

/// A quiet stream reaches the oldest-event deadline with two lines. A
/// second arrival must not move that deadline, and empty intake must rearm
/// from the next line. The retained writer runs before any cut or final drain.
#[tokio::test]
async fn retained_handover_uses_the_oldest_lines_deadline() {
    let fixture = Fixture::new("sqlite").await;
    let held = steady_authority(&fixture, "sqlite").await;
    let lease = claimed(held.storage.as_ref()).await;
    let mut collector = collector_for(&fixture, &lease);

    tokio::time::pause();
    let step = collector.share();
    assert!(futures::poll!(std::pin::pin!(step.drive_handover())).is_pending());
    {
        assert_eq!(
            collector.keep(marker()).expect("number the first line"),
            Some(1)
        );
        let mut timer = pin!(step.drive_handover());
        assert!(futures::poll!(timer.as_mut()).is_pending());
        tokio::time::advance(Duration::from_millis(100)).await;
        assert_eq!(
            collector.keep(marker()).expect("number the second line"),
            Some(2)
        );
        tokio::time::advance(Duration::from_millis(149)).await;
        assert!(futures::poll!(timer.as_mut()).is_pending());
        assert_eq!(collector.inventory(), 2);
    }
    // Poll at the exact threshold independently of the timer wheel rounding
    // its wake up to the next millisecond.
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(futures::poll!(pin!(step.drive_handover())).is_ready());
    assert_eq!(
        collector.inventory(),
        1,
        "only the outstanding charge remains"
    );

    tokio::time::resume();
    step.drive_handover().await;
    assert_eq!(collector.inventory(), 0);
    assert_eq!(
        held_leases(held.storage.as_ref()).await,
        1,
        "handover left the lease standing"
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(futures::poll!(std::pin::pin!(step.drive_handover())).is_pending());
    assert_eq!(
        collector
            .keep(marker())
            .expect("number after the idle span"),
        Some(3)
    );
    assert!(futures::poll!(std::pin::pin!(step.drive_handover())).is_pending());
    let rearmed = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_millis(249)).await;
    assert!(futures::poll!(pin!(step.drive_handover())).is_pending());
    // Nothing else arrives. The armed timer itself wakes the driver.
    step.drive_handover().await;
    assert!((Duration::from_millis(250)..=Duration::from_millis(251)).contains(&rearmed.elapsed()));

    tokio::time::resume();
    step.drive_handover().await;
    assert_eq!(collector.inventory(), 0);
    drop((step, collector));
    let stored = reopen_stored("sqlite", fixture, held).await;
    assert_eq!(stored.leases, [lease]);
    assert!(stored.events.iter().map(|entry| entry.seq).eq(1..=3));
    assert!(stored.gaps.is_empty());
}

/// EOF leaves completion waiting on the reaped run's real serial gate.
#[tokio::test]
async fn retained_handover_submits_while_post_eof_completion_waits() {
    let fixture = Fixture::new("sqlite").await;
    let held = steady_authority(&fixture, "sqlite").await;
    let lease = claimed(held.storage.as_ref()).await;
    let mut collector = collector_for(&fixture, &lease);
    let handovers = collector.share();
    let serial = Arc::new(tokio::sync::Mutex::new(()));
    let blocker = serial.lock().await;
    let (at_eof, eof) = oneshot::channel();

    {
        tokio::time::pause();
        let mut completing = pin!(handovers.while_collecting(async {
            let mut stream = futures::stream::iter([marker()]);
            while let Some(event) = stream.next().await {
                collector.keep(event).expect("retain the adapter line");
            }
            at_eof.send(()).expect("observe adapter EOF");
            let mut grace = SupervisionGrace::new(tokio::time::Instant::now());
            let mut left = GATE_WAIT;
            grace.wait_for_gate(&serial, &mut left).await
        }));

        assert!(futures::poll!(completing.as_mut()).is_pending());
        eof.await.expect("the adapter has finished");
        tokio::time::advance(Duration::from_millis(249)).await;
        assert!(futures::poll!(completing.as_mut()).is_pending());
        assert_eq!(handovers.handover_in_flight(), Some(false));
        assert_eq!(handovers.inventory(), 1);
        // The clock's timer wheel may wake on the following millisecond.
        tokio::time::advance(Duration::from_millis(2)).await;
        assert!(futures::poll!(completing.as_mut()).is_pending());
        assert!(
            handovers.handover_in_flight() == Some(true) || handovers.inventory() == 0,
            "the fragment was submitted while completion still waited"
        );

        tokio::time::resume();
        drop(blocker);
        drop(completing.await.expect("completion can now enter"));
    }

    // Completion may have observed the writer's receipt on its last poll.
    if handovers.handover_in_flight() == Some(true) {
        tokio::time::timeout(CLEANUP_WAIT, handovers.drive_handover())
            .await
            .expect("the writer confirms the sparse fragment");
    }
    assert_eq!(collector.inventory(), 0);
    drop((handovers, collector));
    let stored = reopen_stored("sqlite", fixture, held).await;
    assert_eq!(stored.leases, [lease]);
    assert_eq!(
        stored.events,
        [SequencedEvent {
            seq: 1,
            event: marker()
        }]
    );
    assert!(stored.gaps.is_empty());
}

/// Observe each synchronous submission and confirm it on the driver's next poll.
struct ObservedHandover {
    high: u64,
    submitted: tokio::sync::mpsc::UnboundedSender<Handover>,
}

#[async_trait::async_trait]
impl ClaimCustody for ObservedHandover {
    fn number(&mut self) -> Option<u64> {
        self.high += 1;
        Some(self.high)
    }

    fn submit(&mut self, fragment: Handover) -> std::result::Result<(), Box<Refused>> {
        assert!(self.submitted.send(fragment).is_ok(), "observe submission");
        Ok(())
    }

    fn seal(&mut self) -> orch_core::store::Result<()> {
        Ok(())
    }

    async fn settled(&mut self) -> orch_core::store::Result<()> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn idle_handover_driver_wakes_and_rearms_without_another_line() {
    let lease = Lease {
        task: TASK.into(),
        agent: AGENT.into(),
        run: RUN.into(),
        lineage: "synthetic".into(),
        epoch: 1,
        expires_at: 0,
    };
    let (submitted, mut fragments) = tokio::sync::mpsc::unbounded_channel();
    let inventory = CustodyInventory::new(
        &caller(),
        &lease,
        &CustodyBudget::default(),
        0,
        Box::new(ObservedHandover { high: 0, submitted }),
    );
    let mut collector = Collector::retaining(inventory, 0);
    let shared = collector.share();
    let mut driver = pin!(shared.run_handovers());

    {
        let mut observe = pin!(async {
            for seq in 1..=2 {
                tokio::time::advance(Duration::from_secs(1)).await;
                assert_eq!(collector.inventory(), 0);
                assert!(fragments.try_recv().is_err(), "empty intake is disarmed");

                let started = tokio::time::Instant::now();
                assert_eq!(
                    collector.keep(marker()).expect("number the sparse line"),
                    Some(seq)
                );
                tokio::time::advance(Duration::from_millis(249)).await;
                assert!(
                    fragments.try_recv().is_err(),
                    "the deadline has not arrived"
                );
                let submitted =
                    tokio::time::timeout_at(started + Duration::from_millis(252), fragments.recv())
                        .await
                        .expect("the existing idle driver must wake for this line")
                        .expect("the claim still owns the sender");
                assert!(
                    (Duration::from_millis(250)..=Duration::from_millis(251))
                        .contains(&started.elapsed())
                );
                let Handover::Rows(rows) = submitted else {
                    panic!("the sparse line must reach custody as a row");
                };
                assert_eq!(
                    rows,
                    [SequencedEvent {
                        seq,
                        event: marker()
                    }]
                );
                assert_eq!(collector.inventory(), 0, "driver observed the receipt");
            }
        });
        tokio::select! {
            biased;
            never = &mut driver => match never {},
            () = &mut observe => {},
        }
    }
}

/// The storage's own claim behind the observer. What storage accepted reaches
/// `observed`, and each answered wait is announced on `confirmed`. The claim
/// is held by inference and reached through function pointers: this file may
/// not name the concrete storage crate (ENGINE_INFRA_SITES).
struct Forwarding<C> {
    claim: C,
    number: fn(&mut C) -> Option<u64>,
    rows: fn(&mut C, Vec<SequencedEvent>) -> std::result::Result<(), Box<Refused>>,
    settled: fn(&mut C) -> futures::future::BoxFuture<'_, orch_core::store::Result<()>>,
    observed: ObservedHandover,
    confirmed: tokio::sync::mpsc::UnboundedSender<()>,
}

#[async_trait::async_trait]
impl<C: Send> ClaimCustody for Forwarding<C> {
    fn number(&mut self) -> Option<u64> {
        (self.number)(&mut self.claim)
    }

    fn submit(&mut self, fragment: Handover) -> std::result::Result<(), Box<Refused>> {
        let Handover::Rows(rows) = fragment else {
            panic!("the pair must not be handed over as a loss");
        };
        let accepted = rows.clone();
        (self.rows)(&mut self.claim, rows)?;
        self.observed.submit(Handover::Rows(accepted))
    }

    fn seal(&mut self) -> orch_core::store::Result<()> {
        panic!("nothing here cuts the open claim")
    }

    async fn settled(&mut self) -> orch_core::store::Result<()> {
        (self.settled)(&mut self.claim).await?;
        let _ = self.confirmed.send(());
        Ok(())
    }
}

/// The leases, rows and gaps that storage holds for the run now.
async fn standing(storage: &dyn Storage) -> (Vec<Lease>, Vec<SequencedEvent>, Vec<EventGap>) {
    let view = storage.read(caller()).await.expect("read the live run");
    (
        view.read_leases().await.expect("read the leases"),
        view.read_events(RUN, 0, 3).await.expect("read the rows"),
        view.read_event_gaps(RUN).await.expect("read the gaps"),
    )
}

/// R63.b through one armed driver over the storage's own claim. The paused
/// clock times the deadline. It runs on real time for storage's answers, which
/// come from the writer's thread. Lease expiry and renewal are not exercised.
#[tokio::test]
async fn two_arrivals_reach_storage_once_at_the_oldest_deadline_under_one_lease() {
    let fixture = Fixture::new("sqlite").await;
    let held = steady_authority(&fixture, "sqlite").await;
    let lease = claimed(held.storage.as_ref()).await;
    assert_eq!(
        standing(held.storage.as_ref()).await,
        (vec![lease.clone()], vec![], vec![])
    );

    let claim = fixture
        .sqlite
        .as_ref()
        .expect("the SQLite fixture")
        .custody_owner()
        .expect("get the writer's custody owner")
        .claim(&caller(), &lease, 0)
        .expect("claim the stored lease");
    let (submitted, mut fragments) = tokio::sync::mpsc::unbounded_channel();
    let (confirmed, mut answers) = tokio::sync::mpsc::unbounded_channel();
    let forwarding = Forwarding {
        claim,
        number: |claim| claim.number(),
        rows: |claim, rows| {
            claim.rows(rows).map_err(|refused| {
                let refused = *refused;
                Box::new(Refused {
                    error: refused.error,
                    fragment: Handover::Rows(refused.rows),
                })
            })
        },
        settled: |claim| Box::pin(claim.settled()),
        observed: ObservedHandover { high: 0, submitted },
        confirmed,
    };
    let inventory = CustodyInventory::new(
        &caller(),
        &lease,
        &CustodyBudget::default(),
        0,
        Box::new(forwarding),
    );
    let mut collector = Collector::retaining(inventory, 0);
    let shared = collector.share();
    let pair = [
        SequencedEvent {
            seq: 1,
            event: orch_domain::RunEvent {
                timestamp: "2025-01-01T00:00:00.000Z".into(),
                event_type: orch_domain::RunEventType::AgentOutput,
                data: serde_json::json!("synthetic first line"),
            },
        },
        SequencedEvent {
            seq: 2,
            event: orch_domain::RunEvent {
                timestamp: "2025-01-01T00:00:00.100Z".into(),
                event_type: orch_domain::RunEventType::ToolCall,
                data: serde_json::json!({ "name": "synthetic_tool", "input": { "index": 2 } }),
            },
        },
    ];
    let stored = (vec![lease.clone()], pair.to_vec(), vec![]);

    tokio::time::pause();
    {
        let mut driver = pin!(shared.run_handovers());
        let mut observe = pin!(async {
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(fragments.try_recv().is_err(), "empty intake is disarmed");

            let first = tokio::time::Instant::now();
            assert_eq!(
                collector.keep(pair[0].event.clone()).expect("first line"),
                Some(1)
            );
            // The driver is polled here and arms on the first line alone.
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(100)).await;
            assert_eq!(
                collector.keep(pair[1].event.clone()).expect("second line"),
                Some(2)
            );
            // And here it takes the second line's notification, at 100 ms.
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(149)).await;
            assert!(fragments.try_recv().is_err(), "nothing leaves at 249 ms");
            assert_eq!(collector.inventory(), 2);
            assert!(collector.owes_settlement());

            let fragment =
                tokio::time::timeout_at(first + Duration::from_millis(252), fragments.recv())
                    .await
                    .expect("the driver wakes at the oldest line's deadline")
                    .expect("the claim still owns the sender");
            // The timer wheel rounds a deadline up to its next millisecond.
            assert!(
                (Duration::from_millis(250)..=Duration::from_millis(251))
                    .contains(&first.elapsed())
            );
            // A paused clock would jump ahead of the writer's answer.
            tokio::time::resume();
            let Handover::Rows(rows) = fragment else {
                panic!("the pair must reach storage as rows");
            };
            assert_eq!(rows, pair);

            tokio::time::timeout(CLEANUP_WAIT, answers.recv())
                .await
                .expect("storage answers for the pair")
                .expect("the claim still owns the sender");
            assert!(!collector.owes_settlement(), "both lines are confirmed");
            assert_eq!(collector.inventory(), 0);
            assert_eq!(collector.handover_in_flight(), Some(false), "still open");
            assert_eq!(standing(held.storage.as_ref()).await, stored);

            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(fragments.try_recv().is_err(), "the pair leaves once");
            assert!(
                answers.try_recv().is_err(),
                "a quiet claim waits on nothing"
            );
            assert_eq!(collector.handover_in_flight(), Some(false), "still open");
            tokio::time::resume();
            assert_eq!(standing(held.storage.as_ref()).await, stored);
        });
        tokio::select! {
            biased;
            never = &mut driver => match never {},
            () = &mut observe => {},
        }
    }

    drop((shared, collector));
    let reopened = reopen_stored("sqlite", fixture, held).await;
    assert_eq!(reopened.leases, [lease]);
    assert_eq!(reopened.events, pair);
    assert!(reopened.gaps.is_empty());
}

#[tokio::test]
async fn retained_handover_offers_the_256th_line_and_orders_r37_before_stop() {
    use super::super::super::cancel;

    let fixture = Fixture::new("sqlite").await;
    let held = steady_authority(&fixture, "sqlite").await;
    let lease = claimed(held.storage.as_ref()).await;
    let mut collector = collector_for(&fixture, &lease);

    let (entered, writer_entered) = oneshot::channel();
    let (release_writer, wait_for_release) = std::sync::mpsc::channel::<()>();
    let storage = held.storage.clone();
    let writer = tokio::spawn(async move {
        storage
            .transaction(caller(), Lane::Entities, move |_| {
                entered
                    .send(())
                    .expect("announce the synthetic writer hold");
                wait_for_release
                    .recv_timeout(CLEANUP_WAIT)
                    .map_err(|error| {
                        StoreError::Backend(orch_core::Error::other(error.to_string()))
                    })
            })
            .await
    });
    writer_entered.await.expect("the writer is stalled");

    tokio::time::pause();
    for seq in 1..256 {
        assert_eq!(
            collector.keep(marker()).expect("number within the batch"),
            Some(seq)
        );
    }
    assert!(futures::poll!(std::pin::pin!(collector.drive_handover())).is_pending());
    assert_eq!(collector.inventory(), 255);
    assert_eq!(
        collector
            .keep(marker())
            .expect("number at the count boundary"),
        Some(256)
    );
    assert_eq!(collector.inventory(), 1);
    let shared = collector.share();
    {
        let mut receipt = pin!(shared.drive_handover());
        assert!(futures::poll!(receipt.as_mut()).is_pending());
        assert_eq!(
            collector
                .keep(marker())
                .expect("number while the receipt is out"),
            Some(257)
        );
        assert_eq!(collector.inventory(), 2);
    }
    drop(shared);

    tokio::time::resume();
    release_writer.send(()).expect("unblock the real writer");
    writer
        .await
        .expect("join the writer hold")
        .expect("writer hold completed");
    let transaction = cancel::Transaction::new(
        held.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    );
    let answer = transaction
        .apply_retained(direct_request(), Some((lease, collector.share())))
        .await
        .expect("R37 settles the outstanding fragment and its tail before release");
    assert_eq!(answer, cancel::Outcome::Cancelled);
    assert_eq!(collector.keep(marker()).expect("line after release"), None);
    drop((collector, transaction));

    // Ordered Stop drains the custody owner before closing the writer.
    let stored = reopen_stored("sqlite", fixture, held).await;
    assert!(stored.leases.is_empty());
    assert_eq!(stored.status, RunStatus::Cancelled);
    assert!(stored.events.iter().map(|entry| entry.seq).eq(1..=257));
    assert!(stored.gaps.is_empty());
}

#[tokio::test]
async fn ordered_stop_seals_the_original_collectors_pending_fragment() {
    use super::super::super::assembly::recovery_fixture;

    let root = tempfile::tempdir().expect("make the synthetic project");
    let path = root.path().join("data");
    let data = recovery_fixture::data(&path);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("open the synthetic SQLite storage");
    let lease = claimed(&storage).await;
    let retainer = super::super::super::assembly::retainer(storage.clone());
    let mut collector = retainer(&caller(), &lease, 0).expect("open the original claim");
    drop(retainer);
    let owner = storage.custody_owner().expect("get the collector's owner");

    let (entered, writer_entered) = oneshot::channel();
    let (release, writer_release) = std::sync::mpsc::channel();
    let writer = tokio::spawn({
        let storage = storage.clone();
        async move {
            storage
                .transaction(caller(), Lane::Entities, move |_| {
                    entered.send(()).expect("announce the writer gate");
                    writer_release.recv_timeout(CLEANUP_WAIT).map_err(|error| {
                        StoreError::Backend(orch_core::Error::other(error.to_string()))
                    })
                })
                .await
        }
    });
    writer_entered.await.expect("the writer reaches its gate");

    tokio::time::pause();
    assert_eq!(
        collector.keep(marker()).expect("retain a sparse line"),
        Some(1)
    );
    assert!(futures::poll!(pin!(collector.drive_handover())).is_pending());
    tokio::time::advance(Duration::from_millis(251)).await;
    assert!(futures::poll!(pin!(collector.drive_handover())).is_ready());
    assert_eq!(collector.handover_in_flight(), Some(true));
    assert!(futures::poll!(pin!(collector.drive_handover())).is_pending());
    assert_eq!(collector.keep(marker()).expect("retain the tail"), Some(2));
    // Let the carry task reach the producer. Only the explicit writer gate,
    // which is still held, prevents this admitted fragment from committing.
    let admitted_by = std::time::Instant::now() + CLEANUP_WAIT;
    while !storage.custody_fragment_admitted_for_test(&caller(), &lease) {
        assert!(
            std::time::Instant::now() < admitted_by,
            "producer admission"
        );
        tokio::task::yield_now().await;
    }
    let stopped = {
        let deadline = std::time::Instant::now() + CLEANUP_WAIT;
        let mut stopping = pin!(owner.stop(data.clone(), &[], deadline, deadline, None));
        assert!(futures::poll!(stopping.as_mut()).is_pending());
        assert!(
            matches!(collector.keep(marker()), Ok(None)),
            "the original claim must stop numbering before the drain"
        );
        assert_eq!(collector.last_sequence(), 2);
        assert_eq!(collector.handover_in_flight(), Some(true));

        tokio::time::resume();
        release.send(()).expect("release the writer gate");
        writer
            .await
            .expect("join the writer gate")
            .expect("the writer completed");
        stopping.await
    };
    assert!(
        stopped.closed && stopped.unrecorded.is_empty(),
        "{stopped:?}"
    );
    drop((collector, storage, data));

    let data = recovery_fixture::data(&path);
    SqliteStorage::recover_custody_stop_for_test(&data).expect("recover the Stop record");
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("reopen SQLite");
    let view = storage.read(caller()).await.expect("read the reopened run");
    assert_eq!(view.read_leases().await.expect("read leases"), [lease]);
    let rows = view.read_events(RUN, 0, 3).await.expect("read event rows");
    let gaps = view.read_event_gaps(RUN).await.expect("read event gaps");
    assert!(
        rows.iter().map(|row| row.seq).eq([1]),
        "the drain commits the pending row"
    );
    assert_eq!(
        gaps,
        [EventGap {
            after_seq: 1,
            dropped: 1
        }],
        "the tail is recovered exactly once"
    );
    drop(view);
    storage.close().await.expect("close the reopened storage");
}

/// Lines that the bounded collector had to drop are named exactly, before the
/// release. For SQLite the already handed-over fragment will keep its numbers
/// while the filling batch overflows.
#[tokio::test]
async fn a_cancel_names_the_lines_that_overflowed_in_one_exact_gap() {
    for kind in BACKENDS {
        let handed_over = if kind == "sqlite" { 256 } else { 0 };
        let (_, stored) = cancel_directly(kind, Release::Committed, |collector| {
            tokio::time::pause();
            for _ in 0..handed_over + 300 {
                one_line(collector);
            }
            tokio::time::resume();
        })
        .await;
        assert!(stored.leases.is_empty(), "{kind}");
        assert_eq!(
            stored.gaps,
            [EventGap {
                after_seq: handed_over,
                dropped: 44
            }],
            "{kind}"
        );
        assert!(
            stored
                .events
                .iter()
                .map(|entry| entry.seq)
                .eq((1..=handed_over).chain(handed_over + 45..=handed_over + 300)),
            "{kind}"
        );
    }
}

/// Over the port, a cut that is given up leaves a hole for the line it only
/// counted, and the next settlement names it.
#[tokio::test]
async fn a_given_up_cut_leaves_one_exact_gap_on_files() {
    let (_, stored) = cancel_directly("file", Release::Committed, |collector| {
        one_line(collector);
        let cut = collector.cut();
        one_line(collector);
        cut.give_up();
        one_line(collector);
    })
    .await;
    assert_eq!(
        stored.gaps,
        [EventGap {
            after_seq: 1,
            dropped: 1
        }]
    );
    assert!(stored.events.iter().map(|entry| entry.seq).eq([1, 3]));
}

/// A custody handle that takes every fragment and never confirms one. With
/// `lost` its wait panics, which loses the worker that waits.
struct Unconfirmed {
    high: u64,
    lost: bool,
}

#[async_trait::async_trait]
impl ClaimCustody for Unconfirmed {
    fn number(&mut self) -> Option<u64> {
        self.high += 1;
        Some(self.high)
    }

    fn submit(&mut self, _: Handover) -> std::result::Result<(), Box<Refused>> {
        Ok(())
    }

    fn seal(&mut self) -> orch_core::store::Result<()> {
        Ok(())
    }

    async fn settled(&mut self) -> orch_core::store::Result<()> {
        assert!(!self.lost, "synthetic lost finish worker");
        Err(StoreError::Backend(orch_core::Error::other(
            "synthetic settlement failure".to_owned(),
        )))
    }
}

/// A collector over such a handle, holding one line.
fn unconfirmed(lease: &Lease) -> Collector {
    unsettling(lease, false)
}

fn unsettling(lease: &Lease, lost: bool) -> Collector {
    let inventory = CustodyInventory::new(
        &caller(),
        lease,
        &CustodyBudget::default(),
        0,
        Box::new(Unconfirmed { high: 0, lost }),
    );
    let mut collector = Collector::retaining(inventory, 0);
    one_line(&mut collector);
    collector
}

async fn held_leases(storage: &dyn Storage) -> usize {
    let view = storage.read(caller()).await.unwrap();
    view.read_leases().await.unwrap().len()
}

/// Without a confirmed settlement the cancel releases nothing and keeps the
/// rows, and neither the finish nor a later replay of it releases the run.
#[tokio::test]
async fn an_unconfirmed_settlement_releases_nothing() {
    use super::super::super::{
        cancel,
        finish::owner::{Failure, Owner},
    };

    for kind in BACKENDS {
        let root = tempfile::tempdir().unwrap();
        orch_core::test_support::assert_hermetic(root.path());
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let lease = claimed(held.storage.as_ref()).await;

        let transaction = cancel::Transaction::new(
            held.authority.clone(),
            caller(),
            Arc::new(FixedClock::new()),
        );
        let collector = unconfirmed(&lease);
        let answer = transaction
            .apply_retained(
                cancel::Request {
                    task: TASK.into(),
                    revision: orch_core::store::Revision::ONE,
                    key: "synthetic-unconfirmed-cancel".into(),
                },
                Some((lease.clone(), collector.share())),
            )
            .await;
        assert!(answer.is_err(), "{kind}: the cancel reported success");
        assert_eq!(collector.inventory(), 1, "{kind}: the rows were let go");
        assert_eq!(held_leases(held.storage.as_ref()).await, 1, "{kind}");

        let owner = Owner::new_runtime(
            held.storage.clone(),
            ports.spool,
            caller(),
            lease.lineage.clone(),
        );
        let submitted = owner
            .submit_collected(bound_finish_record(&lease), unconfirmed(&lease))
            .await;
        assert_eq!(submitted, Err(Failure::Storage), "{kind}");
        owner.recover().await.unwrap();
        assert_eq!(
            held_leases(held.storage.as_ref()).await,
            1,
            "{kind}: a replay released the run without its events"
        );
        owner.shutdown().await.unwrap();
    }
}

/// A finish refused by a full queue drops its collector. A replay releases
/// nothing over a retained claim that still owes rows. Over the port it
/// releases the run with the loss the refusal recorded, so the check can fail.
///
/// The shared record says attempt 1 of a task that counts none, at a time
/// without the milliseconds that a task row requires. The replay refuses that
/// finish and the closure ends the run. A record fitted to the claim, of a run
/// whose claim the store allocated, takes the ordinary finish.
#[tokio::test]
async fn a_refused_finish_releases_no_retained_run() {
    use super::super::super::finish::owner::{Failure, Owner};

    for kind in BACKENDS {
        for (retained, fitted) in [(true, false), (false, false), (true, true), (false, true)] {
            let label = format!("{kind}, retained: {retained}, fitted: {fitted}");
            let root = tempfile::tempdir().unwrap();
            orch_core::test_support::assert_hermetic(root.path());
            std::fs::create_dir(root.path().join(".orchestry")).unwrap();
            let ports =
                crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
            let f = Fixture::new(kind).await;
            let held = steady_authority(&f, kind).await;
            let lease = if fitted {
                allocated(held.storage.as_ref()).await
            } else {
                claimed(held.storage.as_ref()).await
            };
            let collector = if retained {
                unconfirmed(&lease)
            } else {
                let mut collector = Collector::default();
                one_line(&mut collector);
                collector
            };

            let owner = Owner::new_runtime(
                held.storage.clone(),
                ports.spool,
                caller(),
                lease.lineage.clone(),
            );
            let full = owner.fill_queue().await;
            let mut record = bound_finish_record(&lease);
            if fitted {
                record.outcome.finished_at = "2026-01-01T00:00:00.000Z".into();
                let attempt = record.policy.attempt;
                held.storage
                    .transaction(caller(), Lane::Entities, move |unit| {
                        let row = unit.get(EntityKind::Task, TASK)?.expect("the claimed task");
                        let Entity::Task(mut task) = row.entity else {
                            panic!("expected task");
                        };
                        task.attempts = attempt;
                        unit.update(Entity::Task(task), row.revision)?;
                        Ok(())
                    })
                    .await
                    .expect("count the claimed attempt");
            }
            let submitted = owner.submit_collected(record, collector).await;
            assert_eq!(submitted, Err(Failure::Full), "{kind}");
            drop(full);
            owner.recover().await.unwrap();
            assert_eq!(
                held_leases(held.storage.as_ref()).await,
                usize::from(retained),
                "{label}"
            );
            if !retained {
                let view = held.storage.read(caller()).await.expect("after the replay");
                let row = view.get(EntityKind::Run, RUN).await.expect("read run");
                let Some(Entity::Run(run)) = row.map(|row| row.entity) else {
                    panic!("expected run");
                };
                let row = view.get(EntityKind::Task, TASK).await.expect("read task");
                let Some(Entity::Task(task)) = row.map(|row| row.entity) else {
                    panic!("expected task");
                };
                // Only the closure cancels a run whose record says it
                // succeeded. Its task time keeps the record's instant.
                let ended = if fitted {
                    RunStatus::Succeeded
                } else {
                    RunStatus::Cancelled
                };
                assert_eq!(run.status, ended, "{label}");
                if !fitted {
                    assert_eq!(task.updated_at, "2026-01-01T00:00:00.000Z", "{label}");
                }
            }
            owner.shutdown().await.unwrap();
        }
    }
}

/// A finish worker lost before it confirmed anything leaves the run owned: no
/// replay releases it.
#[tokio::test]
async fn a_lost_finish_worker_releases_no_retained_run() {
    use super::super::super::finish::owner::{Failure, Owner};

    for kind in BACKENDS {
        let root = tempfile::tempdir().unwrap();
        orch_core::test_support::assert_hermetic(root.path());
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let lease = claimed(held.storage.as_ref()).await;

        let owner = Owner::new_runtime(
            held.storage.clone(),
            ports.spool,
            caller(),
            lease.lineage.clone(),
        );
        let submitted = owner
            .submit_collected(bound_finish_record(&lease), unsettling(&lease, true))
            .await;
        assert_eq!(submitted, Err(Failure::Stopped), "{kind}");
        owner.recover().await.unwrap();
        assert_eq!(
            held_leases(held.storage.as_ref()).await,
            1,
            "{kind}: a replay released the run without its events"
        );
        assert!(
            owner.shutdown().await.is_err(),
            "{kind}: the lost worker went unreported"
        );
    }
}

/// A flush that has only a gap to write is fenced as one with rows is.
#[tokio::test]
async fn a_stale_flush_writes_no_gap() {
    for kind in BACKENDS {
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let lease = claimed(held.storage.as_ref()).await;
        let owner = caller();
        let mut collector = Collector::default();
        one_line(&mut collector);
        collector
            .settle(held.storage.clone(), &owner, &lease)
            .await
            .unwrap();
        // A given-up cut leaves a number with no row: the next flush has only
        // its gap.
        let cut = collector.cut();
        one_line(&mut collector);
        cut.give_up();
        let ended = lease.clone();
        held.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.release_lease(&ended.task, &ended.lineage, ended.epoch)?;
                Ok(())
            })
            .await
            .unwrap();

        let answer = collector.settle(held.storage.clone(), &owner, &lease).await;
        assert!(
            matches!(answer, Err(StoreError::StaleEpoch)),
            "{kind}: {answer:?}"
        );
        drop(collector);
        let stored = reopen_stored(kind, f, held).await;
        assert!(stored.gaps.is_empty(), "{kind}: {:?}", stored.gaps);
        assert!(
            stored.events.iter().map(|entry| entry.seq).eq([1]),
            "{kind}"
        );
    }
}

/// Told that the write has settled, and waited for before it answers.
type Answer = (oneshot::Sender<()>, oneshot::Receiver<()>);

/// Storage whose next daemon write settles and gives no answer until told.
struct Unanswered {
    inner: Arc<dyn Storage>,
    answer: std::sync::Mutex<Option<Answer>>,
}

#[async_trait::async_trait]
impl Storage for Unanswered {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let written = self
            .inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await;
        let held = self.answer.lock().unwrap().take();
        if let Some((reached, proceed)) = held {
            // The held answer has an owner of its own. A caller that drops this
            // wait keeps the receiver, so the test goes on to what was stored.
            tokio::spawn(async move {
                reached.send(()).unwrap();
                proceed.await.unwrap();
            })
            .await
            .unwrap();
        }
        written
    }
}

/// A flush whose wait is dropped after admission still moves the confirmed
/// position. A row it stored, and that later output pushes out of the bounded
/// collector, is not named as lost.
#[tokio::test]
async fn a_dropped_flush_is_not_named_as_a_loss() {
    for kind in BACKENDS {
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let lease = claimed(held.storage.as_ref()).await;
        let owner = caller();
        let (reached, admitted) = oneshot::channel();
        let (proceed, waiting) = oneshot::channel();
        let storage = Arc::new(Unanswered {
            inner: held.storage.clone(),
            answer: std::sync::Mutex::new(Some((reached, waiting))),
        });
        let mut collector = Collector::default();
        one_line(&mut collector);
        tokio::select! {
            answer = collector.settle(storage.clone(), &owner, &lease) => {
                panic!("{kind}: answered early: {answer:?}")
            }
            reached = admitted => reached.unwrap(),
        }
        for _ in 0..300 {
            one_line(&mut collector);
        }
        proceed.send(()).unwrap();
        collector.settle(storage, &owner, &lease).await.unwrap();
        drop(collector);
        let stored = reopen_stored(kind, f, held).await;
        assert_eq!(
            stored.gaps,
            [EventGap {
                after_seq: 1,
                dropped: 44
            }],
            "{kind}"
        );
        assert!(
            stored
                .events
                .iter()
                .map(|entry| entry.seq)
                .eq(std::iter::once(1).chain(46..=301)),
            "{kind}"
        );
    }
}

/// The release outlives its caller. The wait is dropped with the release
/// admitted, and the cut holds until the release has its answer.
#[tokio::test]
async fn a_dropped_cancel_wait_opens_no_intake() {
    use super::super::super::cancel;

    for kind in BACKENDS {
        let f = Fixture::new(kind).await;
        let held = steady_authority(&f, kind).await;
        let lease = claimed(held.storage.as_ref()).await;
        let mut collector = collector_for(&f, &lease);
        one_line(&mut collector);
        let transaction = Arc::new(cancel::Transaction::new(
            held.authority.clone(),
            caller(),
            Arc::new(FixedClock::new()),
        ));
        let (reached, admitted) = oneshot::channel();
        let (proceed, waiting) = std::sync::mpsc::channel();
        *transaction.admitted.lock().unwrap() = Some((reached, waiting));
        // Dropped with the task, so its receiver tells when the task has ended.
        let (hold, ended) = oneshot::channel::<()>();
        let retained = Some((lease.clone(), collector.share()));
        tokio::select! {
            answer = transaction.clone().apply_owned(hold, direct_request(), retained) => {
                panic!("{kind}: answered before the release ran: {answer:?}")
            }
            reached = admitted => reached.unwrap(),
        }
        assert_eq!(collector.keep(marker()).unwrap(), None, "{kind}");
        proceed.send(()).unwrap();
        assert!(ended.await.is_err(), "{kind}");
        assert_eq!(collector.keep(marker()).unwrap(), None, "{kind}");
        assert_eq!(collector.last_sequence(), 1, "{kind}");

        let mut record = bound_finish_record(&lease);
        assert!(
            collector
                .drain(held.storage.as_ref(), caller(), &mut record)
                .await,
            "{kind}"
        );
        assert_eq!(record.last_event_number, Some(1), "{kind}");
        assert!(record.event_gaps.is_empty(), "{kind}");
        drop(transaction);
        let stored = reopen_stored(kind, f, held).await;
        assert!(stored.leases.is_empty(), "{kind}");
        assert_eq!(stored.status, RunStatus::Cancelled, "{kind}");
        assert_eq!(
            stored.gaps,
            [EventGap {
                after_seq: 1,
                dropped: 1
            }],
            "{kind}"
        );
        assert_eq!(
            stored.events,
            [SequencedEvent {
                seq: 1,
                event: marker(),
            }],
            "{kind}"
        );
    }
}

/// R41 and R129 at a real start: two spooled finishes, the troubled one first in
/// the checked traversal and an independent good one after it, on both stores.
#[cfg(target_os = "linux")]
mod ordered_startup {
    use super::*;
    use crate::container::restart_authority::Authority;
    use crate::orchestrator::lifecycle_v2::finish::owner::Failure;
    use crate::orchestrator::lifecycle_v2::{
        assembly::recovery_fixture, finish::disposal_record_for,
    };
    use orch_core::store::finish::{ProjectTotals, RunResult};
    use orch_core::store::{leases::Lease, retries::Retry};
    use std::os::unix::fs::DirBuilderExt;
    use std::sync::Mutex;
    use tracing::instrument::WithSubscriber;

    const REPLACEMENT: &str = "agt_d2_replacement";
    const CLOSED: &str = "supervised process ended; finish requires recovery";

    #[derive(Default)]
    struct CustodyWarning {
        message: String,
        parked_finishes: Option<u64>,
        kept_runs: Option<u64>,
    }

    impl tracing::field::Visit for CustodyWarning {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.message = format!("{value:?}");
            }
        }

        fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
            match field.name() {
                "parked_finishes" => self.parked_finishes = Some(value),
                "kept_runs" => self.kept_runs = Some(value),
                _ => {}
            }
        }
    }

    struct CaptureCustody(Arc<Mutex<Vec<(String, u64)>>>);

    impl tracing::Subscriber for CaptureCustody {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            metadata.is_event() && *metadata.level() == tracing::Level::WARN
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut warning = CustodyWarning::default();
            event.record(&mut warning);
            let count = match warning.message.as_str() {
                "startup left finishes parked" => warning.parked_finishes,
                "startup recovery kept unfinished runs" => warning.kept_runs,
                _ => return,
            }
            .expect("startup custody warning reports its count");
            self.0
                .lock()
                .expect("record startup custody warning")
                .push((warning.message, count));
        }
    }

    /// What is wrong with the first record.
    #[derive(Clone, Copy, Debug)]
    enum First {
        /// The task is on another attempt: the finish is refused and the owned
        /// run is closed with the ordinary cancellation.
        AttemptMismatch,
        /// The task was assigned to another agent and the finish is refused, its
        /// retry observation being absent: the closure frees the task (D1).
        Transfer,
        /// A valid finish of a reassigned task settles as usual (V25).
        Reassigned,
        /// An earlier lineage: the record and its rows stay in custody.
        Retained,
        /// The traversal itself fails before it selects anything.
        TraversalUnavailable,
    }

    /// Records the checked traversal's selections and, at each retirement,
    /// whether the store already held the run finished and unleased.
    struct ObservedScan {
        inner: Arc<dyn FinishSpool>,
        storage: Arc<dyn Storage>,
        unavailable: bool,
        seen: Mutex<Vec<String>>,
        retired: Arc<Mutex<Vec<(String, bool)>>>,
    }

    struct ObservedFinish {
        inner: Arc<dyn spool_port::SelectedFinish>,
        storage: Arc<dyn Storage>,
        retired: Arc<Mutex<Vec<(String, bool)>>>,
    }

    #[async_trait::async_trait]
    impl spool_port::SelectedFinish for ObservedFinish {
        fn record(&self) -> &spool_port::StoredFinish {
            self.inner.record()
        }

        async fn acknowledge(&self) -> spool_port::Result<()> {
            let spool_port::StoredFinish::V2(record) = self.inner.record() else {
                panic!("the fixture publishes checked records");
            };
            let view = self
                .storage
                .read(caller())
                .await
                .expect("read at retirement");
            let finished = matches!(
                view.get(EntityKind::Run, &record.run)
                    .await
                    .expect("read run at retirement")
                    .expect("run exists")
                    .entity,
                Entity::Run(run) if !matches!(
                    run.status,
                    RunStatus::Preparing | RunStatus::Running
                )
            );
            let unleased = view
                .read_lease(&record.task)
                .await
                .expect("read lease at retirement")
                .is_none();
            drop(view);
            self.retired
                .lock()
                .expect("record retirement")
                .push((record.run.clone(), finished && unleased));
            self.inner.acknowledge().await
        }
    }

    #[async_trait::async_trait]
    impl FinishSpool for ObservedScan {
        async fn persist(&self, record: FinishRecord) -> spool_port::Result<()> {
            self.inner.persist(record).await
        }

        async fn select(&self) -> spool_port::Result<spool_port::Selection> {
            self.inner.select().await
        }

        async fn traverse(
            &self,
            cursor: &spool_port::FinishTraversal,
        ) -> spool_port::Result<spool_port::TraversalStep> {
            if self.unavailable {
                return Err(spool_port::SpoolError::Unavailable);
            }
            let mut step = self.inner.traverse(cursor).await?;
            step.entry = step.entry.take().map(|entry| {
                entry.map(|selected| {
                    let spool_port::StoredFinish::V2(record) = selected.record() else {
                        panic!("the fixture publishes checked records");
                    };
                    self.seen
                        .lock()
                        .expect("record scan order")
                        .push(record.run.clone());
                    Arc::new(ObservedFinish {
                        inner: selected,
                        storage: self.storage.clone(),
                        retired: self.retired.clone(),
                    }) as Arc<dyn spool_port::SelectedFinish>
                })
            });
            Ok(step)
        }

        async fn select_exact(
            &self,
            record: FinishRecord,
        ) -> spool_port::Result<Option<Arc<dyn spool_port::SelectedFinish>>> {
            self.inner.select_exact(record).await
        }
    }

    /// Every durable row that one finish may write.
    #[derive(Debug, PartialEq)]
    struct Rows {
        run: Record,
        task: Record,
        agent: Record,
        lease: Option<Lease>,
        retry: Option<Retry>,
        result: Option<RunResult>,
        usage: Option<orch_core::RunUsage>,
    }

    #[derive(Debug, PartialEq)]
    struct Stored {
        first: Rows,
        good: Rows,
        replacement: Option<Record>,
        totals: ProjectTotals,
        leases: Vec<Lease>,
    }

    async fn rows(view: &dyn ReadSnapshot, record: &FinishRecord) -> Rows {
        Rows {
            run: view
                .get(EntityKind::Run, &record.run)
                .await
                .expect("read run")
                .expect("run exists"),
            task: view
                .get(EntityKind::Task, &record.task)
                .await
                .expect("read task")
                .expect("task exists"),
            agent: view
                .get(EntityKind::Agent, &record.agent)
                .await
                .expect("read agent")
                .expect("agent exists"),
            lease: view.read_lease(&record.task).await.expect("read lease"),
            retry: view.read_retry(&record.task).await.expect("read retry"),
            result: view
                .read_run_result(&record.run)
                .await
                .expect("read result"),
            usage: view.read_run_usage(&record.run).await.expect("read usage"),
        }
    }

    async fn stored(storage: &dyn Storage, first: &FinishRecord, good: &FinishRecord) -> Stored {
        let view = storage.read(caller()).await.expect("open snapshot");
        Stored {
            first: rows(view.as_ref(), first).await,
            good: rows(view.as_ref(), good).await,
            replacement: view
                .get(EntityKind::Agent, REPLACEMENT)
                .await
                .expect("read replacement"),
            totals: view.read_totals().await.expect("read totals"),
            leases: view.read_leases().await.expect("read leases"),
        }
    }

    fn entities(rows: &Rows) -> (orch_domain::Run, orch_domain::Task, orch_domain::Agent) {
        let (Entity::Run(run), Entity::Task(task), Entity::Agent(agent)) = (
            rows.run.entity.clone(),
            rows.task.entity.clone(),
            rows.agent.entity.clone(),
        ) else {
            panic!("expected a run, its task and its agent");
        };
        (*run, *task, *agent)
    }

    /// The whole finish applied once: outcome, result, usage, retry, the
    /// agent's accounting and no lease.
    fn assert_settled(before: &Rows, after: &Rows, record: &FinishRecord) {
        let (_, mut task, mut agent) = entities(before);
        let (run, after_task, after_agent) = entities(after);
        assert_eq!(run.status, record.outcome.status);
        assert_eq!(run.finished_at.as_ref(), Some(&record.outcome.finished_at));
        assert_eq!(run.error, record.outcome.error);
        task.status = TaskStatus::Retrying;
        task.updated_at.clone_from(&record.outcome.finished_at);
        assert_eq!(after_task, task);
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        agent.stats.total_runs += 1;
        agent.stats.total_runtime_ms += record.policy.runtime_ms;
        agent.stats.tasks_failed += 1;
        agent.last_error =
            record
                .outcome
                .error
                .clone()
                .map(|message| orch_domain::AgentLastError {
                    message,
                    kind: orch_domain::AdapterErrorKind::Unknown.as_str().into(),
                    timestamp: record.outcome.finished_at.clone(),
                });
        assert_eq!(after_agent, agent);
        assert_eq!(after.lease, None);
        assert_eq!(
            after.retry,
            record.outcome.error.clone().map(|error| Retry {
                task: record.task.clone(),
                attempt: 2,
                due_at: 1020,
                error,
            })
        );
        assert_eq!(
            after.result,
            record.result.clone().map(|summary| RunResult { summary })
        );
        assert_eq!(after.usage, Some(record.usage.clone()));
    }

    /// The no-result closure of a refused finish: the run ends once, its lease
    /// goes and the original agent is idle.
    fn assert_closed(before: &Rows, after: &Rows, record: &FinishRecord, status: TaskStatus) {
        let (_, mut task, mut agent) = entities(before);
        let (run, after_task, after_agent) = entities(after);
        assert_eq!(run.status, RunStatus::Cancelled);
        assert_eq!(run.finished_at.as_ref(), Some(&record.outcome.finished_at));
        assert_eq!(run.error.as_deref(), Some(CLOSED));
        task.status = status;
        task.updated_at.clone_from(&record.outcome.finished_at);
        assert_eq!(after_task, task);
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        assert_eq!(after_agent, agent);
        assert_eq!(after.lease, None);
        assert_eq!(after.retry, None);
        assert_eq!(after.result, None);
        assert_eq!(after.usage, before.usage);
    }

    /// The accounting of `runs` settled finishes of the seeded record.
    fn settled_totals(runs: u64) -> ProjectTotals {
        ProjectTotals {
            runs,
            runtime_ms: 13 * runs,
            tokens_input: Some(0),
            tokens_reasoning: Some(7 * runs),
            tokens_cache_write: Some(2 * runs),
            ..ProjectTotals::default()
        }
    }

    async fn ordered(kind: &str, case: First) {
        let root = tempfile::tempdir().expect("create private project");
        orch_core::test_support::assert_hermetic(root.path());
        let data_path = root.path().join("d2-data");
        let open = async || {
            let data = recovery_fixture::reacquired(&data_path).await;
            if kind == "sqlite" {
                let (store, _) = recovery_fixture::sqlite(&data);
                let authority = Authority::begin(store.clone(), caller())
                    .await
                    .expect("establish SQLite generation");
                (authority, Some(store), data)
            } else {
                (recovery_fixture::file(&data, caller()).await, None, data)
            }
        };
        let (prior, prior_sql, prior_data) = open().await;
        let lineage = prior.session.lineage.clone();
        let mut generation = prior.session.sequence;
        let project = caller().project;
        let storage = prior.storage(&caller()).expect("seed storage");
        // The traversal is by file name, so the first record takes the lesser.
        let mut ids = [
            ("run_d2_a", "tsk_d2_a", "agt_d2_a"),
            ("run_d2_b", "tsk_d2_b", "agt_d2_b"),
        ];
        ids.sort_by_key(|(run, _, _)| finish_file_name(&project, run));
        let [(run_a, task_a, agent_a), (run_b, task_b, agent_b)] = ids;
        let mut first =
            disposal_record_for(storage.as_ref(), &project, run_a, task_a, agent_a).await;
        let mut good =
            disposal_record_for(storage.as_ref(), &project, run_b, task_b, agent_b).await;
        first.outcome.error = Some("synthetic first finish".into());
        good.outcome.error = Some("synthetic good finish".into());
        if matches!(
            case,
            First::AttemptMismatch | First::Transfer | First::Reassigned
        ) {
            storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let row = unit.get(EntityKind::Task, task_a)?.expect("first task");
                    let Entity::Task(mut task) = row.entity else {
                        panic!("expected task");
                    };
                    if matches!(case, First::AttemptMismatch) {
                        task.attempts = 2;
                    } else {
                        let mut replacement = orch_core::test_support::make_agent();
                        replacement.id = REPLACEMENT.into();
                        replacement.name = "Replacement".into();
                        replacement.status = orch_domain::AgentStatus::Idle;
                        replacement.current_task = None;
                        unit.create(Entity::Agent(Box::new(replacement)))?;
                        task.assignee = Some(REPLACEMENT.into());
                        task.title = "edited while the run held it".into();
                    }
                    unit.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })
                .await
                .expect("commit the task edit");
        }
        if matches!(case, First::Transfer) {
            first.policy.retry = None;
        }
        if matches!(case, First::Retained) {
            first.lineage = "synthetic-earlier-lineage".into();
        }
        let before = stored(storage.as_ref(), &first, &good).await;
        for (record, rows) in [(&first, &before.first), (&good, &before.good)] {
            let lease = rows.lease.as_ref().expect("each run starts leased");
            assert_eq!(
                (&lease.run, &lease.task, &lease.agent, lease.epoch),
                (&record.run, &record.task, &record.agent, record.epoch)
            );
            assert_eq!(entities(rows).0.status, RunStatus::Running);
        }
        assert_eq!(before.totals, ProjectTotals::default());

        let spool_root = root.path().join("d2-spool");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&spool_root)
            .expect("create private spool root");
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(&spool_root).await;
        // Published in reverse: the checked traversal picks by name.
        ports
            .spool
            .persist(good.clone())
            .await
            .expect("publish good");
        ports
            .spool
            .persist(first.clone())
            .await
            .expect("publish first");
        let mut cursor = spool_port::FinishTraversal::default();
        for record in [&first, &good] {
            let step = ports
                .spool
                .traverse(&cursor)
                .await
                .expect("inspect scan order");
            let selected = step
                .entry
                .expect("expected a finish")
                .expect("finish passed checks");
            assert!(matches!(
                selected.record(),
                spool_port::StoredFinish::V2(actual) if actual.as_ref() == record
            ));
            cursor = step.cursor;
        }
        drop(cursor);
        let files = [&first, &good].map(|record| {
            spool_root
                .join("finish-data/spool/finish")
                .join(finish_file_name(&record.project, &record.run))
        });
        let published = files
            .clone()
            .map(|file| std::fs::read(file).expect("read published finish"));
        if let Some(store) = prior_sql {
            store.close().await.expect("join seed SQLite worker");
        }
        drop((storage, prior, prior_data, ports));

        // A failed traversal recovers nothing, so its case needs one start more
        // to show that the recovery is not repeated.
        let recovering = if matches!(case, First::TraversalUnavailable) {
            2
        } else {
            1
        };
        let mut recovered: Option<Stored> = None;
        for start in 1..=recovering + 1 {
            let (authority, sqlite, data) = open().await;
            let authority = Arc::new(authority);
            assert_eq!(authority.session.previous, Some(generation));
            assert_eq!(authority.session.lineage, lineage);
            assert!(authority.session.sequence > generation);
            generation = authority.session.sequence;
            let storage = authority.storage(&caller()).expect("startup storage");
            let ports =
                crate::container::diagnostic_fixture::native_runtime_ports(&spool_root).await;
            let retired = Arc::new(Mutex::new(Vec::new()));
            let scan = Arc::new(ObservedScan {
                inner: ports.spool.clone(),
                storage: storage.clone(),
                unavailable: start < recovering,
                seen: Default::default(),
                retired: retired.clone(),
            });
            let fixture = Fixture::new("memory").await;
            let deps = cascade_dependencies(&fixture, fixture.root.path()).await;
            let observed = Arc::new(Mutex::new(None));
            let capture = observed.clone();
            let probe = BoundProbe::installing(
                |_, spool| spool,
                move |rt| {
                    *capture.lock().expect("capture startup owner") = Some(rt.finish.clone());
                },
            );
            let warnings = Arc::new(Mutex::new(Vec::new()));
            let result = BOUND_TEST
                .scope(
                    probe,
                    Box::pin(Runtime::new_bound_r41(deps, scan.clone(), authority)),
                )
                .with_subscriber(CaptureCustody(warnings.clone()))
                .await;
            let owner = observed
                .lock()
                .expect("read startup owner")
                .take()
                .expect("startup constructed an owner");
            let report = owner.joined_report().await;
            let seen = scan.seen.lock().expect("read selections").clone();
            let retired = retired.lock().expect("read retirements").clone();
            let after = stored(storage.as_ref(), &first, &good).await;
            let label = format!("{kind} {case:?} start {start}");

            // Both diagnostics carry counts only. The exact remaining lease and
            // spool bytes below identify the single run behind those counts.
            let expected_warnings = if matches!(case, First::Retained) {
                vec![
                    ("startup left finishes parked".to_owned(), 1),
                    ("startup recovery kept unfinished runs".to_owned(), 1),
                ]
            } else {
                vec![]
            };
            assert_eq!(
                *warnings.lock().expect("read startup custody warnings"),
                expected_warnings,
                "{label}"
            );

            assert_eq!(report.unspooled, 0, "{label}");
            assert_eq!(report.held_acknowledgements, 0, "{label}");
            if start < recovering {
                assert!(
                    matches!(
                        &result,
                        Err(Error::Finish {
                            failure: Failure::Spool(spool_port::SpoolError::Unavailable),
                            primary: None
                        })
                    ),
                    "{label}"
                );
                assert_eq!(after, before, "{label}");
                assert_eq!((seen.len(), retired.len(), report.removed), (0, 0, 0));
                assert!(report.recovery_required, "{label}");
                assert_eq!(
                    report.last_error,
                    Some(Failure::Spool(spool_port::SpoolError::Unavailable)),
                    "{label}"
                );
            } else {
                assert!(result.is_ok(), "{label}");
                assert_eq!(report.last_error, None, "{label}");
                let kept = usize::from(matches!(case, First::Retained));
                assert_eq!(report.recovery_required, kept == 1, "{label}");
                assert_eq!(report.kept_runs, kept, "{label}");
                assert_eq!(report.pending, kept, "{label}");
                let (expected_seen, expected_retired) = if start == recovering {
                    let gone = if kept == 1 {
                        vec![good.run.clone()]
                    } else {
                        vec![first.run.clone(), good.run.clone()]
                    };
                    (vec![first.run.clone(), good.run.clone()], gone)
                } else if kept == 1 {
                    (vec![first.run.clone()], vec![])
                } else {
                    (vec![], vec![])
                };
                assert_eq!(seen, expected_seen, "{label}");
                assert_eq!(report.removed, expected_retired.len(), "{label}");
                // Each entry was retired only after its rows had committed.
                assert_eq!(
                    retired,
                    expected_retired
                        .into_iter()
                        .map(|run| (run, true))
                        .collect::<Vec<_>>(),
                    "{label}"
                );
            }

            if let Some(recovered) = &recovered {
                // No second effect and no revision churn.
                assert_eq!(&after, recovered, "{label}");
            } else if start == recovering {
                match case {
                    First::AttemptMismatch => {
                        assert_closed(&before.first, &after.first, &first, TaskStatus::Cancelled);
                    }
                    First::Transfer => {
                        assert_closed(&before.first, &after.first, &first, TaskStatus::Todo);
                    }
                    First::Reassigned | First::TraversalUnavailable => {
                        assert_settled(&before.first, &after.first, &first);
                    }
                    First::Retained => assert_eq!(after.first, before.first, "{label}"),
                }
                assert_settled(&before.good, &after.good, &good);
                assert_eq!(after.replacement, before.replacement, "{label}");
                let settled = if matches!(case, First::Reassigned | First::TraversalUnavailable) {
                    2
                } else {
                    1
                };
                assert_eq!(after.totals, settled_totals(settled), "{label}");
                let leases: Vec<_> = after.first.lease.iter().cloned().collect();
                assert_eq!(after.leases, leases, "{label}");
            }

            // Custody: a kept entry has its published bytes, a retired one is gone.
            for (index, file) in files.iter().enumerate() {
                let keeps = start < recovering || (index == 0 && matches!(case, First::Retained));
                if keeps {
                    assert_eq!(
                        std::fs::read(file).expect("read kept finish"),
                        published[index],
                        "{label}"
                    );
                } else {
                    assert!(!file.exists(), "{label}");
                }
            }
            if start >= recovering && recovered.is_none() {
                recovered = Some(after);
            }

            match result {
                Ok(runtime) => {
                    let stopped = runtime.shutdown().await;
                    assert_eq!(stopped.failed, 0, "{label}");
                }
                Err(_) => {
                    owner.shutdown().await.expect("join failed startup owner");
                }
            }
            if let Some(store) = sqlite {
                store.close().await.expect("join startup SQLite worker");
            }
            drop((owner, storage, scan, ports, fixture, data));
        }
    }

    #[tokio::test]
    async fn d2_file_attempt_mismatch() {
        Box::pin(ordered("file", First::AttemptMismatch)).await;
    }

    #[tokio::test]
    async fn d2_sqlite_attempt_mismatch() {
        Box::pin(ordered("sqlite", First::AttemptMismatch)).await;
    }

    #[tokio::test]
    async fn d2_file_proven_transfer() {
        Box::pin(ordered("file", First::Transfer)).await;
    }

    #[tokio::test]
    async fn d2_sqlite_proven_transfer() {
        Box::pin(ordered("sqlite", First::Transfer)).await;
    }

    #[tokio::test]
    async fn d2_file_reassigned_finish() {
        Box::pin(ordered("file", First::Reassigned)).await;
    }

    #[tokio::test]
    async fn d2_sqlite_reassigned_finish() {
        Box::pin(ordered("sqlite", First::Reassigned)).await;
    }

    #[tokio::test]
    async fn d2_file_retained_earlier_lineage() {
        Box::pin(ordered("file", First::Retained)).await;
    }

    #[tokio::test]
    async fn d2_sqlite_retained_earlier_lineage() {
        Box::pin(ordered("sqlite", First::Retained)).await;
    }

    #[tokio::test]
    async fn d2_file_global_traversal_failure() {
        Box::pin(ordered("file", First::TraversalUnavailable)).await;
    }

    #[tokio::test]
    async fn d2_sqlite_global_traversal_failure() {
        Box::pin(ordered("sqlite", First::TraversalUnavailable)).await;
    }
}
