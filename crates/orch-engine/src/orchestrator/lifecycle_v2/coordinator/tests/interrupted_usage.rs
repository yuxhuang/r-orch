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
//! A scenario failure is reported before shutdown. Cleanup independently
//! checks the coordinator, the original child's reap proof, admission idle
//! and (for SQLite) the storage worker join.

use super::*;
use std::future::Future;
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;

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
        Interrupt::Cancel | Interrupt::LateCancel(_) => Some(steady_authority(&f, kind).await),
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
        agent.config.model = Some(REQUESTED.into());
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
        let probe = Arc::new(BoundProbe::default());
        probe.controls.lock().unwrap().insert(
            TASK.into(),
            Box::new(move |control| {
                *control.seams.original_proof.lock().unwrap() = Some(proof_tx);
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
        if matches!(interrupt, Interrupt::Stop | Interrupt::Cancel) {
            within("the child's report", STAGE_WAIT, async {
                while !runtime.live_events(TASK, RUN).iter().any(is_up) {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await?;
        }
        if interrupt == Interrupt::Stop && !runtime.cancel(TASK).await {
            return Err("the run refused its cancel".into());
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
        if let Some(held) = &held {
            cancel_claimed(runtime, held).await?;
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
            Ok(Outcome::Cancelled) => {
                matches!(interrupt, Interrupt::Cancel | Interrupt::LateCancel(_))
            }
            Ok(Outcome::Finished(Disposition::Committed)) => {
                !matches!(interrupt, Interrupt::Cancel | Interrupt::LateCancel(_))
            }
            _ => false,
        };
        if !finished {
            return Err(format!("the finish was not committed: {completion:?}"));
        }
        let report = owned_within(kind, "drain", STAGE_WAIT, runtime.drain(), &mut retain).await?;
        if (report.completed, report.failed) != (1, 0) {
            return Err(format!("unexpected drain report: {report:?}"));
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
        Ok((settled, replayed))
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
    let (settled, replayed) = primary.unwrap_or_else(|error| panic!("{kind}: {error}"));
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

/// The task's R37 cancel, under the gate the coordinator's own transitions
/// take.
async fn cancel_claimed(runtime: &Runtime, held: &SteadyAuthority) -> Check<()> {
    let _gate = within("cancel gate", STAGE_WAIT, runtime.admit_transition())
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
    let transaction = super::super::super::cancel::Transaction::new(
        held.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    );
    let answer = checked(
        "cancel transaction",
        STORAGE_WAIT,
        transaction.apply(super::super::super::cancel::Request {
            task: TASK.into(),
            revision: task.revision,
            key: "synthetic-interrupted-cancel".into(),
        }),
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

        // A cancel is asked only after the report was seen live, and its run
        // no longer holds the lease that storing events takes.
        assert!(
            interrupt == Interrupt::Cancel || settled.events.iter().any(is_up),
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
            Interrupt::Stop | Interrupt::Cancel | Interrupt::LateCancel(_) => {
                (RunStatus::Cancelled, None)
            }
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
