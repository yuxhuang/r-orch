//! What a run durably keeps when its Pi child reports part of its usage and
//! then fails (spec R86 and R87, issue 123).
//!
//! The real native coordinator supervises a real child on the file and the
//! SQLite stores. The child is a synthetic Pi executable written into the
//! test's own directory: it emits one `message_end` record and exits with an
//! error. No finish is built by hand and no real agent CLI runs. The evidence
//! is `read_run_usage`, `read_totals` and the leases after the coordinator's
//! own finish, and again after the same dispatch key is replayed.
//!
//! A scenario failure is reported before shutdown. Cleanup independently
//! checks the coordinator, the original child's reap proof, admission idle
//! and (for SQLite) the storage worker join.

use super::*;
use std::future::Future;
use std::os::unix::fs::PermissionsExt;
use std::pin::pin;
use std::time::Duration;

const TASK: &str = "tsk_usage001";
const AGENT: &str = "agent";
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
    run_with_attempts(kind, adapter, command, body, 1).await
}

async fn run_with_attempts(
    kind: &str,
    adapter: &str,
    command: &str,
    body: &str,
    max_attempts: u32,
) -> Seen {
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let child = bin.join(command);
    std::fs::write(&child, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o700)).unwrap();
    let env: indexmap::IndexMap<String, String> = [("PATH".to_owned(), sealed_path(&bin))].into();
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let f = Fixture::new(kind).await;
    let adapter = adapter.to_owned();
    let seed = f.storage.transaction(caller(), Lane::Entities, move |u| {
        let mut task = orch_core::test_support::make_task();
        task.id = TASK.into();
        task.status = TaskStatus::Todo;
        task.assignee = None;
        task.attempts = 0;
        task.max_attempts = max_attempts;
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
        u.create(Entity::Task(Box::new(task)))?;
        let mut agent = orch_core::test_support::make_agent();
        agent.id = AGENT.into();
        agent.adapter = adapter;
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        agent.config.model = Some(REQUESTED.into());
        agent.config.env = Some(env);
        // Explicit limits: a run that never ends is stopped by the limit
        // and not by the wait that watches it.
        agent.config.stall_timeout_ms = Some(15_000);
        agent.config.timeout_ms = Some(20_000);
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
    let mut retain = || {
        eprintln!("{kind}: process and storage fixtures retained after an unjoined operation");
        if let Some(seal) = seal.take() {
            seal.expect_retention();
            drop(seal);
        }
    };
    let (proof_tx, mut proof_rx) = oneshot::channel();
    let runtime = lineage.and_then(|lineage| {
        let mut runtime = Runtime::new(
            Dependencies {
                normal: None,
                inbound: None,
                storage: f.storage.clone(),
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
            },
            ports.spool,
            lineage,
        )
        .map_err(|_| "construct coordinator failed".to_owned())?;
        let probe = Arc::new(BoundProbe::default());
        probe.controls.lock().unwrap().insert(
            TASK.into(),
            Box::new(move |control| {
                *control.seams.original_proof.lock().unwrap() = Some(proof_tx);
            }),
        );
        runtime.bound_test = Some(probe);
        Ok(runtime)
    });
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
        // The coordinator owns the worker. Timing out this receiver leaves
        // the worker registered for checked shutdown.
        let completion = checked("run completion", COMPLETION_WAIT, job.wait()).await?;
        if !matches!(
            completion.as_ref(),
            Ok(Outcome::Finished(Disposition::Committed))
        ) {
            return Err("the finish was not committed".into());
        }
        let report = owned_within(kind, "drain", STAGE_WAIT, runtime.drain(), &mut retain).await?;
        if (report.completed, report.failed) != (1, 0) {
            return Err(format!("unexpected drain report: {report:?}"));
        }
        let settled = owned_within(
            kind,
            "settled storage readback",
            STORAGE_WAIT,
            read(f.storage.as_ref()),
            &mut retain,
        )
        .await??;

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
            read(f.storage.as_ref()),
            &mut retain,
        )
        .await??;
        Ok((settled, replayed))
    }
    .await;

    if let Err(error) = &primary {
        eprintln!("{kind}: primary failure: {error}");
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
    let reopened = reopened(kind, f)
        .await
        .unwrap_or_else(|error| panic!("{kind}: {error}"));
    Seen {
        settled,
        replayed,
        reopened,
        exit: proof.expect("cleanup checked original child proof"),
    }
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
    assert_reported_terminal_outcomes("file").await;
}

#[tokio::test]
async fn reported_terminal_outcomes_sqlite() {
    assert_reported_terminal_outcomes("sqlite").await;
}

async fn assert_reported_terminal_outcomes(backend: &str) {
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
        model: Option<String>,
        input: Option<i64>,
    }

    for line in include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/adapters/terminal-outcomes.jsonl"
    ))
    .lines()
    {
        let case: Case = serde_json::from_str(line).unwrap();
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
        let body = format!(
            "{script}printf '%s\\n' 'synthetic interrupted stream' >&2\nexit {}",
            case.exit_code
        );
        let Seen {
            settled,
            replayed,
            exit,
            ..
        } = run_with_attempts(backend, &case.adapter, command, &body, 2).await;
        let label = format!("{backend}: {}", case.name);
        let status = if case.failed {
            RunStatus::Failed
        } else {
            RunStatus::Succeeded
        };
        assert_eq!(exit.code, Some(case.exit_code), "{label}");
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
        let usage = settled.usage.unwrap();
        assert_eq!(
            usage.model.as_deref(),
            case.model.as_deref().or(Some(REQUESTED)),
            "{label}"
        );
        assert_eq!(usage.tokens_input, case.input, "{label}");
    }
}
