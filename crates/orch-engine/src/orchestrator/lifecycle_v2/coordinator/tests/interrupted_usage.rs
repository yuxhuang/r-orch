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
const RUN: &str = "run_0000001";
const KEY: &str = "synthetic-interrupted-usage";
const REQUESTED: &str = "synthetic-requested-model";
const REPORTED: &str = "synthetic-reported-model";
const BACKENDS: [&str; 2] = ["file", "sqlite"];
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
struct Landed {
    status: RunStatus,
    error: Option<String>,
    usage: Option<orch_core::RunUsage>,
    totals: orch_core::store::finish::ProjectTotals,
    second_run: bool,
    leases: usize,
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

async fn read(f: &Fixture) -> Check<Landed> {
    fn stored<T>(stage: &str, result: std::result::Result<T, StoreError>) -> Check<T> {
        result.map_err(|_| format!("{stage} failed"))
    }

    let view = stored("open usage snapshot", f.storage.read(caller()).await)?;
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = stored("read run", view.get(EntityKind::Run, RUN).await)?
    else {
        return Err("the run was not stored".into());
    };
    Ok(Landed {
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
    })
}

/// One dispatched run whose synthetic Pi child prints `report`, then fails.
/// Returns what was durable when the run settled and after the same dispatch
/// key was replayed.
async fn failed_after(
    kind: &str,
    report: &str,
) -> (Landed, Landed, orch_core::process::ExitOutcome) {
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let bin = root.path().join("bin");
    std::fs::create_dir(&bin).unwrap();
    let pi = bin.join("pi");
    std::fs::write(
        &pi,
        format!("#!/bin/sh\n{report}\nprintf '%s\\n' 'synthetic interrupted stream' >&2\nexit 1\n"),
    )
    .unwrap();
    std::fs::set_permissions(&pi, std::fs::Permissions::from_mode(0o700)).unwrap();
    let env: indexmap::IndexMap<String, String> = [("PATH".to_owned(), sealed_path(&bin))].into();
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let f = Fixture::new(kind).await;
    let seed = f.storage.transaction(caller(), Lane::Entities, move |u| {
        let mut task = orch_core::test_support::make_task();
        task.id = TASK.into();
        task.status = TaskStatus::Todo;
        task.assignee = None;
        task.attempts = 0;
        task.max_attempts = 1;
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
        u.create(Entity::Task(Box::new(task)))?;
        let mut agent = orch_core::test_support::make_agent();
        agent.id = AGENT.into();
        agent.adapter = "pi".into();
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
            read(&f),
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
            read(&f),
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
    (
        settled,
        replayed,
        proof.expect("cleanup checked original child proof"),
    )
}

fn counters(usage: &orch_core::RunUsage) -> [Option<i64>; 5] {
    [
        usage.tokens_input,
        usage.tokens_output,
        usage.tokens_reasoning,
        usage.tokens_cache_read,
        usage.tokens_cache_write,
    ]
}

fn charged(totals: &orch_core::store::finish::ProjectTotals) -> [Option<u64>; 5] {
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
        let (settled, replayed, exit) = failed_after(kind, PARTIAL).await;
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
        let (settled, replayed, exit) = failed_after(kind, SILENT).await;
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
