//! The usage a run records when it fails or is cancelled before its spawn
//! (spec R86 and R87, issue 123).
//!
//! No adapter event exists on these paths, so the finish carries only what the
//! agent requested: its model. Every counter and the CLI version stay unknown,
//! never zero, and the requested model is stored even though nothing reported
//! one. Each case runs the worker's own `settle_failed_start` over the real
//! finish owner, spool and storage, on both durable backends, and reads the
//! result back through `read_run_usage` and `read_totals`. The SQLite failure
//! and cancellation cases also read it from the database opened anew.

use super::elapsed_stop::{dependencies_for, seed_requesting, unbound_claim};
use super::*;

/// Neither a real model name nor a real CLI.
pub(super) const REQUESTED: &str = "synthetic-requested-model";
const RUN: &str = "run_0000001";
const BACKENDS: [&str; 2] = ["file", "sqlite"];

/// One start that failed before its spawn and what became durable.
struct Landed {
    result: Result<Outcome>,
    status: Option<RunStatus>,
    usage: Option<orch_core::RunUsage>,
    totals: orch_core::store::finish::ProjectTotals,
    leases: usize,
    pending_intents: usize,
}

/// What the run left in storage, read from one snapshot.
#[derive(Debug, PartialEq)]
struct Durable {
    status: Option<RunStatus>,
    finished_at: Option<String>,
    usage: Option<orch_core::RunUsage>,
    totals: orch_core::store::finish::ProjectTotals,
    leases: usize,
    pending_intents: usize,
}

async fn read_back(storage: &dyn Storage) -> Durable {
    let view = storage.read(caller()).await.unwrap();
    let (status, finished_at) = match view.get(EntityKind::Run, RUN).await.unwrap() {
        Some(Record {
            entity: Entity::Run(run),
            ..
        }) => (Some(run.status), run.finished_at.clone()),
        _ => (None, None),
    };
    Durable {
        status,
        finished_at,
        usage: view.read_run_usage(RUN).await.unwrap(),
        totals: view.read_totals().await.unwrap(),
        leases: view.read_leases().await.unwrap().len(),
        pending_intents: view.read_pending_intents(0, 16).await.unwrap().len(),
    }
}

/// The agent's requested model with no counter and no version known.
pub(super) fn requested_only() -> orch_core::RunUsage {
    orch_core::RunUsage {
        model: Some(REQUESTED.into()),
        ..Default::default()
    }
}

/// Fail (or cancel) one claimed start before its spawn, unbound, through the
/// worker's own settlement over `kind`'s real storage.
async fn settle_before_spawn(
    kind: &str,
    model: Option<&'static str>,
    cause: fn() -> StartError,
) -> Landed {
    let f = Fixture::new(kind).await;
    let (result, durable) = settle_on(&f, model, cause).await;
    if let Some(sql) = f.sqlite.as_ref() {
        sql.close().await.unwrap();
    }
    Landed {
        result,
        status: durable.status,
        usage: durable.usage,
        totals: durable.totals,
        leases: durable.leases,
        pending_intents: durable.pending_intents,
    }
}

/// The same settlement over a fixture the caller keeps. The runtime and every
/// storage handle it held are gone when this returns.
async fn settle_on(
    f: &Fixture,
    model: Option<&'static str>,
    cause: fn() -> StartError,
) -> (Result<Outcome>, Durable) {
    seed_requesting(f, model).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let deps = dependencies_for(f, root.path()).await;
    let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(f).await;
    let prepared = unbound_claim(f).await;
    let runtime = Runtime::new(deps, spool, prepared.lease.lineage.clone()).unwrap();
    let Entity::Task(task) = &prepared.task.entity else {
        panic!("not a task")
    };
    let Entity::Agent(agent) = &prepared.agent.entity else {
        panic!("not an agent")
    };
    let failure = Box::new(start::ClaimFailure {
        claim: start::ClaimedStart {
            caller: caller(),
            task: prepared.task.clone(),
            agent_revision: prepared.agent.revision,
            run: prepared.run.clone(),
            lease: prepared.lease.clone(),
            intent: prepared.intent.clone(),
            process: None,
        },
        phase: StartPhase::Preparing,
        cause: Box::new(cause()),
        cleanup: None,
        delivery_cleanup: None,
        cleanup_outcome: None,
    });
    let result = settle_failed_start(
        &runtime.deps,
        &runtime.finish,
        &runtime.serial,
        &Control::new(),
        None,
        task,
        agent,
        Instant::now(),
        failure,
    )
    .await;
    (result, read_back(f.storage.as_ref()).await)
}

fn refused() -> StartError {
    StartError::Process(orch_core::Error::other("synthetic pre-spawn refusal"))
}

/// Totals no run charged: one run counted, no counter touched.
fn assert_no_tokens_charged(totals: &orch_core::store::finish::ProjectTotals, backend: &str) {
    assert_eq!(totals.runs, 1, "{backend}: the run is counted once");
    for (name, total) in [
        ("input", totals.tokens_input),
        ("output", totals.tokens_output),
        ("reasoning", totals.tokens_reasoning),
        ("cache read", totals.tokens_cache_read),
        ("cache write", totals.tokens_cache_write),
    ] {
        assert_eq!(
            total, None,
            "{backend}: a {name} total appeared from a run that never spawned"
        );
    }
}

#[tokio::test]
async fn a_failure_before_the_spawn_records_the_requested_model_and_no_counter() {
    for backend in BACKENDS {
        let landed = settle_before_spawn(backend, Some(REQUESTED), refused).await;
        // The failed run is settled, so the start is the worker's outcome.
        assert!(
            matches!(
                &landed.result,
                Ok(Outcome::Finished(Disposition::Committed))
            ),
            "{backend}: {:?}",
            landed.result
        );
        assert_eq!(landed.status, Some(RunStatus::Failed), "{backend}");
        assert_eq!(landed.leases, 0, "{backend}: the claim is released");
        assert_eq!(
            landed.pending_intents, 0,
            "{backend}: the settled run keeps no pending start intent"
        );
        // Requested, not reported: nothing ran to report a model or a version.
        assert_eq!(landed.usage, Some(requested_only()), "{backend}");
        assert_no_tokens_charged(&landed.totals, backend);
    }
}

#[tokio::test]
async fn a_cancellation_before_the_spawn_records_the_requested_model_and_no_counter() {
    for backend in BACKENDS {
        let landed = settle_before_spawn(backend, Some(REQUESTED), || StartError::Cancelled).await;
        assert!(
            matches!(&landed.result, Ok(Outcome::Cancelled)),
            "{backend}: {:?}",
            landed.result
        );
        assert_eq!(landed.status, Some(RunStatus::Cancelled), "{backend}");
        assert_eq!(landed.leases, 0, "{backend}: the claim is released");
        assert_eq!(
            landed.pending_intents, 0,
            "{backend}: the settled run keeps no pending start intent"
        );
        assert_eq!(landed.usage, Some(requested_only()), "{backend}");
        assert_no_tokens_charged(&landed.totals, backend);
    }
}

/// An agent that requests no model has none to record: unknown, not an empty
/// name, and no counter becomes zero because the run never started.
#[tokio::test]
async fn an_unrequested_model_stays_unknown_beside_unknown_counters() {
    for backend in BACKENDS {
        for cause in [refused as fn() -> StartError, || StartError::Cancelled] {
            let landed = settle_before_spawn(backend, None, cause).await;
            assert_eq!(
                landed.usage.clone().unwrap_or_default(),
                orch_core::RunUsage::default(),
                "{backend}"
            );
            assert_no_tokens_charged(&landed.totals, backend);
        }
    }
}

/// The seeded model is metadata only: it is not a second charge for a run
/// that a later report of its usage would count. A run's usage is filled once
/// and a replay of the identical finish changes neither it nor the totals.
#[tokio::test]
async fn replaying_the_pre_spawn_finish_adds_no_second_charge() {
    for backend in BACKENDS {
        let f = Fixture::new(backend).await;
        seed_requesting(&f, Some(REQUESTED)).await;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let deps = dependencies_for(&f, root.path()).await;
        let prepared = unbound_claim(&f).await;
        let (task, agent) = (prepared.task.entity.clone(), prepared.agent.entity.clone());
        let (Entity::Task(task), Entity::Agent(agent)) = (task, agent) else {
            panic!("not a task and an agent")
        };
        let record = finish_record(
            &deps,
            &task,
            &agent,
            &prepared.lease,
            Terminal {
                status: RunStatus::Failed,
                error: Some("synthetic pre-spawn refusal".into()),
                result: None,
                usage: requested_usage(&agent),
                runtime_ms: 0,
                now_ms: deps.clock.now_ms(),
                error_kind: None,
                tokens: None,
            },
            None,
        )
        .unwrap();
        assert_eq!(record.usage, requested_only(), "{backend}");
        let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&f).await;
        let runtime = Runtime::new(deps, spool, prepared.lease.lineage.clone()).unwrap();
        let mut seen = vec![];
        for _ in 0..2 {
            runtime.finish.submit(record.clone()).await.unwrap();
            let view = f.storage.read(caller()).await.unwrap();
            seen.push((
                view.read_run_usage(RUN).await.unwrap(),
                view.read_totals().await.unwrap(),
            ));
        }
        assert_eq!(seen[0].0, Some(requested_only()), "{backend}");
        assert_eq!(seen[0], seen[1], "{backend}: the replay changed a record");
        assert_eq!(seen[1].1.runs, 1, "{backend}");
        assert_eq!(seen[1].1.tokens_input, None, "{backend}");
        if let Some(sql) = f.sqlite.as_ref() {
            sql.close().await.unwrap();
        }
    }
}

fn assert_failed_uncharged(seen: &Durable, usage: &orch_core::RunUsage, at: &str) {
    assert_ended_uncharged(seen, RunStatus::Failed, usage, at);
}

/// A run that ended before its spawn as `status`, finished, with its lease
/// released, its usage record present and no token charged.
fn assert_ended_uncharged(
    seen: &Durable,
    status: RunStatus,
    usage: &orch_core::RunUsage,
    at: &str,
) {
    assert_eq!(seen.status, Some(status), "{at}");
    assert!(seen.finished_at.is_some(), "{at}: no finish time");
    assert_eq!(seen.leases, 0, "{at}: the claim is released");
    assert_eq!(
        seen.pending_intents, 0,
        "{at}: a start intent stays pending"
    );
    // Present, not merely empty: a missing record is not an unknown one.
    assert_eq!(seen.usage.as_ref(), Some(usage), "{at}");
    assert_no_tokens_charged(&seen.totals, at);
}

#[tokio::test]
async fn sqlite_prespawn_failure_preserves_model_and_unknown_version_after_reopen() {
    for (model, usage) in [
        (None, orch_core::RunUsage::default()),
        (Some(REQUESTED), requested_only()),
    ] {
        let f = Fixture::new("sqlite").await;
        let (result, settled) = settle_on(&f, model, refused).await;
        assert!(
            matches!(&result, Ok(Outcome::Finished(Disposition::Committed))),
            "{model:?}: {result:?}"
        );
        assert_failed_uncharged(&settled, &usage, &format!("{model:?} before close"));

        f.sqlite.as_ref().unwrap().close().await.unwrap();
        let reopened = reopen_fixture("sqlite", f).unwrap();
        let after = read_back(reopened.storage.as_ref()).await;
        assert_failed_uncharged(&after, &usage, &format!("{model:?} after reopen"));
        assert_eq!(after, settled, "{model:?}: reopening changed a record");
        reopened.sqlite.as_ref().unwrap().close().await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_prespawn_cancellation_preserves_model_and_unknown_version_after_reopen() {
    for (model, usage) in [
        (None, orch_core::RunUsage::default()),
        (Some(REQUESTED), requested_only()),
    ] {
        let f = Fixture::new("sqlite").await;
        let (result, settled) = settle_on(&f, model, || StartError::Cancelled).await;
        assert!(
            matches!(&result, Ok(Outcome::Cancelled)),
            "{model:?}: {result:?}"
        );
        let at = format!("{model:?} before close");
        assert_ended_uncharged(&settled, RunStatus::Cancelled, &usage, &at);

        f.sqlite.as_ref().unwrap().close().await.unwrap();
        let reopened = reopen_fixture("sqlite", f).unwrap();
        let after = read_back(reopened.storage.as_ref()).await;
        let at = format!("{model:?} after reopen");
        assert_ended_uncharged(&after, RunStatus::Cancelled, &usage, &at);
        assert_eq!(after, settled, "{model:?}: reopening changed a record");
        reopened.sqlite.as_ref().unwrap().close().await.unwrap();
    }
}

/// How the finish owner fails to settle a failed start's run.
#[derive(Clone, Copy, Debug)]
enum Unsettled {
    /// Every finish permit is held: the finish is refused and the record kept.
    Full,
    /// The owner is of another generation than the claim: R36 keeps the
    /// record, and nothing is written.
    Kept,
    /// The agent no longer names the task: only the R41 closure applies.
    Closed,
}

/// Fail one claimed start before its spawn, unbound, over the SQLite
/// storage, with the finish owner answering `how`. The worker's result, what
/// became durable and the owner's own report.
async fn settle_unsettled(
    how: Unsettled,
) -> (
    Result<Outcome>,
    Durable,
    crate::orchestrator::lifecycle_v2::finish::owner::Report,
) {
    let f = Fixture::new("sqlite").await;
    seed_requesting(&f, Some(REQUESTED)).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let deps = dependencies_for(&f, root.path()).await;
    let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&f).await;
    let prepared = unbound_claim(&f).await;
    let lineage = match how {
        Unsettled::Full | Unsettled::Closed => prepared.lease.lineage.clone(),
        Unsettled::Kept => "synthetic-another-generation".to_owned(),
    };
    if matches!(how, Unsettled::Closed) {
        let agent = prepared.lease.agent.clone();
        f.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Agent, &agent)?.expect("claimed agent");
                let Entity::Agent(mut agent) = row.entity else {
                    panic!("not an agent")
                };
                agent.current_task = Some("tsk_synthetic_elsewhere".into());
                unit.update(Entity::Agent(agent), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    let runtime = Runtime::new(deps, spool, lineage).unwrap();
    let full = if matches!(how, Unsettled::Full) {
        Some(runtime.finish.fill_queue().await)
    } else {
        None
    };
    let Entity::Task(task) = &prepared.task.entity else {
        panic!("not a task")
    };
    let Entity::Agent(agent) = &prepared.agent.entity else {
        panic!("not an agent")
    };
    let failure = Box::new(start::ClaimFailure {
        claim: start::ClaimedStart {
            caller: caller(),
            task: prepared.task.clone(),
            agent_revision: prepared.agent.revision,
            run: prepared.run.clone(),
            lease: prepared.lease.clone(),
            intent: prepared.intent.clone(),
            process: None,
        },
        phase: StartPhase::Preparing,
        cause: Box::new(refused()),
        cleanup: None,
        delivery_cleanup: None,
        cleanup_outcome: None,
    });
    let result = settle_failed_start(
        &runtime.deps,
        &runtime.finish,
        &runtime.serial,
        &Control::new(),
        None,
        task,
        agent,
        Instant::now(),
        failure,
    )
    .await;
    let report = runtime.finish.report().await;
    drop(full);
    (result, read_back(f.storage.as_ref()).await, report)
}

/// A finish the owner refused is the worker's failure, typed with the start
/// it settled nothing of: the run is still owned and its claim held, and the
/// failure is fatal, so admission stays closed as before.
#[tokio::test]
async fn a_refused_finish_keeps_the_failed_start_an_error_that_holds_its_claim() {
    let (result, durable, report) = settle_unsettled(Unsettled::Full).await;
    let error = result.as_ref().expect_err("a refused finish is no outcome");
    assert!(
        matches!(
            error,
            Error::Finish {
                failure: FinishFailure::Full,
                primary: Some(primary),
            } if matches!(primary.as_ref(), Error::Start(start)
                if matches!(start.as_ref(), StartError::AfterClaim(_)))
        ),
        "{result:?}"
    );
    assert!(classify_worker_failure(error, false) == WorkerFailure::Fatal);
    assert_eq!(durable.status, Some(RunStatus::Preparing));
    assert_eq!(durable.finished_at, None);
    assert_eq!(durable.leases, 1, "the claim stays held");
    assert_eq!(durable.pending_intents, 1, "recovery still has its locator");
    assert!(report.recovery_required);
    assert_eq!(report.last_error, Some(FinishFailure::Full));
}

/// A finish the owner kept for recovery settles nothing either: the start
/// stays the worker's error, fatal, with the run owned and its claim held.
#[tokio::test]
async fn a_kept_finish_keeps_the_failed_start_an_error_that_holds_its_claim() {
    let (result, durable, report) = settle_unsettled(Unsettled::Kept).await;
    let error = result.as_ref().expect_err("a kept finish is no outcome");
    assert!(
        matches!(
            error,
            Error::Start(start) if matches!(start.as_ref(), StartError::AfterClaim(_))
        ),
        "{result:?}"
    );
    assert!(classify_worker_failure(error, false) == WorkerFailure::Fatal);
    assert_eq!(durable.status, Some(RunStatus::Preparing));
    assert_eq!(durable.finished_at, None);
    assert_eq!(durable.leases, 1, "the claim stays held");
    assert_eq!(durable.pending_intents, 1, "recovery still has its locator");
    assert!(report.recovery_required);
    assert_eq!(report.last_error, None, "nothing was refused");
}

/// The R41 closure ends the run without settling a failure: the start stays
/// the worker's error, and the ended run keeps no pending start intent.
#[tokio::test]
async fn a_closed_failed_start_stays_an_error_and_completes_its_start_intent() {
    let (result, durable, _) = settle_unsettled(Unsettled::Closed).await;
    let error = result.as_ref().expect_err("a closure is no outcome");
    assert!(
        matches!(
            error,
            Error::Start(start) if matches!(start.as_ref(), StartError::AfterClaim(_))
        ),
        "{result:?}"
    );
    assert_eq!(durable.status, Some(RunStatus::Cancelled));
    assert_eq!(durable.leases, 0, "the closure releases the claim");
    assert_eq!(durable.pending_intents, 0);
}
