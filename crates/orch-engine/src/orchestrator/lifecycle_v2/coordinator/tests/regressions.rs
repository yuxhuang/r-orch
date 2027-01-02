//! Native review regressions, called by the lifecycle tests in `finish/owner_tests.rs`.
use super::*;
use crate::container::restart_authority::{
    RenewError,
    renewal_witness::{Cause, RenewalWitness},
};
use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
use orch_core::store::intents::Intent;
use std::{path::Path, time::Duration};
use tokio::time::{Instant as TokioInstant, sleep_until, timeout_at};

#[derive(Debug, PartialEq)]
enum X5Event {
    Finish(FinishEvent),
    Submitted(FinishRecord),
    Committed(FinishRecord),
    Readback(FinishRecord),
    Cleanup {
        task: String,
        branch: Option<String>,
    },
    Completed(Intent),
}

type X5Trace = Arc<std::sync::Mutex<Vec<X5Event>>>;

struct MissingObservation(Arc<dyn HeldProcessManager>);
#[async_trait::async_trait]
impl HeldProcessManager for MissingObservation {
    async fn spawn_held(
        &self,
        admission: Box<dyn orch_core::process::SpawnReservation>,
        request: orch_core::process::HeldSpawn<'_>,
    ) -> orch_core::Result<orch_core::process::HeldChild> {
        self.0.spawn_held(admission, request).await
    }
    fn observe(&self, _: u32) -> orch_core::Result<Option<orch_core::process::ProcessStart>> {
        Ok(None)
    }
    async fn stop_identified(
        &self,
        identity: &orch_core::process::ProcessIdentity,
        grace: std::time::Duration,
    ) -> orch_core::Result<orch_core::process::IdentifiedStop> {
        self.0.stop_identified(identity, grace).await
    }
}

/// A PID above Linux's `pid_max`, so this identity can name no real process.
const SYNTHETIC_PID: u32 = i32::MAX as u32;
const SYNTHETIC_START: &str = "synthetic-start";

fn synthetic_identity() -> orch_core::process::ProcessIdentity {
    orch_core::process::ProcessIdentity {
        pid: SYNTHETIC_PID,
        start: orch_core::process::ProcessStart::from_recorded(SYNTHETIC_START).unwrap(),
    }
}

/// Answers the seeded stop without signalling and records it. Everything else
/// goes to the fixture's own process manager.
struct SyntheticStop {
    inner: Arc<dyn HeldProcessManager>,
    calls: std::sync::Mutex<Vec<orch_core::process::ProcessIdentity>>,
}
#[async_trait::async_trait]
impl HeldProcessManager for SyntheticStop {
    async fn spawn_held(
        &self,
        admission: Box<dyn orch_core::process::SpawnReservation>,
        request: orch_core::process::HeldSpawn<'_>,
    ) -> orch_core::Result<orch_core::process::HeldChild> {
        self.inner.spawn_held(admission, request).await
    }
    fn observe(&self, pid: u32) -> orch_core::Result<Option<orch_core::process::ProcessStart>> {
        self.inner.observe(pid)
    }
    async fn stop_identified(
        &self,
        identity: &orch_core::process::ProcessIdentity,
        grace: std::time::Duration,
    ) -> orch_core::Result<orch_core::process::IdentifiedStop> {
        if *identity != synthetic_identity() {
            return self.inner.stop_identified(identity, grace).await;
        }
        self.calls.lock().unwrap().push(identity.clone());
        Ok(orch_core::process::IdentifiedStop::Stopped)
    }
}

/// A cancelled, unleased run whose committed stop an earlier process left
/// pending. The store takes a stop only for a leased run, so the lease lives
/// for this unit alone, as a cancel releases it after adding the intent.
async fn seed_pending_stop(storage: &dyn Storage) -> u64 {
    storage
        .transaction(caller(), Lane::Entities, |u| {
            let mut run = orch_core::test_support::make_run();
            run.id = "run_synthetic_stop".into();
            run.task_id = "tsk_synthetic_stop".into();
            run.agent_id = "agt_synthetic_stop".into();
            run.status = RunStatus::Cancelled;
            run.pid = Some(SYNTHETIC_PID);
            run.process_start = Some(SYNTHETIC_START.into());
            let stop = orch_core::store::intents::IntentPayload::ProcessStop {
                run: run.id.clone(),
            };
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: run.task_id.clone(),
                    agent: run.agent_id.clone(),
                    run: run.id.clone(),
                },
                0,
            )?
            else {
                panic!("synthetic lease refused");
            };
            u.create(Entity::Run(Box::new(run)))?;
            let intent = u.add_intent(&stop, 0)?.id;
            u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(intent)
        })
        .await
        .unwrap()
}

/// The seeded stop was asked for exactly once and completed at `done_at`.
async fn assert_stopped_once(
    storage: &dyn Storage,
    stops: &SyntheticStop,
    intent: u64,
    done_at: i64,
) {
    assert_eq!(*stops.calls.lock().unwrap(), [synthetic_identity()]);
    let view = storage.read(caller()).await.unwrap();
    let row = view.read_intent(intent).await.unwrap().unwrap();
    assert_eq!(row.done_at, Some(done_at), "startup stop replay");
}

struct MergeGate {
    inner: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    /// Only the admitted-merge case holds the merge; the others pass through.
    gated: bool,
    /// Physical cleanups still to refuse, and how many were asked.
    cleanup_fails: AtomicUsize,
    cleanups: AtomicUsize,
    /// A real worktree whose administration directory refuses the first cleanup.
    block_admin_removal: Option<std::path::PathBuf>,
    cleanup_errors: std::sync::Mutex<Vec<String>>,
    finish_trace: Option<X5Trace>,
}
#[async_trait::async_trait]
impl orch_core::workspace::TaskWorkspaceManager for MergeGate {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<orch_core::workspace::LocalWorkspace> {
        self.inner.prepare_for_task(task, agent, config).await
    }
    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        self.inner.changed_files_for_task(task, branch).await
    }
    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<orch_core::workspace::MergeResult> {
        if self.gated {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.merge_back_for_task(task, branch).await
    }
    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        if let Some(trace) = &self.finish_trace {
            trace.lock().unwrap().push(X5Event::Cleanup {
                task: task.to_owned(),
                branch: branch.map(str::to_owned),
            });
        }
        let attempt = self.cleanups.fetch_add(1, Ordering::SeqCst);
        if self
            .cleanup_fails
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(orch_core::Error::other("synthetic native cleanup refusal"));
        }
        let _permissions = self
            .block_admin_removal
            .as_deref()
            .filter(|_| attempt == 0)
            .map(|workspace| {
                assert!(workspace.join("criteria-marker").is_file());
                AdminPermissions::read_only(workspace)
            });
        let result = self.inner.cleanup_for_task(task, branch).await;
        if let Err(error) = &result {
            self.cleanup_errors.lock().unwrap().push(error.to_string());
        }
        result
    }
}

fn worktree_admin(workspace: &Path) -> std::path::PathBuf {
    let link = std::fs::read_to_string(workspace.join(".git")).unwrap();
    let target = Path::new(link.trim_end().strip_prefix("gitdir: ").unwrap());
    workspace.join(target).canonicalize().unwrap()
}

struct AdminPermissions {
    path: std::path::PathBuf,
    original: std::fs::Permissions,
}
impl AdminPermissions {
    fn read_only(workspace: &Path) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let path = worktree_admin(workspace);
        let original = std::fs::metadata(&path).unwrap().permissions();
        std::fs::set_permissions(
            &path,
            std::fs::Permissions::from_mode(original.mode() & !0o222),
        )
        .unwrap();
        Self { path, original }
    }
}
impl Drop for AdminPermissions {
    fn drop(&mut self) {
        // The negative control can remove the directory successfully.
        if let Err(error) = std::fs::set_permissions(&self.path, self.original.clone()) {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
    }
}

fn git(root: &Path, args: &[&str]) {
    let result = std::process::Command::new("/usr/bin/git")
        .args(args)
        .current_dir(root)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", root)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}
async fn appeared(path: &Path) {
    tokio::time::timeout(super::HANG_GUARD, async {
        while !path.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}
async fn assert_marker_payload(path: &Path, expected: &[u8]) {
    let bytes = tokio::time::timeout(super::HANG_GUARD, async {
        loop {
            match std::fs::read(path) {
                Ok(bytes) if !bytes.is_empty() => break bytes,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("could not read marker {}: {error}", path.display()),
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("marker did not receive a payload");
    assert_eq!(bytes, expected);
}

/// One non-blocking attempt to release the child reading the fixture FIFO;
/// `None` while no reader has opened it. A blocking open would wait for one for
/// ever, on a thread that no timeout reaches.
fn try_release(
    gate: &Path,
    pid: u32,
    deadline: std::time::Instant,
) -> Option<std::result::Result<(), String>> {
    use std::{io::Write, os::unix::fs::OpenOptionsExt};
    // The engine has no libc dependency to name these.
    const O_NONBLOCK: i32 = if cfg!(target_os = "linux") {
        0o4000
    } else {
        0x4
    };
    const ENXIO: i32 = 6;
    match std::fs::OpenOptions::new()
        .write(true)
        .custom_flags(O_NONBLOCK)
        .open(gate)
    {
        Ok(mut writer) => Some(
            writer
                .write_all(b"continue\n")
                .map_err(|error| format!("gate write: {error}")),
        ),
        Err(error) if error.raw_os_error() != Some(ENXIO) => {
            Some(Err(format!("gate open: {error}")))
        }
        // A dead child, zombie included, will never open it.
        Err(_) if orch_infra::clock::observe_local_process(pid).is_err() => {
            Some(Err("child exited before it opened the gate".into()))
        }
        Err(_) if std::time::Instant::now() >= deadline => {
            Some(Err("no reader on the gate before the deadline".into()))
        }
        Err(_) => None,
    }
}

/// Releases without yielding, so this executor runs nothing before the write.
fn release_now(
    gate: &Path,
    pid: u32,
    deadline: std::time::Instant,
) -> std::result::Result<(), String> {
    loop {
        if let Some(released) = try_release(gate, pid, deadline) {
            return released;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Releases while yielding, so the executor keeps draining the child's output.
async fn release_draining(
    gate: &Path,
    pid: u32,
    deadline: std::time::Instant,
) -> std::result::Result<(), String> {
    loop {
        if let Some(released) = try_release(gate, pid, deadline) {
            return released;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// A failed release still reaches shutdown and SQLite close before it fails.
async fn expect_released(
    released: std::result::Result<(), String>,
    case: &str,
    runtime: &Runtime,
    f: &Fixture,
) {
    let Err(reason) = released else { return };
    eprintln!("{case}: {reason}");
    let bound = std::time::Duration::from_secs(10);
    let shutdown = tokio::time::timeout(bound, runtime.shutdown()).await;
    let close = tokio::time::timeout(bound, f.sqlite.as_ref().unwrap().close()).await;
    panic!("{case}: {reason}; shutdown={shutdown:?} close={close:?}");
}

/// Every mailbox write fault on one storage adapter.
pub(in crate::orchestrator::lifecycle_v2) async fn mailbox_cases(kind: &str) {
    mailbox_faults(kind, None).await;
}

/// Failure, cancel, criteria and merge regressions on one storage adapter.
pub(in crate::orchestrator::lifecycle_v2) async fn completion_cases(kind: &str) {
    for case in [
        "failure_retry",
        "failure_final",
        "post_cancel",
        "replay",
        "stale_criteria",
        "criterion_output",
        "criterion_limit",
        "cancel_criteria",
        "cancel_persist",
        "cancel_before_merge",
        "criteria_writer_race",
        "criteria_finish_race",
        "empty_finish_race",
        "criterion_stderr",
        "criterion_stderr_limit",
        "criterion_multiline_limit",
        "cancel_between_criteria",
        "merge_admitted",
    ] {
        one(case, kind).await;
    }
}

/// Restart regressions. They exist for SQLite only.
pub(in crate::orchestrator::lifecycle_v2) async fn restart_cases() {
    for case in [
        "restart_wake",
        "restart_prior",
        "restart_cancel",
        "restart_observation",
        "restart_exit_race",
        "restart_replaced",
        "restart_lost",
        "restart_replaced_exit",
        "restart_chatter",
        "restart_overflow",
    ] {
        // One bound over the whole case, so it covers early exits and close.
        criterion_within(case, Box::pin(one(case, "sqlite"))).await;
    }
}

#[tokio::test]
async fn released_child_settles_once_after_late_cancel() {
    one("post_cancel", "sqlite").await;
}

#[tokio::test]
async fn independently_fatal_start_stops_admission_after_definitive_reap() {
    let case = "restart_observation";
    criterion_within(case, Box::pin(one(case, "sqlite"))).await;
}

#[tokio::test]
async fn criterion_capture_failure_never_starts_a_criterion() {
    one("criterion_capture_failure", "sqlite").await;
    one("criterion_output", "sqlite").await;
}

#[tokio::test]
async fn criterion_collector_exhaustion_occurs_only_after_original_reap() {
    one("criterion_collector_exhaustion", "sqlite").await;
}

#[tokio::test]
async fn rq4_a_retry_due_overflow_at_completion_refuses_before_any_finish_and_keeps_the_claim() {
    one("failure_retry_conversion", "sqlite").await;
}

#[tokio::test]
async fn rq4_failed_worker_checks_both_retry_overflows_before_any_finish() {
    for case in [
        "failure_retry_conversion",
        "failure_retry_addition",
        "failure_retry_legal",
    ] {
        one(case, "sqlite").await;
    }
}

#[tokio::test]
async fn rq4_timed_out_worker_checks_both_retry_overflows_before_any_finish() {
    for case in [
        "timeout_retry_conversion",
        "timeout_retry_addition",
        "timeout_retry_legal",
    ] {
        one(case, "sqlite").await;
    }
}

#[tokio::test]
async fn rq8_a_parked_disposal_answers_parked_disposal_through_the_real_worker() {
    one("disposal_park", "sqlite").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn rq15_checked_cleanup_parks_after_name_removal_with_the_admin_and_ref_retained() {
    one("disposal_park_after_name", "sqlite").await;
}

#[tokio::test]
async fn criterion_stream_error_reaps_before_failure_report() {
    one("criterion_stream_error_pending", "sqlite").await;
    one("criterion_stream_error", "sqlite").await;
}

#[tokio::test]
async fn criterion_eof_requires_original_reap_before_reporting() {
    one("criterion_eof_pending", "sqlite").await;
}

#[tokio::test]
async fn criterion_output_limit_requires_original_reap_before_reporting() {
    one("criterion_output_limit_pending", "sqlite").await;
    one("criterion_limit", "sqlite").await;
}

#[derive(Clone, Copy, Debug)]
enum CompletionRefusal {
    Criteria(usize),
    EffectsReplyClosed,
    EffectsTraverseAfterAck,
    EffectsTraverseAfterCounterPark,
}

/// Below `HANG_GUARD`, so a hung E266 position fails with its stage and the
/// coordinator's state before an inner guard can fail without them. It cannot
/// interrupt a synchronous call, which only the job limit ends.
const E266_POSITION_LIMIT: std::time::Duration = std::time::Duration::from_secs(90);

/// What a timed-out E266 position reports. It waits for no lock and, holding
/// only weak handles, changes no lifetime.
#[derive(Default)]
struct PositionWatch {
    stage: std::cell::Cell<&'static str>,
    wired: std::cell::OnceCell<(
        std::sync::Weak<Runtime>,
        std::sync::Weak<rq::Wire>,
        std::sync::Weak<rq::SpoolWire>,
    )>,
}

impl PositionWatch {
    fn report(&self) -> String {
        let stage = self.stage.get();
        let Some((runtime, wire, spool)) = self.wired.get() else {
            return format!("stage `{stage}`; no coordinator yet");
        };
        let (Some(runtime), Some(wire), Some(spool)) =
            (runtime.upgrade(), wire.upgrade(), spool.upgrade())
        else {
            return format!("stage `{stage}`; coordinator dropped");
        };
        let workers = runtime.workers.try_lock().map_or_else(
            |_| "locked".to_owned(),
            |workers| {
                format!(
                    "unjoined={} retained={} completed={} failed={} blocked={}",
                    workers.tasks.len(),
                    workers.retained.len(),
                    workers.report.completed,
                    workers.report.failed,
                    workers.report.blocked,
                )
            },
        );
        let jobs = runtime.cancels.try_lock().map_or_else(
            |_| "locked".to_owned(),
            |cancels| {
                let jobs = cancels.iter().map(|(task, control)| {
                    let phase = control.phase.try_lock().map_or("locked", |p| match *p {
                        ControlPhase::Open => "open",
                        ControlPhase::Reaped => "reaped",
                        ControlPhase::Cancelled => "cancelled",
                        ControlPhase::Completing => "completing",
                    });
                    let child = control
                        .supervision
                        .try_lock()
                        .map_or("locked", |c| if c.is_some() { "held" } else { "none" });
                    format!("{task} phase={phase} child={child}")
                });
                jobs.collect::<Vec<_>>().join(", ")
            },
        );
        format!(
            "stage `{stage}`; coordinator closed={} failed={}; workers [{workers}]; \
             jobs [{jobs}]; finish submissions={} callbacks={} persists={} traversals={} acks={}",
            runtime.closed.load(Ordering::SeqCst),
            runtime.failed.load(Ordering::SeqCst),
            wire.submissions.load(Ordering::SeqCst),
            wire.callbacks.load(Ordering::SeqCst),
            spool.persists.load(Ordering::SeqCst),
            spool.traversals.load(Ordering::SeqCst),
            spool.ack_ok.load(Ordering::SeqCst),
        )
    }
}

#[tokio::test]
async fn e266_successful_agent_reaches_each_criteria_refusal_and_settlement() {
    for position in 0..6 {
        let watch = PositionWatch::default();
        let settlement = std::pin::pin!(one_watched(
            "e266_criteria",
            "sqlite",
            Some(CompletionRefusal::Criteria(position)),
            &watch,
        ));
        // The pinned future outlives the timeout, so the report reads it undropped.
        if tokio::time::timeout(E266_POSITION_LIMIT, settlement)
            .await
            .is_err()
        {
            panic!(
                "E266 Criteria({position}) timed out after {E266_POSITION_LIMIT:?}: {}",
                watch.report()
            );
        }
    }
}

#[tokio::test]
async fn e266_refused_running_publication_reports_the_reaped_start_failure() {
    tokio::time::timeout(
        E266_POSITION_LIMIT,
        one_with_refusal(
            "e266_criteria_refused_publication",
            "sqlite",
            Some(CompletionRefusal::Criteria(0)),
        ),
    )
    .await
    .expect("the job must answer even when the Running receipt never arrives");
}

#[tokio::test]
async fn e266_successful_agent_reaches_workspace_refusal_and_owner_failures() {
    for fault in [
        CompletionRefusal::EffectsReplyClosed,
        CompletionRefusal::EffectsTraverseAfterAck,
        CompletionRefusal::EffectsTraverseAfterCounterPark,
    ] {
        one_with_refusal("e266_effects", "sqlite", Some(fault)).await;
    }
}

// Keep the request fixed across attempts. The deadline bounds admission retries
// and waits for settlement. A missing receipt fails without another submission.
async fn expect_stale_identity<T>(
    deadline: TokioInstant,
    mut renew: impl AsyncFnMut() -> (std::result::Result<T, RenewError>, bool),
) -> std::result::Result<(), String> {
    let mut attempts = 0;
    while TokioInstant::now() < deadline {
        attempts += 1;
        let Ok((result, proven_non_entry)) = timeout_at(deadline, renew()).await else {
            return Err(format!(
                "renewal attempt {attempts} produced no receipt before deadline"
            ));
        };
        let category = match result {
            Err(RenewError::Store(StoreError::StaleEpoch)) => return Ok(()),
            Err(error) if Cause::of(&error) == Cause::Overloaded && proven_non_entry => {
                // SQLite admission can refuse before our transaction callback.
                // The exact port error plus the per-request witness proves non-entry.
                sleep_until((TokioInstant::now() + Duration::from_millis(10)).min(deadline)).await;
                continue;
            }
            Err(error) if Cause::of(&error) == Cause::Overloaded => {
                "overloaded without proof of non-entry"
            }
            Err(RenewError::Stopped) => "authority stopped",
            Err(RenewError::Store(StoreError::Backend(orch_core::Error::Domain(
                orch_domain::DomainError::Other(ref message),
            )))) => match message.as_str() {
                "storage_unavailable" => "storage_unavailable",
                "SQLite writer is closed" => "SQLite writer is closed",
                "SQLite storage operation failed" => "SQLite storage operation failed",
                _ => "other backend error",
            },
            Err(RenewError::Store(StoreError::Backend(_))) => "other backend error",
            Err(RenewError::Store(StoreError::CounterExhausted)) => "CounterExhausted",
            Err(RenewError::Store(StoreError::Unrepresentable)) => "Unrepresentable",
            Err(RenewError::Store(_)) => "other store error",
            Ok(_) => "Ok (unexpected renewal success)",
        };
        return Err(format!(
            "expected StaleEpoch, got {category} on attempt {attempts}"
        ));
    }
    Err(format!(
        "pre-execution overloaded through deadline after {attempts} attempt(s)"
    ))
}

fn synthetic_renewal_backend_error(message: &str) -> RenewError {
    StoreError::Backend(orch_core::Error::other(message)).into()
}

#[tokio::test(start_paused = true)]
async fn altered_identity_renewal_retries_only_pre_execution_overload_until_stale_epoch() {
    let mut responses = [
        (Err(synthetic_renewal_backend_error("overloaded")), true),
        (Err::<(), _>(StoreError::StaleEpoch.into()), false),
    ]
    .into_iter();
    let result = expect_stale_identity(TokioInstant::now() + Duration::from_secs(2), async || {
        responses.next().expect("unexpected additional renewal")
    })
    .await;
    assert_eq!((result, responses.len()), (Ok(()), 0));
}

#[tokio::test(start_paused = true)]
async fn altered_identity_renewal_fails_without_retry_on_unexpected_outcomes() {
    for (outcome, category) in [
        ((Ok(()), true), "Ok (unexpected renewal success)"),
        ((Err(RenewError::Stopped), false), "authority stopped"),
        (
            (
                Err(synthetic_renewal_backend_error("overloaded elsewhere")),
                false,
            ),
            "other backend error",
        ),
        (
            (
                Err(StoreError::Backend(orch_core::Error::invalid_arguments("overloaded")).into()),
                false,
            ),
            "other backend error",
        ),
        (
            (Err(synthetic_renewal_backend_error("overloaded")), false),
            "overloaded without proof of non-entry",
        ),
        (
            (Err(StoreError::CounterExhausted.into()), true),
            "CounterExhausted",
        ),
    ] {
        let mut outcome = Some(outcome);
        let result =
            expect_stale_identity(TokioInstant::now() + Duration::from_secs(2), async || {
                outcome.take().expect("unexpected retry")
            })
            .await;
        assert_eq!(
            result.unwrap_err(),
            format!("expected StaleEpoch, got {category} on attempt 1")
        );
    }
}

#[tokio::test(start_paused = true)]
async fn altered_identity_renewal_exhausts_one_deadline_without_submitting_again() {
    let deadline = TokioInstant::now() + Duration::from_millis(25);
    let result = expect_stale_identity(deadline, async || {
        assert!(TokioInstant::now() < deadline);
        (
            Err::<(), _>(synthetic_renewal_backend_error("overloaded")),
            true,
        )
    })
    .await;
    assert_eq!(
        (result.unwrap_err(), TokioInstant::now()),
        (
            "pre-execution overloaded through deadline after 3 attempt(s)".into(),
            deadline
        )
    );
}

#[tokio::test(start_paused = true)]
async fn altered_identity_renewal_without_a_receipt_fails_without_retry() {
    let deadline = TokioInstant::now() + Duration::from_millis(25);
    let result = expect_stale_identity(
        deadline,
        std::future::pending::<(std::result::Result<(), RenewError>, bool)>,
    )
    .await;
    assert_eq!(
        (result.unwrap_err(), TokioInstant::now()),
        (
            "renewal attempt 1 produced no receipt before deadline".into(),
            deadline
        )
    );
}

async fn one(case: &str, kind: &str) {
    one_with_refusal(case, kind, None).await;
}

async fn one_with_refusal(case: &str, kind: &str, refusal: Option<CompletionRefusal>) {
    one_watched(case, kind, refusal, &PositionWatch::default()).await;
}

async fn one_watched(
    case: &str,
    kind: &str,
    refusal: Option<CompletionRefusal>,
    watch: &PositionWatch,
) {
    use std::os::unix::fs::PermissionsExt;
    // Half the hang guard that bounds a whole restart case, leaving the rest
    // for teardown after a release that fails.
    let release_by = std::time::Instant::now() + super::HANG_GUARD / 2;
    watch.stage.set("fixture setup");
    let f = Fixture::new(kind).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    std::fs::write(root.path().join("base"), b"synthetic").unwrap();
    git(root.path(), &["init", "-b", "main"]);
    // The checked merge-back runs with no global, system or environment
    // identity, so it needs one in the repository.
    git(root.path(), &["config", "user.name", "Synthetic"]);
    git(
        root.path(),
        &["config", "user.email", "synthetic@example.invalid"],
    );
    git(root.path(), &["add", "base"]);
    git(
        root.path(),
        &[
            "-c",
            "user.name=Synthetic",
            "-c",
            "user.email=synthetic@example.invalid",
            "commit",
            "-m",
            "base",
        ],
    );
    let retry_boundary = case.starts_with("timeout_retry_") || case.starts_with("failure_retry_");
    let times_out = case.starts_with("timeout_retry_");
    let disposal_park = matches!(case, "disposal_park" | "disposal_park_after_name");
    let after_name = case == "disposal_park_after_name";
    let criteria = case.contains("criteria")
        || disposal_park
        || case.starts_with("criterion_")
        || case == "cancel_persist"
        || case == "cancel_before_merge";
    let gated =
        case == "stale_criteria" || case == "cancel_criteria" || case == "cancel_between_criteria";
    if gated || retry_boundary || case == "post_cancel" || case.starts_with("restart_") {
        let output = std::process::Command::new("/usr/bin/mkfifo")
            .arg(root.path().join("gate"))
            .output()
            .unwrap();
        assert!(output.status.success());
    }
    let mut command = String::from("#!/bin/sh\nprintf c > criteria-marker\n");
    // The injected stream error can interrupt a Git write in this fixture.
    if case != "criterion_stream_error" {
        command.push_str(
            "/usr/bin/git add criteria-marker\n/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m criterion >/dev/null\n",
        );
    }
    if matches!(refusal, Some(CompletionRefusal::Criteria(_))) {
        command.push_str("printf l >> \"$HOME/e266-launches\"\n");
    }
    if gated {
        command.push_str(
            "printf ready > \"$HOME/criteria-ready\"\nIFS= read -r ignored < \"$HOME/gate\"\n",
        );
    }
    if matches!(case, "criterion_limit" | "criterion_output_limit_pending") {
        command.push_str("printf '%01048580d' 0\n");
    } else if case == "criterion_stderr_limit" {
        command.push_str("printf '%01048580d' 0 >&2\n");
    } else if case == "criterion_multiline_limit" {
        command.push_str(
            "i=0; while [ \"$i\" -lt 256 ]; do printf '%08191d\\n' 0; i=$((i+1)); done\n",
        );
    } else if case == "criterion_stderr" {
        command.push_str("printf 'stderr-雪\\n' >&2\n");
    } else {
        command.push_str("printf 'criterion-λ\\n'\nprintf 'stderr-雪\\n' >&2\n");
    }
    let npm = root.path().join("npm");
    std::fs::write(&npm, command).unwrap();
    std::fs::set_permissions(npm, std::fs::Permissions::from_mode(0o700)).unwrap();
    let agent_command = if retry_boundary {
        "printf x > marker; IFS= read -r ignored < \"$HOME/gate\"; exit 7"
    } else if case.starts_with("failure_") {
        "printf x > marker; exit 7"
    } else if case == "restart_chatter" {
        "printf x > marker; while [ ! -f \"$HOME/stop-output\" ]; do printf 'output\\n'; done; IFS= read -r ignored < \"$HOME/gate\"; printf exited > \"$HOME/after-gate\""
    } else if case == "post_cancel" {
        "printf x >> marker; IFS= read -r ignored < \"$HOME/gate\"; printf exited > \"$HOME/after-gate\""
    } else if case.starts_with("restart_") {
        "printf x > marker; IFS= read -r ignored < \"$HOME/gate\"; printf exited > \"$HOME/after-gate\""
    } else {
        "printf x > marker; /usr/bin/git add marker; /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m agent >/dev/null; printf actual-output"
    };
    let case_owned = case.to_owned();
    let lineage = f
        .storage
        .transaction(caller(), Lane::Entities, move |u| {
            if case_owned.starts_with("cancel_")
                || case_owned == "merge_admitted"
                || case_owned == "empty_finish_race"
            {
                u.create(Entity::Config(orch_core::store::ConfigEntry {
                    key: "preapproval".into(),
                    value: "true".into(),
                }))?;
            }
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_review01".into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = if case_owned == "failure_final" { 2 } else { 0 };
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
            if criteria {
                task.review_criteria = Some(
                    if matches!(
                        case_owned.as_str(),
                        "cancel_between_criteria" | "e266_criteria"
                    ) {
                        vec![
                            orch_domain::ReviewCriterion::Lint,
                            orch_domain::ReviewCriterion::TestPass,
                        ]
                    } else {
                        vec![orch_domain::ReviewCriterion::Lint]
                    },
                );
            }
            u.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "agent".into();
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.config.command = Some(agent_command.into());
            if times_out {
                agent.config.timeout_ms = Some(2_000);
            }
            u.create(Entity::Agent(Box::new(agent)))?;
            let ClaimOutcome::Granted(probe) = u.claim_lease(
                &NewLease {
                    task: "probe".into(),
                    agent: "probe".into(),
                    run: "probe".into(),
                },
                0,
            )?
            else {
                panic!()
            };
            u.release_lease(&probe.task, &probe.lineage, probe.epoch)?;
            Ok(probe.lineage)
        })
        .await
        .unwrap();
    let storage = Arc::new(PausedReceipt {
        inner: f.storage.clone(),
        writes: AtomicUsize::new(0),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        revoke_at_finish: false,
        unknown_prepare: false,
        entities: AtomicUsize::new(0),
        before_claim: std::sync::Mutex::new(None),
        metadata_fault: std::sync::Mutex::new(None),
        cancel_on_read: std::sync::Mutex::new(None),
    });
    let refusal_wire = refusal.map(|_| rq::Wire::new(storage.clone(), None, Default::default()));
    let refuse_publication = case == "e266_criteria_refused_publication";
    if refuse_publication {
        refusal_wire
            .as_ref()
            .unwrap()
            .refuse_running_publication
            .store(true, Ordering::SeqCst);
    }
    let awaiting_proof = case.ends_with("_pending");
    let (manager, work, _seal) = if awaiting_proof {
        crate::container::held_launch::tests::real_returning(
            root.path(),
            Some(std::time::Duration::from_millis(350)),
        )
    } else {
        real(root.path())
    };
    let faults = manager.reap_faults();
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let merge_gate = Arc::new(MergeGate {
        inner: ports.workspace.clone(),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
        gated: case == "merge_admitted",
        cleanup_fails: AtomicUsize::new(if case == "disposal_park" { 1000 } else { 0 }),
        cleanups: AtomicUsize::new(0),
        block_admin_removal: after_name
            .then(|| root.path().join(".orchestry/workspaces/tsk_review01")),
        cleanup_errors: Default::default(),
        finish_trace: None,
    });
    let workspace: Arc<dyn orch_core::workspace::TaskWorkspaceManager> =
        if case == "merge_admitted" || disposal_park {
            merge_gate.clone()
        } else {
            ports.workspace
        };
    let clock = Arc::new(FixedClock::new());
    let stops = Arc::new(SyntheticStop {
        inner: if case == "restart_observation" {
            Arc::new(MissingObservation(manager.clone()))
        } else {
            manager.clone()
        },
        calls: Default::default(),
    });
    let mut startup_stop = None;
    let deps = Dependencies {
        normal: None,
        inbound: None,
        storage: refusal_wire
            .as_ref()
            .map_or_else(|| storage.clone() as Arc<dyn Storage>, |wire| wire.clone()),
        caller: caller(),
        scratch: f.scratch.clone(),
        process: stops.clone(),
        factory: Arc::new(factory_for(ports.process, manager, 2)),
        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
        workspace,
        config: {
            let mut config = orch_domain::default_config();
            if retry_boundary {
                let delay = if case.ends_with("_conversion") {
                    u64::MAX
                } else {
                    100
                };
                config.scheduling.retry_base_delay_ms = delay;
                config.scheduling.retry_max_delay_ms = delay;
            }
            config
        },
        templates: ports.templates,
        skills: Arc::new(FakeSkillLoader::new()),
        clock: clock.clone(),
        ids: Arc::new(SeqIdGenerator::new()),
        events: Arc::new(crate::events::EventBus::new()),
        drop_completion_workspace: false,
    };
    let refusal_spool =
        refusal.map(|_| rq::SpoolWire::new(ports.spool.clone(), Default::default()));
    let spool = Arc::new(ObservedFinishSpool {
        inner: refusal_spool.as_ref().map_or_else(
            || ports.spool,
            |wire| Arc::new(rq::SpoolHandle(wire.clone())),
        ),
        submissions: AtomicUsize::new(0),
    });
    let runtime = if case.starts_with("restart_") {
        if case == "restart_prior" {
            f.storage
                .transaction(caller(), Lane::Entities, |u| {
                    u.claim_lease(
                        &NewLease {
                            task: "prior".into(),
                            agent: "prior".into(),
                            run: "prior".into(),
                        },
                        0,
                    )?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        let intent = seed_pending_stop(f.storage.as_ref()).await;
        let authority = Arc::new(
            crate::container::restart_authority::Authority::begin(
                Arc::new(f.sqlite.as_ref().unwrap().clone()),
                caller(),
            )
            .await
            .unwrap(),
        );
        let runtime = tokio::time::timeout(
            super::HANG_GUARD,
            Runtime::new_bound_r41(deps, spool.clone(), authority),
        )
        .await
        .expect("R41 startup")
        .unwrap();
        let done_at = clock.now_ms();
        assert_stopped_once(f.storage.as_ref(), &stops, intent, done_at).await;
        startup_stop = Some((intent, done_at));
        runtime
    } else {
        Runtime::new(deps, spool.clone(), lineage).unwrap()
    };
    let runtime = Arc::new(runtime);
    if let (Some(wire), Some(spool)) = (&refusal_wire, &refusal_spool) {
        let wired = (
            Arc::downgrade(&runtime),
            Arc::downgrade(wire),
            Arc::downgrade(spool),
        );
        assert!(watch.wired.set(wired).is_ok());
    }
    watch.stage.set("dispatch");
    let request = Dispatch {
        task: "tsk_review01".into(),
        agent: "agent".into(),
        key: "synthetic-review-request-1".into(),
        explicit: false,
    };
    let job = runtime.dispatch(request.clone()).await.unwrap();
    if let (Some(fault), Some(wire), Some(spool)) = (refusal, &refusal_wire, &refusal_spool) {
        let control = runtime
            .cancels
            .lock()
            .unwrap()
            .get(&request.task)
            .unwrap()
            .clone();
        let (wire, spool) = (wire.clone(), spool.clone());
        *control.seams.criteria_before_run.lock().unwrap() = Some(Box::new(move || {
            match fault {
                CompletionRefusal::Criteria(position) => {
                    wire.reads_as(std::iter::repeat_n(true, position).chain([false]));
                }
                fault => {
                    // Empty criteria perform one authority read before workspace effects.
                    wire.reads_as([true, false]);
                    match fault {
                        CompletionRefusal::EffectsReplyClosed => {
                            spool.traverse_panic.store(1, Ordering::SeqCst)
                        }
                        CompletionRefusal::EffectsTraverseAfterAck => {
                            spool.traverse_fail.store(1, Ordering::SeqCst)
                        }
                        CompletionRefusal::EffectsTraverseAfterCounterPark => {
                            wire.script([rq::Act::Refuse(|| StoreError::CounterExhausted)]);
                            spool.traverse_fail.store(1, Ordering::SeqCst);
                        }
                        CompletionRefusal::Criteria(_) => unreachable!(),
                    }
                }
            }
        }));
    }
    let mut criterion_probe = if matches!(
        case,
        "criterion_capture_failure" | "criterion_collector_exhaustion" | "criterion_stream_error"
    ) || awaiting_proof
    {
        let control = runtime
            .cancels
            .lock()
            .unwrap()
            .get(&request.task)
            .unwrap()
            .clone();
        let (send, observed) = oneshot::channel();
        let (reached, arrival) = oneshot::channel();
        let (proceed, resume) = oneshot::channel();
        *control.seams.before_criterion_hold.lock().unwrap() = Some((reached, resume));
        if case == "criterion_capture_failure" {
            *control.seams.criterion_capture_error.lock().unwrap() = Some(StoreError::Backend(
                orch_core::Error::other("synthetic capture refusal"),
            ));
            Some((control, arrival, observed, proceed))
        } else {
            *control.seams.launch_observer.lock().unwrap() = None;
            let weak = Arc::downgrade(&control);
            let fault = faults.clone();
            *control.seams.criterion_before_hold.lock().unwrap() = Some(Box::new(move || {
                let control = weak.upgrade().unwrap();
                *control.seams.launch_observer.lock().unwrap() = Some(send);
                if awaiting_proof {
                    fault.inject_inconclusive_wait();
                }
            }));
            if case.starts_with("criterion_stream_error") {
                *control.seams.criterion_stream.lock().unwrap() = Some(CriterionStream::Error(
                    orch_core::adapter::AdapterError::new("synthetic stream item error", None),
                ));
            } else if case == "criterion_eof_pending" {
                *control.seams.criterion_stream.lock().unwrap() = Some(CriterionStream::Eof);
            } else if case == "criterion_collector_exhaustion" {
                *control.seams.criterion_collector_sequence.lock().unwrap() = Some(u64::MAX);
            }
            Some((control, arrival, observed, proceed))
        }
    } else {
        None
    };
    if case.starts_with("restart_") {
        if case == "restart_observation" {
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                .await
                .unwrap()
                .unwrap();
            // The observation refused the start's write and its child was
            // reaped: the finish settles that failed run, so the start is the
            // worker's outcome. Before E753 O-1 it was the worker's own fatal
            // error, and closed admission until restart.
            assert!(
                matches!(
                    outcome.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{outcome:?}"
            );
            assert!(
                work.is_idle(),
                "observation refusal must definitely reap before reporting"
            );
            assert!(
                !root
                    .path()
                    .join(".orchestry/workspaces/tsk_review01/marker")
                    .exists()
            );
            let report = runtime.drain().await;
            assert_eq!(report.failed, 0);
            let view = f.storage.read(caller()).await.unwrap();
            assert!(view.read_leases().await.unwrap().is_empty());
            let Entity::Run(run) = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap()
                .entity
            else {
                panic!()
            };
            assert_eq!(run.status, RunStatus::Failed);
            assert!(
                run.error
                    .as_deref()
                    .is_some_and(|error| error.contains("stale lease lineage or epoch")),
                "{run:?}"
            );
            drop(view);
            let replay = runtime
                .dispatch(request.clone())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(replay.as_ref(), Ok(Outcome::Replay(_))),
                "durable receipt precedes mutable failed admission"
            );
            assert!(
                runtime.admit_claim().await.is_ok(),
                "a settled failed start closes no admission"
            );
            assert_eq!(runtime.shutdown().await.failed, 0);
            let (intent, done_at) = startup_stop.expect("restart case");
            assert_stopped_once(f.storage.as_ref(), &stops, intent, done_at).await;
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!(
                "BOUND_NATIVE restart_observation original_identity_retained=true never_released=true definitely_reaped=true failed_once=true admission_open=true"
            );
            return;
        }
        if case == "restart_prior" {
            let outcome = job.wait().await.unwrap();
            assert!(matches!(
                outcome.as_ref(),
                Ok(Outcome::Blocked(Blocked::Recovery))
            ));
            let report = runtime.drain().await;
            assert_eq!(report.restart_remaining, 1);
            assert_eq!(report.blocked, 1);
            assert!(
                f.storage
                    .read(caller())
                    .await
                    .unwrap()
                    .get(EntityKind::Run, "run_0000001")
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                !root
                    .path()
                    .join(".orchestry/workspaces/tsk_review01/marker")
                    .exists()
            );
            assert_eq!(runtime.shutdown().await.failed, 0);
            let (intent, done_at) = startup_stop.expect("restart case");
            assert_stopped_once(f.storage.as_ref(), &stops, intent, done_at).await;
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!("BOUND_NATIVE restart_prior refused_before_prepare=true remaining=1");
            return;
        }
        let working = root.path().join(".orchestry/workspaces/tsk_review01");
        appeared(&working.join("marker")).await;
        let before = f
            .storage
            .read(caller())
            .await
            .unwrap()
            .read_lease("tsk_review01")
            .await
            .unwrap()
            .unwrap();
        let session = runtime.authority.as_ref().unwrap().session.clone();
        let expected = before.clone();
        f.storage.transaction(caller(), Lane::Entities, move |unit| {
            let binding = unit.get_restart_binding("tsk_review01")?.unwrap();
            assert_eq!(binding.session, session.sequence);
            assert_eq!(binding.lease, expected);
            let row = unit.get(EntityKind::Run, &expected.run)?.unwrap();
            let Entity::Run(run) = row.entity else { panic!() };
            assert_eq!(run.status, RunStatus::Running);
            assert!(matches!(binding.evidence, orch_core::store::leases::restart::ExecutionIdentity::Local { pid, .. } if Some(pid)==run.pid));
            Ok(())
        }).await.unwrap();
        let authority = runtime.authority.as_ref().unwrap();
        let binding = f
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                Ok(unit.get_restart_binding("tsk_review01")?.unwrap())
            })
            .await
            .unwrap();
        let mut wrong_caller = caller();
        wrong_caller.project = "other".into();
        assert!(matches!(
            authority.storage(&wrong_caller),
            Err(StoreError::StaleEpoch)
        ));
        let mut changed = before.clone();
        changed.epoch += 1;
        assert!(matches!(
            authority
                .renew(changed, binding.evidence.clone(), clock.now_ms())
                .await,
            Err(StoreError::StaleEpoch)
        ));
        let mut changed = before.clone();
        changed.run.push_str("-other");
        assert!(matches!(
            authority
                .renew(changed, binding.evidence.clone(), clock.now_ms())
                .await,
            Err(StoreError::StaleEpoch)
        ));
        let orch_core::store::leases::restart::ExecutionIdentity::Local {
            boot_id,
            pid,
            start_ticks,
        } = &binding.evidence
        else {
            panic!()
        };
        let wrong_identity = orch_core::process::ProcessIdentity {
            pid: *pid,
            start: orch_core::process::ProcessStart::from_recorded(&format!(
                "linux:{boot_id}:{}",
                start_ticks + 1
            ))
            .unwrap(),
        };
        assert!(matches!(
            authority.observe(runtime.deps.process.as_ref(), &wrong_identity),
            Err(StoreError::StaleEpoch)
        ));
        for (variant, evidence) in [
            (
                "changed start ticks",
                orch_core::store::leases::restart::ExecutionIdentity::Local {
                    boot_id: boot_id.clone(),
                    pid: *pid,
                    start_ticks: start_ticks + 1,
                },
            ),
            (
                "different PID",
                orch_core::store::leases::restart::ExecutionIdentity::Local {
                    boot_id: boot_id.clone(),
                    pid: u32::MAX,
                    start_ticks: *start_ticks,
                },
            ),
            (
                "peer evidence",
                orch_core::store::leases::restart::ExecutionIdentity::Peer {
                    alias: "peer".into(),
                    execution_key: "key".into(),
                    session: "asserted".into(),
                },
            ),
        ] {
            let now_ms = clock.now_ms();
            expect_stale_identity(TokioInstant::now() + Duration::from_secs(2), async || {
                let witness = Arc::new(RenewalWitness::default());
                let result = witness
                    .scope(authority.renew_checked(before.clone(), evidence.clone(), now_ms))
                    .await;
                let observed = witness.snapshot();
                let proven_non_entry = observed.attempts == 1 && observed.entered == 0;
                if result
                    .as_ref()
                    .is_err_and(|error| Cause::of(error) == Cause::Overloaded)
                {
                    eprintln!(
                        "{case}, {variant}: overloaded (attempts witnessed: {}, callbacks entered: {})",
                        observed.attempts, observed.entered,
                    );
                }
                (result, proven_non_entry)
            })
            .await
            .unwrap_or_else(|reason| panic!("{case}, {variant}: {reason}"));
        }
        assert_eq!(
            f.storage
                .read(caller())
                .await
                .unwrap()
                .read_lease("tsk_review01")
                .await
                .unwrap()
                .as_ref(),
            Some(&before)
        );
        if case == "restart_overflow" {
            clock.advance_ms(i64::MAX - clock.now_ms());
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(
                    outcome.as_ref(),
                    Err(Error::Store(StoreError::CounterExhausted))
                ),
                "{outcome:?}"
            );
            assert_eq!(runtime.drain().await.failed, 1);
            assert!(work.is_idle());
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_lease("tsk_review01").await.unwrap(), Some(before));
            let Entity::Run(run) = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap()
                .entity
            else {
                panic!()
            };
            assert_eq!(run.status, RunStatus::Running);
            assert!(!root.path().join("after-gate").exists());
            drop(view);
            let mut fresh = request;
            fresh.key.push_str("-new");
            assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
            assert_eq!(runtime.shutdown().await.failed, 1);
            let (intent, done_at) = startup_stop.expect("restart case");
            assert_stopped_once(f.storage.as_ref(), &stops, intent, done_at).await;
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!(
                "BOUND_NATIVE restart_overflow typed_primary=true original_reaped=true no_finish=true stopped=true"
            );
            return;
        }
        let mut renewal_events = if matches!(case, "restart_replaced" | "restart_lost") {
            let control = runtime.cancels.lock().unwrap()[&request.task].clone();
            let (notify, events) = tokio::sync::mpsc::unbounded_channel();
            *control.seams.supervision_events.lock().unwrap() = Some(notify);
            Some(events)
        } else {
            None
        };
        let replacement = if matches!(
            case,
            "restart_replaced" | "restart_lost" | "restart_replaced_exit"
        ) {
            let old = before.clone();
            Some(
                f.storage
                    .transaction(caller(), Lane::Entities, move |u| {
                        u.release_lease(&old.task, &old.lineage, old.epoch)?;
                        let ClaimOutcome::Granted(new) = u.claim_lease(
                            &NewLease {
                                task: old.task,
                                agent: old.agent,
                                run: "replacement-run".into(),
                            },
                            20,
                        )?
                        else {
                            panic!("replacement held")
                        };
                        Ok(new)
                    })
                    .await
                    .unwrap(),
            )
        } else {
            None
        };
        if let Some(replacement) = replacement {
            assert!(replacement.epoch > before.epoch);
            if case == "restart_replaced_exit" {
                let released = release_now(&root.path().join("gate"), *pid, release_by);
                expect_released(released, case, &runtime, &f).await;
                std::thread::sleep(std::time::Duration::from_millis(1500));
            }
            let job = if case == "restart_lost" {
                drop(job);
                None
            } else {
                Some(job)
            };
            if let Some(events) = renewal_events.as_mut() {
                criterion_within("replaced lease renewal refusal", async {
                    loop {
                        if matches!(
                            events.recv().await.expect("supervision event"),
                            SupervisionEvent::AwaitingOriginalExit(_)
                        ) {
                            break;
                        }
                    }
                })
                .await;
                // Keep this aggregate's clock aligned with the SQLite read
                // deadlines used by its remaining cases.
                let released = release_now(&root.path().join("gate"), *pid, release_by);
                expect_released(released, case, &runtime, &f).await;
            }
            if let Some(job) = job {
                let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    matches!(outcome.as_ref(), Err(Error::Store(StoreError::StaleEpoch))),
                    "{outcome:?}"
                );
            }
            let report = tokio::time::timeout(std::time::Duration::from_secs(10), runtime.drain())
                .await
                .unwrap();
            assert_eq!(report.failed, 1, "{report:?}");
            assert!(work.is_idle());
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.read_lease("tsk_review01").await.unwrap(),
                Some(replacement)
            );
            let Entity::Run(run) = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap()
                .entity
            else {
                panic!()
            };
            assert_eq!(run.status, RunStatus::Running);
            drop(view);
            let mut fresh = request;
            fresh.key.push_str("-new");
            assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
            assert_eq!(runtime.shutdown().await.failed, 1);
            let (intent, done_at) = startup_stop.expect("restart case");
            assert_stopped_once(f.storage.as_ref(), &stops, intent, done_at).await;
            f.sqlite.as_ref().unwrap().close().await.unwrap();
            eprintln!(
                "BOUND_NATIVE {case} original_reaped=true replacement_untouched=true no_finish=true stopped=true"
            );
            return;
        }
        // A wall-clock jump beyond the old expiry simulates elapsed wake ordering;
        // it is not a claim of physical suspend or restore qualification.
        let wake = clock.advance_ms(300_000);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let current = f
                    .storage
                    .read(caller())
                    .await
                    .unwrap()
                    .read_lease("tsk_review01")
                    .await
                    .unwrap()
                    .unwrap();
                if current.expires_at == wake + orch_core::store::leases::LEASE_MS {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(before.expires_at < wake);
        if case == "restart_chatter" {
            std::fs::write(root.path().join("stop-output"), b"stop").unwrap();
        }
        if case == "restart_cancel" {
            drop(job);
            assert!(runtime.cancel("tsk_review01").await);
        } else {
            let gate = root.path().join("gate");
            let released = if case == "restart_chatter" {
                // Keep draining stdout while the child reaches the FIFO reader.
                release_draining(&gate, *pid, release_by).await
            } else {
                release_now(&gate, *pid, release_by)
            };
            expect_released(released, case, &runtime, &f).await;
            if case == "restart_exit_race" {
                // Withhold only this current-thread executor. The actual child
                // completes independently before both EOF and tick are serviced.
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while orch_infra::clock::observe_local_process(*pid).is_ok() {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "original child did not exit"
                    );
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                assert!(root.path().join("after-gate").exists());
                std::thread::sleep(std::time::Duration::from_millis(1500));
            }
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(
                    result.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{result:?}"
            );
        }
        let report = tokio::time::timeout(super::HANG_GUARD, runtime.drain())
            .await
            .expect("drain");
        assert_eq!(report.failed, 0, "{report:?}");
        assert_eq!(report.restart_remaining, 0);
        assert!(work.is_idle());
        let view = f.storage.read(caller()).await.unwrap();
        assert!(view.read_leases().await.unwrap().is_empty());
        let Entity::Run(run) = view
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!()
        };
        assert_eq!(
            run.status,
            if case == "restart_cancel" {
                RunStatus::Cancelled
            } else {
                RunStatus::Succeeded
            }
        );
        drop(view);
        if matches!(case, "restart_exit_race" | "restart_chatter") {
            let before_replay = f
                .storage
                .read(caller())
                .await
                .unwrap()
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap();
            let replay = runtime
                .dispatch(request)
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(replay.as_ref(), Ok(Outcome::Replay(_))),
                "{replay:?}"
            );
            let view = f.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.get(EntityKind::Run, "run_0000001").await.unwrap(),
                before_replay
            );
            assert!(view.read_leases().await.unwrap().is_empty());
            assert!(root.path().join("after-gate").exists());
        }
        let report = tokio::time::timeout(super::HANG_GUARD, runtime.shutdown())
            .await
            .expect("shutdown");
        assert_eq!(report.failed, 0, "{report:?}");
        let (intent, done_at) = startup_stop.expect("restart case");
        assert_stopped_once(f.storage.as_ref(), &stops, intent, done_at).await;
        f.sqlite.as_ref().unwrap().close().await.unwrap();
        eprintln!(
            "BOUND_NATIVE {case} original_binding=true renewed_after_old_utc_expiry=true same_child=true reaped=true"
        );
        return;
    }
    watch.stage.set("storage entry");
    let mut completion = std::pin::pin!(job.wait());
    let early = tokio::select! {
        () = storage.entered.notified() => None,
        outcome = &mut completion => Some(outcome),
    };
    let working = root.path().join(".orchestry/workspaces/tsk_review01");
    if refuse_publication {
        let outcome = early
            .expect("refused publication must never signal entry")
            .unwrap();
        // The refused publication fails the start once its child is reaped,
        // and the finish settles that failed run (E753 O-1): the run carries
        // the refusal, and no worker failure remains.
        assert!(
            matches!(outcome.as_ref(), Ok(Outcome::Finished(_))),
            "expected a settled failed start, got {outcome:?}"
        );
        assert!(work.is_idle() && !working.join("marker").exists());
        let view = f.storage.read(caller()).await.unwrap();
        let Entity::Run(run) = view
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!("run row")
        };
        assert_eq!(run.status, RunStatus::Failed);
        assert!(
            run.error
                .as_deref()
                .is_some_and(|error| error.ends_with("overloaded")),
            "{run:?}"
        );
        drop(view);
        runtime.shutdown().await;
        f.sqlite.as_ref().unwrap().close().await.unwrap();
        return;
    }
    assert!(
        early.is_none(),
        "{case} {refusal:?} finished before the Running publication receipt: {early:?}"
    );
    if matches!(
        case,
        "cancel_persist"
            | "cancel_before_merge"
            | "criteria_writer_race"
            | "criteria_finish_race"
            | "empty_finish_race"
    ) {
        let token = runtime
            .cancels
            .lock()
            .unwrap()
            .get("tsk_review01")
            .unwrap()
            .clone();
        *storage.metadata_fault.lock().unwrap() = Some(MetadataFault {
            at: if case == "criteria_finish_race" {
                2
            } else if case == "empty_finish_race" || case == "cancel_before_merge" {
                1
            } else {
                0
            },
            cancel: if case == "criteria_writer_race"
                || case == "criteria_finish_race"
                || case == "empty_finish_race"
            {
                None
            } else {
                Some(token)
            },
        });
    }
    storage.release.notify_one();
    if gated {
        appeared(&root.path().join("criteria-ready")).await;
    }
    if case == "cancel_between_criteria" {
        *storage.cancel_on_read.lock().unwrap() = Some(
            runtime
                .cancels
                .lock()
                .unwrap()
                .get("tsk_review01")
                .unwrap()
                .clone(),
        );
        std::fs::write(root.path().join("gate"), b"continue\n").unwrap();
    }
    if case == "stale_criteria" {
        f.storage
            .transaction(caller(), Lane::Entities, |u| {
                let row = u.get(EntityKind::Task, "tsk_review01")?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    panic!()
                };
                task.review_criteria = Some(vec![
                    orch_domain::ReviewCriterion::Lint,
                    orch_domain::ReviewCriterion::TestPass,
                ]);
                u.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        std::fs::write(root.path().join("gate"), b"continue\n").unwrap();
    }
    let released = if case == "post_cancel" {
        assert_marker_payload(&working.join("marker"), b"x").await;
        let supervised = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(supervised) = runtime.supervision("tsk_review01") {
                    break supervised;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("original child is supervised");
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_lease("tsk_review01").await.unwrap(),
            Some(supervised.lease)
        );
        let run = view
            .get(EntityKind::Run, &supervised.run)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(run.entity, Entity::Run(run) if run.status == RunStatus::Running));
        Some((
            supervised.run,
            run.revision,
            storage.entities.load(Ordering::SeqCst),
        ))
    } else {
        None
    };
    if case == "cancel_criteria" || case == "post_cancel" {
        assert!(runtime.cancel("tsk_review01").await);
    }
    if case == "merge_admitted" {
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            merge_gate.entered.notified(),
        )
        .await
        .unwrap();
        assert!(
            !runtime.cancel("tsk_review01").await,
            "cancel cannot claim it undid an admitted irreversible merge"
        );
        merge_gate.release.notify_one();
    }
    let criterion_record = if let Some((_, arrival, observed, proceed)) = &mut criterion_probe
        && case != "criterion_capture_failure"
    {
        criterion_within("previous original reaped before criterion", arrival)
            .await
            .unwrap();
        assert!(work.is_idle());
        // Close and explicitly replace the sender so it can be consumed once.
        let (dummy, _) = oneshot::channel();
        std::mem::replace(proceed, dummy).send(()).unwrap();
        let (record, _) = criterion_within("criterion original record", observed)
            .await
            .unwrap();
        Some(record)
    } else {
        None
    };
    let durable = if awaiting_proof {
        let view = f.storage.read(caller()).await.unwrap();
        Some((
            view.get(EntityKind::Task, &request.task)
                .await
                .unwrap()
                .unwrap(),
            view.get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap(),
            view.read_lease(&request.task).await.unwrap().unwrap(),
        ))
    } else {
        None
    };
    let before_retry = if retry_boundary {
        appeared(&working.join("marker")).await;
        let view = f.storage.read(caller()).await.unwrap();
        let task = view
            .get(EntityKind::Task, "tsk_review01")
            .await
            .unwrap()
            .unwrap();
        let run = view
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .unwrap();
        let lease = view
            .read_lease("tsk_review01")
            .await
            .unwrap()
            .expect("live exact lease");
        assert!(matches!(&run.entity, Entity::Run(run) if run.status == RunStatus::Running));
        assert!(matches!(&task.entity, Entity::Task(task) if task.attempts < task.max_attempts));
        let writes = storage.entities.load(Ordering::SeqCst);
        drop(view);
        if case.ends_with("_addition") {
            clock.set_ms(i64::MAX - 5);
        }
        if !times_out {
            std::fs::write(root.path().join("gate"), b"continue\n").unwrap();
        }
        Some((task, run, lease, writes))
    } else {
        None
    };
    watch.stage.set("completion outcome");
    let outcome = criterion_within("completion outcome", completion)
        .await
        .unwrap();
    watch.stage.set("drain");
    let report = runtime.drain().await;
    if let (Some(fault), Some(wire), Some(spool)) = (refusal, refusal_wire, refusal_spool) {
        use crate::container::finish_spool::port::SpoolError;

        watch.stage.set("settlement reads");
        let parked = matches!(fault, CompletionRefusal::EffectsTraverseAfterCounterPark);
        let view = f.storage.read(caller()).await.unwrap();
        let row = view
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .unwrap();
        let Entity::Run(run) = row.entity else {
            panic!()
        };
        assert_eq!(
            run.status,
            if parked {
                RunStatus::Running
            } else {
                RunStatus::Succeeded
            },
            "{fault:?}"
        );
        assert_eq!(
            view.read_lease("tsk_review01").await.unwrap().is_some(),
            parked,
            "{fault:?}"
        );
        let row = view
            .get(EntityKind::Task, "tsk_review01")
            .await
            .unwrap()
            .unwrap();
        let Entity::Task(task) = row.entity else {
            panic!()
        };
        assert_eq!(
            task.status,
            if parked {
                TaskStatus::InProgress
            } else {
                TaskStatus::Review
            },
            "{fault:?}"
        );
        assert!(
            view.read_pending_intents(0, 100)
                .await
                .unwrap()
                .iter()
                .all(|intent| {
                    !matches!(
                        intent.payload,
                        orch_core::store::intents::IntentPayload::WorkspaceRemove { .. }
                    )
                }),
            "{fault:?}"
        );
        drop(view);
        if let CompletionRefusal::Criteria(position) = fault {
            assert!(
                matches!(outcome.as_ref(), Err(Error::Completion {
                primary, finish: Disposition::Committed, cleanup: None
            }) if rq7::is_effects_refusal(primary)),
                "{fault:?}: {outcome:?}"
            );
            let launches =
                std::fs::read(root.path().join("e266-launches")).map_or(0, |bytes| bytes.len());
            assert_eq!(launches, [0, 0, 0, 1, 1, 2][position], "{fault:?}");
        } else {
            let wanted = if matches!(fault, CompletionRefusal::EffectsReplyClosed) {
                FinishFailure::Stopped
            } else {
                FinishFailure::Spool(SpoolError::Unavailable)
            };
            assert!(
                matches!(outcome.as_ref(), Err(Error::Finish { failure, primary: Some(primary) })
                if *failure == wanted && rq7::is_effects_refusal(primary)),
                "{fault:?}: {outcome:?}"
            );
        }
        let persisted = spool.last_persist.lock().unwrap().clone().unwrap();
        assert_eq!(persisted.outcome.status, RunStatus::Succeeded, "{fault:?}");
        assert!(!persisted.policy.remove_workspace, "{fault:?}");
        assert_eq!(wire.submissions.load(Ordering::SeqCst), 1, "{fault:?}");
        assert_eq!(
            wire.callbacks.load(Ordering::SeqCst),
            usize::from(!parked),
            "{fault:?}"
        );
        assert_eq!(
            spool.ack_ok.load(Ordering::SeqCst),
            usize::from(!parked),
            "{fault:?}"
        );
        assert_eq!(report.failed, 1, "{fault:?}: {report:?}");
        assert!(
            work.is_idle() && working.join("marker").is_file(),
            "{fault:?}"
        );
        eprintln!(
            "E266 real worker {fault:?}: {outcome:?}, submitted Succeeded, durable {:?}, task {:?}, original child reaped",
            run.status, task.status
        );
        watch.stage.set("shutdown");
        runtime.shutdown().await;
        watch.stage.set("storage close");
        f.sqlite.as_ref().unwrap().close().await.unwrap();
        return;
    }
    if let Some((task, run, lease, writes)) = before_retry {
        let view = f.storage.read(caller()).await.unwrap();
        let after_run = view
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .unwrap();
        let after_lease = view.read_lease("tsk_review01").await.unwrap();
        let retry = view.read_retry("tsk_review01").await.unwrap();
        assert!(work.is_idle(), "{case}: original child exited");
        assert!(
            working.join("marker").is_file(),
            "{case}: workspace remains"
        );
        assert!(
            view.read_pending_intents(0, 100)
                .await
                .unwrap()
                .iter()
                .all(|intent| !matches!(
                    intent.payload,
                    orch_core::store::intents::IntentPayload::WorkspaceRemove { .. }
                )),
            "{case}: no disposal intent"
        );
        assert_eq!(runtime.continuations.disposals.len(), 0, "{case}");
        use orch_core::clock::Clock as _;
        if case.ends_with("_legal") {
            let status = if times_out {
                RunStatus::TimedOut
            } else {
                RunStatus::Failed
            };
            assert!(
                matches!(
                    outcome.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{case}: {outcome:?}"
            );
            assert!(
                matches!(after_run.entity, Entity::Run(run) if run.status == status),
                "{case}"
            );
            assert!(after_lease.is_none(), "{case}");
            assert_eq!(
                retry.expect("legal retry").due_at,
                clock.now_ms() + 100,
                "{case}"
            );
            assert_eq!(
                storage.entities.load(Ordering::SeqCst) - writes,
                1,
                "{case}"
            );
            assert_eq!(spool.submissions.load(Ordering::SeqCst), 1, "{case}");
        } else {
            assert!(
                matches!(
                    outcome.as_ref(),
                    Err(Error::Store(StoreError::CounterExhausted))
                ),
                "{case}: {outcome:?}"
            );
            assert_eq!(report.failed, 1, "{case}: {report:?}");
            assert!(runtime.admission_failed(), "{case}");
            assert_eq!(
                spool.submissions.load(Ordering::SeqCst),
                0,
                "{case}: nothing submitted"
            );
            assert_eq!(
                storage.entities.load(Ordering::SeqCst),
                writes,
                "{case}: no finish write"
            );
            assert_eq!(after_run, run, "{case}: exact run");
            assert_eq!(after_lease, Some(lease), "{case}: exact claim lease");
            assert_eq!(
                view.get(EntityKind::Task, "tsk_review01").await.unwrap(),
                Some(task),
                "{case}: exact task"
            );
            assert!(retry.is_none(), "{case}");
        }
        drop(view);
        runtime.shutdown().await;
        return;
    }
    if disposal_park {
        if let Some(workspace) = &merge_gate.block_admin_removal {
            assert!(
                rq15::absent(workspace),
                "production removed the workspace name"
            );
            assert!(rq15::absent(&workspace.join("criteria-marker")));
            let errors = merge_gate.cleanup_errors.lock().unwrap();
            let [first, second, third] = errors.as_slice() else {
                panic!("three checked cleanup errors: {errors:?}");
            };
            assert!(first.contains("phase 3 admin contents"), "{first}");
            for error in [second, third] {
                assert!(
                    error.contains("missing directory with a recorded ref"),
                    "{error}"
                );
            }
        }
        // RQ-8: B:1856-1858 through the real worker. The disposal parks, the
        // flag makes the worker answer ParkedDisposal (not Fatal), and an
        // explicit resolution then retires the same ticket.
        let Err(Error::Completion {
            primary,
            finish: Disposition::Committed,
            cleanup: None,
        }) = outcome.as_ref()
        else {
            panic!("{outcome:?}")
        };
        let expected = if after_name {
            "missing directory with a recorded ref"
        } else {
            "synthetic native cleanup refusal"
        };
        assert!(primary.to_string().contains(expected), "{primary}");
        assert_eq!(
            merge_gate.cleanups.load(Ordering::SeqCst),
            3,
            "three attempts"
        );
        assert_eq!(report.failed, 0, "{report:?}");
        assert!(
            !runtime.admission_failed(),
            "a parked disposal is not a fatal worker failure"
        );
        assert_eq!(report.pending_disposals, 1, "{report:?}");
        let intent = runtime
            .finish
            .workspace_intent("run_0000001")
            .await
            .expect("ticket");
        if after_name {
            let snapshot = f.storage.read(caller()).await.unwrap();
            assert_eq!(
                snapshot.read_intent(intent.id).await.unwrap(),
                Some(intent.clone())
            );
            assert!(intent.done_at.is_none());
            assert!(snapshot.read_lease("tsk_review01").await.unwrap().is_none());
            let task = snapshot
                .get(EntityKind::Task, "tsk_review01")
                .await
                .unwrap()
                .unwrap();
            let Entity::Task(task) = task.entity else {
                panic!("task row")
            };
            let branch = task.proof.unwrap().branch.unwrap();
            drop(snapshot);
            let admin = root.path().join(".git/worktrees/tsk_review01");
            assert!(admin.join("HEAD").is_file(), "administration retained");
            let reference = format!("refs/heads/{branch}");
            git(root.path(), &["show-ref", "--verify", &reference]);
            assert!(
                runtime
                    .resolve_disposal("run_0000001", intent.id)
                    .await
                    .unwrap()
                    .wait()
                    .await
                    .is_err()
            );
            assert_eq!(merge_gate.cleanups.load(Ordering::SeqCst), 4);
            assert_eq!(
                runtime.finish.workspace_intent("run_0000001").await,
                Some(intent.clone())
            );
            assert_eq!(runtime.drain().await.pending_disposals, 1);
            git(root.path(), &["worktree", "prune", "--expire", "now"]);
            git(root.path(), &["branch", "-D", &branch]);
            assert!(rq15::absent(&admin));
        }
        merge_gate.cleanup_fails.store(0, Ordering::SeqCst);
        runtime
            .resolve_disposal("run_0000001", intent.id)
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            runtime.drain().await.pending_disposals,
            0,
            "the same ticket retired"
        );
        assert!(
            runtime
                .finish
                .workspace_intent("run_0000001")
                .await
                .is_none()
        );
        let snapshot = f.storage.read(caller()).await.unwrap();
        assert!(
            snapshot
                .read_intent(intent.id)
                .await
                .unwrap()
                .unwrap()
                .done_at
                .is_some()
        );
        runtime.shutdown().await;
        return;
    }
    if let Some((before_task, before_run, before_lease)) = durable {
        let Err(Error::Reap { primary, cleanup }) = outcome.as_ref() else {
            panic!("criterion reported ahead of definitive reap: {outcome:?}");
        };
        let unresolved = ReapUnresolved::of(cleanup).expect("original criterion proof");
        assert_eq!(
            unresolved.state,
            orch_infra::process::held::Completion::Pending
        );
        let record = criterion_record.as_ref().unwrap();
        assert_eq!(
            record.settlement(),
            LaunchSettlement::Uncertain {
                pid: Some(unresolved.identity.pid),
                state: orch_infra::process::held::Completion::Pending,
            }
        );
        if case == "criterion_stream_error_pending" {
            assert_eq!(primary.as_deref(), Some("synthetic stream item error"));
        }
        if case == "criterion_output_limit_pending" {
            assert!(
                criterion_probe
                    .as_ref()
                    .unwrap()
                    .0
                    .seams
                    .criterion_output_exceeded
                    .load(Ordering::Acquire)
            );
        }
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(
            view.get(EntityKind::Task, &request.task).await.unwrap(),
            Some(before_task)
        );
        assert_eq!(
            view.get(EntityKind::Run, "run_0000001").await.unwrap(),
            Some(before_run)
        );
        assert_eq!(
            view.read_lease(&request.task).await.unwrap(),
            Some(before_lease)
        );
        assert!(
            !view
                .read_events("run_0000001", 0, 1000)
                .await
                .unwrap()
                .iter()
                .any(|row| row.event.event_type == orch_domain::RunEventType::CommandRun)
        );
        drop(view);
        assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
        assert_eq!(
            criterion_probe
                .as_ref()
                .unwrap()
                .0
                .seams
                .finish_submissions
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(report.failed, 0);
        assert!(!root.path().join("criteria-marker").exists());
        faults.resume_reap();
        let settled = record
            .settle_within(std::time::Duration::from_secs(10))
            .await;
        assert!(
            matches!(settled, LaunchSettlement::Reaped(_)),
            "{settled:?}"
        );
        assert!(work.is_idle());
        assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
        runtime.shutdown().await;
        f.sqlite.as_ref().unwrap().close().await.unwrap();
        return;
    }
    if case == "criterion_collector_exhaustion" {
        assert!(matches!(
            criterion_record.as_ref().unwrap().settlement(),
            LaunchSettlement::Reaped(_)
        ));
        assert!(
            matches!(outcome.as_ref(), Err(Error::Completion { primary, finish: Disposition::Committed, cleanup: None })
            if matches!(primary.as_ref(), Error::Store(StoreError::CounterExhausted)))
        );
        assert_eq!(spool.submissions.load(Ordering::SeqCst), 1);
    }
    if case == "criterion_capture_failure" {
        assert!(
            matches!(outcome.as_ref(), Err(Error::Completion { primary, finish: Disposition::Committed, cleanup: None })
            if matches!(primary.as_ref(), Error::Store(StoreError::Backend(cause))
                if cause.to_string() == "synthetic capture refusal"))
        );
        let (_, arrival, _, _) = criterion_probe.as_mut().unwrap();
        assert!(matches!(
            arrival.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(spool.submissions.load(Ordering::SeqCst), 1);
        assert!(!root.path().join("criteria-marker").exists());
    }
    if case.starts_with("cancel_") || case == "post_cancel" {
        assert!(
            !root.path().join("marker").exists(),
            "cancellation acknowledged before completion still merged {case}/{kind}"
        );
    }
    assert_eq!(
        report.failed,
        usize::from(matches!(
            case,
            "criteria_writer_race" | "criterion_capture_failure" | "criterion_collector_exhaustion"
        )),
        "{case}/{kind}: {outcome:?} {report:?}"
    );
    let view = f.storage.read(caller()).await.unwrap();
    let row = view
        .get(EntityKind::Task, "tsk_review01")
        .await
        .unwrap()
        .unwrap();
    let Entity::Task(task) = row.entity else {
        panic!()
    };
    let terminal = view
        .get(EntityKind::Run, "run_0000001")
        .await
        .unwrap()
        .unwrap();
    if let Some((run, revision, previous_writes)) = released {
        assert!(
            matches!(
                outcome.as_ref(),
                Ok(Outcome::Finished(Disposition::Committed))
            ),
            "X4b: late cancellation suppressed the original finish: {outcome:?}"
        );
        assert_eq!(run, "run_0000001");
        assert_eq!(terminal.revision, revision.next().unwrap());
        assert_eq!(storage.entities.load(Ordering::SeqCst), previous_writes + 1);
        assert_eq!(report.completed, 1);
        assert_eq!(runtime.finish.report().await.removed, 1);
        assert!(runtime.supervision("tsk_review01").is_none());
        assert!(
            work.is_idle(),
            "original child must be reaped before settlement"
        );
        assert!(!root.path().join("after-gate").exists());
        eprintln!(
            "X4b: released child entered once, then cancelled and reaped; one finish and spool removal"
        );
    }
    let Entity::Run(run) = terminal.entity else {
        panic!()
    };
    if case == "criterion_capture_failure" {
        assert_eq!(run.status, RunStatus::Succeeded);
        assert_eq!(task.status, TaskStatus::Review);
    }

    let cancelled = case.starts_with("cancel_") || case == "post_cancel";
    let expected = if case == "failure_retry" {
        TaskStatus::Retrying
    } else if case == "failure_final" {
        TaskStatus::Failed
    } else if cancelled {
        TaskStatus::Cancelled
    } else if case == "criterion_output" || case == "criterion_stderr" || case == "merge_admitted" {
        TaskStatus::Done
    } else {
        TaskStatus::Review
    };
    assert_eq!(
        task.status, expected,
        "{case}/{kind}: task={task:?} run={run:?}"
    );
    assert_eq!(
        run.status,
        if case.starts_with("failure_") {
            RunStatus::Failed
        } else if case == "post_cancel" {
            RunStatus::Cancelled
        } else {
            RunStatus::Succeeded
        }
    );
    assert_eq!(
        view.read_retry("tsk_review01").await.unwrap().is_some(),
        case == "failure_retry"
    );
    assert!(view.read_leases().await.unwrap().is_empty());
    if case == "merge_admitted" {
        assert_eq!(std::fs::read(root.path().join("marker")).unwrap(), b"x");
    }
    if matches!(
        case,
        "criterion_capture_failure" | "criterion_collector_exhaustion"
    ) {
        assert_eq!(
            task.review_criteria,
            Some(vec![orch_domain::ReviewCriterion::Lint])
        );
        assert!(task.review_results.is_none());
        assert!(!root.path().join("criteria-marker").exists());
        assert!(
            !view
                .read_events("run_0000001", 0, 1000)
                .await
                .unwrap()
                .iter()
                .any(|row| row.event.event_type == orch_domain::RunEventType::CommandRun)
        );
    }
    if case == "criterion_stream_error" {
        let report = task.review_results.as_ref().unwrap();
        assert_eq!(report.len(), 1);
        assert!(!report[0].passed);
        assert_eq!(report[0].output, "synthetic stream item error");
        assert!(matches!(
            criterion_record.as_ref().unwrap().settlement(),
            LaunchSettlement::Reaped(_)
        ));
    }
    if case == "criterion_output" {
        let output = &task.review_results.as_ref().unwrap()[0].output;
        assert!(
            output.contains("criterion-λ") && output.contains("stderr-雪"),
            "{output:?}"
        );
    }
    if case.ends_with("_limit") {
        let result = &task.review_results.as_ref().unwrap()[0];
        assert!(!result.passed);
        assert!(result.output.chars().count() <= crate::review_runner::MAX_RESULT_OUTPUT_CHARS);
    }
    if matches!(
        case,
        "stale_criteria" | "criteria_writer_race" | "criteria_finish_race" | "empty_finish_race"
    ) {
        assert!(task.review_results.is_none());
    }
    if case == "criterion_stderr" {
        assert!(
            task.review_results.as_ref().unwrap()[0]
                .output
                .contains("stderr-雪")
        );
    }
    if case == "cancel_between_criteria" {
        let results = task.review_results.as_ref().unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].criterion, orch_domain::ReviewCriterion::Lint);
        assert!(results[0].passed);
    }
    if cancelled {
        assert!(
            !root.path().join("marker").exists(),
            "cancelled completion merged {case}/{kind}"
        );
        assert!(!root.path().join("criteria-marker").exists());
    }
    drop(view);
    assert!(work.is_idle());
    if case == "replay" {
        for policy in ["dependency", "agent", "goal", "scope"] {
            f.storage
                .transaction(caller(), Lane::Entities, move |u| {
                    let row = u.get(EntityKind::Task, "tsk_review01")?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!()
                    };
                    if policy == "dependency" {
                        let mut other = orch_core::test_support::make_task();
                        other.id = "tsk_dep01".into();
                        other.status = TaskStatus::Todo;
                        u.create(Entity::Task(Box::new(other)))?;
                        task.depends_on = vec!["tsk_dep01".into()];
                    }
                    if policy == "agent" {
                        let a = u.get(EntityKind::Agent, "agent")?.unwrap();
                        let Entity::Agent(mut agent) = a.entity else {
                            panic!()
                        };
                        agent.status = orch_domain::AgentStatus::Running;
                        agent.current_task = Some("other".into());
                        u.update(Entity::Agent(agent), a.revision)?;
                    }
                    if policy == "goal" {
                        u.create(Entity::Goal(Box::new(orch_domain::Goal {
                            id: "goal".into(),
                            title: "synthetic".into(),
                            description: String::new(),
                            status: orch_domain::GoalStatus::Paused,
                            assignee: None,
                            created_at: "synthetic".into(),
                            updated_at: None,
                        })))?;
                        task.goal_id = Some("goal".into());
                    }
                    if policy == "scope" {
                        task.scope = Some(vec!["replay/**".into()]);
                        let mut other = orch_core::test_support::make_task();
                        other.id = "tsk_scope01".into();
                        other.status = TaskStatus::InProgress;
                        other.scope = task.scope.clone();
                        u.create(Entity::Task(Box::new(other)))?;
                    }
                    u.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })
                .await
                .unwrap();
            let result = runtime
                .dispatch(request.clone())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(result.as_ref(),Ok(Outcome::Replay(Some(run))) if run=="run_0000001"),
                "{policy}: {result:?}"
            );
            assert_eq!(runtime.drain().await.failed, 0);
        }
        let mut mismatch = request;
        mismatch.explicit = true;
        let result = runtime
            .dispatch(mismatch)
            .await
            .err()
            .expect("mismatched body must refuse before admission");
        assert!(
            matches!(&result,Error::Start(error) if matches!(error.as_ref(),StartError::RequestKeyConflict)),
            "{result:?}"
        );
        runtime.drain().await;
    }
    runtime.shutdown().await;
    if let Some(sql) = &f.sqlite {
        sql.close().await.unwrap();
    }
    eprintln!("REVIEW_REGRESSION case={case} kind={kind} native=true reaped=true");
}

#[test]
fn renewal_failure_keeps_typed_primary_and_cleanup() {
    for adapter in [None, Some("adapter diagnostic".to_owned())] {
        let error = reap_failure(
            Some(StoreError::StaleEpoch),
            adapter.clone(),
            orch_core::Error::other("cleanup unavailable"),
        );
        let diagnostic = format!("{error:?}");
        assert!(
            diagnostic.contains("StaleEpoch"),
            "typed primary lost: {diagnostic}"
        );
        assert!(
            diagnostic.contains("cleanup unavailable"),
            "cleanup lost: {diagnostic}"
        );
        if let Some(ref adapter) = adapter {
            assert!(diagnostic.contains(adapter));
        }
        let Error::RenewalReap {
            primary,
            adapter: retained,
            cleanup,
        } = error
        else {
            panic!("{diagnostic}")
        };
        assert!(matches!(*primary, StoreError::StaleEpoch));
        assert_eq!(retained, adapter);
        assert!(cleanup.to_string().contains("cleanup unavailable"));
    }
    let error = reap_failure(
        None,
        Some("adapter failure".into()),
        orch_core::Error::other("cleanup"),
    );
    assert!(matches!(
        error,
        Error::Reap {
            primary: Some(_),
            ..
        }
    ));
}

// Injects only the mail acknowledgment: the first daemon-owned Entities write
// of a Running run. Every other write passes through.
struct MailFault {
    inner: Arc<dyn Storage>,
    mode: &'static str,
    calls: AtomicUsize,
}
#[async_trait::async_trait]
impl Storage for MailFault {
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
        if lane != Lane::Entities {
            return self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
        }
        let view = self.inner.read(caller.clone()).await?;
        let running = matches!(view.get(EntityKind::Run, "run_0000001").await?,
            Some(Record {entity: Entity::Run(run), ..}) if run.status == RunStatus::Running);
        drop(view);
        if !running
            || self
                .calls
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
        {
            return self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
        }
        if self.mode == "before" {
            return Err(StoreError::Backend(orch_core::Error::other(
                "mail before callback",
            )));
        }
        if self.mode == "replace" || self.mode == "stale" || self.mode == "late" {
            let mode = self.mode;
            self.inner
                .transaction(caller.clone(), lane, move |u| {
                    if mode == "stale" {
                        let row = u.get(EntityKind::Agent, "mail-agent")?.unwrap();
                        let Entity::Agent(mut agent) = row.entity else {
                            panic!()
                        };
                        agent.current_task = Some("another-task".into());
                        u.update(Entity::Agent(agent), row.revision)?;
                    } else {
                        let row = u.get(EntityKind::Message, "msg_mail_original")?.unwrap();
                        let Entity::Message(mut message) = row.entity else {
                            panic!()
                        };
                        message.body = "replacement not in original prompt".into();
                        if mode == "late" {
                            message.id = "msg_mail_later".into();
                            u.create(Entity::Message(message))?;
                        } else {
                            u.update(Entity::Message(message), row.revision)?;
                        }
                    }
                    Ok(())
                })
                .await?;
        }
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await?;
        if self.mode == "after" {
            return Err(StoreError::Backend(orch_core::Error::other(
                "mail after callback",
            )));
        }
        Ok(())
    }
}

#[tokio::test]
async fn independent_mail_write_failure_gates_admission_with_native_custody_retained() {
    mailbox_faults("sqlite", Some(false)).await;
    mailbox_faults("sqlite", Some(true)).await;
}

async fn mailbox_faults(kind: &str, unresolved: Option<bool>) {
    let modes: &[_] = if unresolved.is_some() {
        &["before"]
    } else {
        &["before", "after", "stale", "replace", "late"]
    };
    for &mode in modes {
        let f = Fixture::new(kind).await;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let lineage = f
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_mail0001".into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                u.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "mail-agent".into();
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some(if unresolved.is_some() {
                    "exec /bin/sleep 30".into()
                } else {
                    "printf mailbox-output".into()
                });
                u.create(Entity::Agent(Box::new(agent)))?;
                u.create(Entity::Message(Box::new(orch_domain::Message {
                    id: "msg_mail_original".into(),
                    channel: orch_domain::MessageChannel::Direct,
                    from_agent_id: "sender".into(),
                    to_agent_id: Some("mail-agent".into()),
                    subject: "subject".into(),
                    body: "original prompt body".into(),
                    created_at: "2025-01-01T00:00:00.000Z".into(),
                    expires_at: None,
                    status: orch_domain::MessageStatus::Pending,
                    delivered_at: None,
                    team_id: None,
                    reply_to: None,
                })))?;
                let ClaimOutcome::Granted(lease) = u.claim_lease(
                    &NewLease {
                        task: "probe".into(),
                        agent: "probe".into(),
                        run: "probe".into(),
                    },
                    0,
                )?
                else {
                    panic!()
                };
                u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                Ok(lease.lineage)
            })
            .await
            .unwrap();
        let storage = Arc::new(MailFault {
            inner: f.storage.clone(),
            mode,
            calls: AtomicUsize::new(0),
        });
        let (manager, work, _seal) = crate::container::held_launch::tests::real_returning(
            root.path(),
            unresolved.map(|_| std::time::Duration::from_millis(350)),
        );
        let faults = manager.reap_faults();
        match unresolved {
            Some(true) => faults.lose_proof(),
            Some(false) => faults.inject_inconclusive_wait(),
            None => {}
        }
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
        let runtime = Runtime::new(
            Dependencies {
                storage: storage.clone(),
                caller: caller(),
                scratch: f.scratch.clone(),
                process: manager.clone(),
                factory: Arc::new(factory_for(ports.process, manager, 2)),
                admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                workspace: ports.workspace,
                config: orch_domain::default_config(),
                normal: Some(Arc::new(
                    crate::orchestrator::lifecycle_v2::assembly::TrustedNormalSource {
                        config: Arc::new(orch_infra::storage::FileConfigStore::new(
                            orch_infra::storage::Paths::new(root.path()),
                        )),
                    },
                )),
                inbound: None,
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
        .unwrap();
        let request = Dispatch {
            task: "tsk_mail0001".into(),
            agent: "mail-agent".into(),
            key: "native-mail-fault".into(),
            explicit: false,
        };
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            runtime.dispatch(request.clone()).await.unwrap().wait(),
        )
        .await
        .unwrap()
        .unwrap();
        let failed = matches!(mode, "before" | "after" | "stale");
        if failed {
            let Err(Error::Mail { primary, cleanup }) = response.as_ref() else {
                panic!("{kind}/{mode}: {response:?}")
            };
            if let Some(lost) = unresolved {
                use orch_infra::process::held::{Completion, ReapUnresolved};
                let proof = ReapUnresolved::of(cleanup.as_ref().expect("mail cleanup retained"))
                    .expect("mail retained the original native capability");
                assert_eq!(
                    proof.state,
                    if lost {
                        Completion::Lost
                    } else {
                        Completion::Pending
                    }
                );
                let mut fresh = request.clone();
                fresh.key.push_str("-unrelated");
                fresh.task = "independent".into();
                assert!(matches!(runtime.admit_claim().await, Err(Error::Stopped)));
                assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
                assert_eq!(runtime.drain().await.failed, 1);
                assert!(
                    runtime
                        .take_results()
                        .await
                        .iter()
                        .any(|entry| Arc::ptr_eq(entry, &response))
                );
                faults.resume_reap();
                criterion_within("mail native proof drain", async {
                    while !work.is_idle() || !faults.unproved().is_empty() {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await;
            } else {
                assert!(cleanup.is_none(), "{cleanup:?}");
            }
            if mode == "stale" {
                assert!(matches!(primary.as_ref(), StoreError::StaleEpoch));
            } else {
                assert!(matches!(primary.as_ref(), StoreError::Backend(_)));
            }
        } else {
            assert!(
                matches!(
                    response.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{response:?}"
            );
        }
        assert!(work.is_idle(), "{kind}/{mode}: child definitely reaped");
        let view = f.storage.read(caller()).await.unwrap();
        let row = view
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .unwrap();
        let Entity::Run(run) = &row.entity else {
            panic!()
        };
        assert!(run.prompt.contains("original prompt body"));
        assert!(!run.prompt.contains("replacement not in original prompt"));
        assert!(orch_infra::clock::observe_local_process(run.pid.unwrap()).is_err());
        assert_eq!(
            run.status,
            if failed {
                RunStatus::Running
            } else {
                RunStatus::Succeeded
            }
        );
        assert_eq!(view.read_leases().await.unwrap().len(), usize::from(failed));
        let mail = view
            .get(EntityKind::Message, "msg_mail_original")
            .await
            .unwrap()
            .unwrap();
        let Entity::Message(message) = &mail.entity else {
            panic!()
        };
        let delivered = mode == "after" || mode == "late";
        assert_eq!(
            message.status,
            if delivered {
                orch_domain::MessageStatus::Delivered
            } else {
                orch_domain::MessageStatus::Pending
            }
        );
        assert_eq!(message.delivered_at.is_some(), delivered);
        assert_eq!(
            mail.revision.get(),
            if delivered || mode == "replace" { 2 } else { 1 }
        );
        if mode == "late" {
            assert!(
                matches!(view.get(EntityKind::Message,"msg_mail_later").await.unwrap().unwrap().entity,Entity::Message(m) if m.status==orch_domain::MessageStatus::Pending)
            );
        }
        drop(view);
        assert!(matches!(
            runtime
                .dispatch(request.clone())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Outcome::Replay(_))
        ));
        let view = f.storage.read(caller()).await.unwrap();
        assert_eq!(
            view.get(EntityKind::Run, "run_0000001").await.unwrap(),
            Some(row)
        );
        assert_eq!(
            view.get(EntityKind::Message, "msg_mail_original")
                .await
                .unwrap(),
            Some(mail)
        );
        drop(view);
        assert_eq!(storage.calls.load(Ordering::SeqCst), 1);
        if failed {
            let mut fresh = request;
            fresh.key.push_str("-new");
            assert!(matches!(runtime.dispatch(fresh).await, Err(Error::Stopped)));
        }
        assert_eq!(runtime.shutdown().await.failed, usize::from(failed));
        if let Some(sqlite) = &f.sqlite {
            sqlite.close().await.unwrap();
        }
        eprintln!(
            "NATIVE_MAIL {kind}/{mode} original_snapshot=true reaped=true one_write=true replay_unchanged=true"
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CriterionStop {
    CancelBeforeRelease,
    SilentBeforeRelease,
    AuthorityRefused,
    PreSpawnRefused,
    HoldRefusedAfterLaunch,
    CriterionNativeReplyLost,
    CriterionSetupRefused,
    StartSetupRefused,
    CriterionDeliveryDrop,
    StartDeliveryDrop,
    ReleaseRefused,
    CriterionPhysicalRefused,
    DeliveryCancelled,
    Deadline,
    SupervisionCancelled,
    AgentCancelled,
    StartPreparingCancelled,
    StartNativeLaunchCancelled,
    StartNativeLaunchReapedAfterCancel,
    StartNativeReplyLost,
    StartPreparingHoldRefused,
    StartPreSpawnRefused,
    StartReleaseCancelled,
    StartNativeReleaseRefused,
    StartDeliveryCancelled,
}

impl CriterionStop {
    fn during_start(self) -> bool {
        matches!(
            self,
            Self::StartPreparingCancelled
                | Self::StartPreparingHoldRefused
                | Self::StartNativeLaunchCancelled
                | Self::StartNativeLaunchReapedAfterCancel
                | Self::StartNativeReplyLost
                | Self::StartSetupRefused
                | Self::StartDeliveryDrop
                | Self::StartPreSpawnRefused
                | Self::StartReleaseCancelled
                | Self::StartNativeReleaseRefused
                | Self::StartDeliveryCancelled
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeliveryDrop {
    BeforeSend,
    AfterReceipt,
    CancelAfterReceipt,
    AfterJoin,
    AfterHold,
    PanicAfterHold,
    CollectorExhaustion,
    HandoffLookupRefusal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SetupProof {
    Pending,
    Lost,
    Reaped,
    WorkCancelled,
    WorkTimedOut,
}

#[tokio::test]
async fn ordinary_handoff_lookup_failure_keeps_the_original_watch() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::HandoffLookupRefusal),
    )
    .await;
}

#[tokio::test]
async fn criterion_handoff_lookup_failure_keeps_the_original_watch() {
    criterion_custody_case(
        CriterionStop::CriterionDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::HandoffLookupRefusal),
    )
    .await;
}

#[tokio::test]
async fn ordinary_collector_exhaustion_retains_running_custody() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::CollectorExhaustion),
    )
    .await;
    one("criterion_output", "sqlite").await;
}

#[tokio::test]
async fn ordinary_delivery_parent_drop_after_child_receipt_retains_claim() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::AfterReceipt),
    )
    .await;
}

#[tokio::test]
async fn criterion_delivery_parent_drop_after_child_receipt_retains_claim() {
    criterion_custody_case(
        CriterionStop::CriterionDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::AfterReceipt),
    )
    .await;
}

#[tokio::test]
async fn ordinary_delivery_post_send_cancellation_returns_typed_failure() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::CancelAfterReceipt),
    )
    .await;
}

#[tokio::test]
async fn criterion_delivery_post_send_cancellation_returns_typed_failure() {
    criterion_custody_case(
        CriterionStop::CriterionDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::CancelAfterReceipt),
    )
    .await;
}

#[tokio::test]
async fn ordinary_delivery_parent_drop_before_send_closes_reply() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::BeforeSend),
    )
    .await;
}

#[tokio::test]
async fn criterion_delivery_parent_drop_before_send_closes_reply() {
    criterion_custody_case(
        CriterionStop::CriterionDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::BeforeSend),
    )
    .await;
}

#[tokio::test]
async fn ordinary_delivery_parent_drop_after_join_retains_original() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::AfterJoin),
    )
    .await;
}

#[tokio::test]
async fn criterion_delivery_parent_drop_after_join_retains_original() {
    criterion_custody_case(
        CriterionStop::CriterionDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::AfterJoin),
    )
    .await;
}

#[tokio::test]
async fn ordinary_worker_drop_after_native_creation_never_submits_finish() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::AfterHold),
    )
    .await;
}

#[tokio::test]
async fn criterion_worker_drop_after_native_creation_never_submits_finish() {
    criterion_custody_case(
        CriterionStop::CriterionDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::AfterHold),
    )
    .await;
}

#[tokio::test]
async fn ordinary_worker_panic_after_native_creation_never_submits_finish() {
    criterion_custody_case(
        CriterionStop::StartDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::PanicAfterHold),
    )
    .await;
}

#[tokio::test]
async fn criterion_worker_panic_after_native_creation_never_submits_finish() {
    criterion_custody_case(
        CriterionStop::CriterionDeliveryDrop,
        false,
        None,
        Some(DeliveryDrop::PanicAfterHold),
    )
    .await;
}

#[tokio::test]
async fn ordinary_setup_refusal_with_pending_proof_returns_and_retains_claim() {
    criterion_custody_case(
        CriterionStop::StartSetupRefused,
        false,
        Some(SetupProof::Pending),
        None,
    )
    .await;
}

#[tokio::test]
async fn criterion_setup_refusal_with_pending_proof_returns_and_retains_claim() {
    criterion_custody_case(
        CriterionStop::CriterionSetupRefused,
        false,
        Some(SetupProof::Pending),
        None,
    )
    .await;
}

#[tokio::test]
async fn ordinary_setup_refusal_with_lost_proof_retains_claim() {
    criterion_custody_case(
        CriterionStop::StartSetupRefused,
        false,
        Some(SetupProof::Lost),
        None,
    )
    .await;
}

#[tokio::test]
async fn criterion_setup_refusal_with_lost_proof_retains_claim() {
    criterion_custody_case(
        CriterionStop::CriterionSetupRefused,
        false,
        Some(SetupProof::Lost),
        None,
    )
    .await;
}

#[tokio::test]
async fn ordinary_setup_refusal_with_reaped_proof_settles() {
    criterion_custody_case(
        CriterionStop::StartSetupRefused,
        false,
        Some(SetupProof::Reaped),
        None,
    )
    .await;
}

#[tokio::test]
async fn criterion_setup_refusal_with_reaped_proof_settles() {
    criterion_custody_case(
        CriterionStop::CriterionSetupRefused,
        false,
        Some(SetupProof::Reaped),
        None,
    )
    .await;
}

#[tokio::test]
async fn ordinary_cancel_during_work_admission_before_thread() {
    criterion_custody_case(
        CriterionStop::StartSetupRefused,
        false,
        Some(SetupProof::WorkCancelled),
        None,
    )
    .await;
}

#[tokio::test]
async fn criterion_cancel_during_work_admission_before_thread() {
    criterion_custody_case(
        CriterionStop::CriterionSetupRefused,
        false,
        Some(SetupProof::WorkCancelled),
        None,
    )
    .await;
}

#[tokio::test]
async fn ordinary_work_admission_times_out_before_thread_with_token_open() {
    criterion_custody_case(
        CriterionStop::StartSetupRefused,
        false,
        Some(SetupProof::WorkTimedOut),
        None,
    )
    .await;
}

#[tokio::test]
async fn criterion_work_admission_times_out_before_thread_with_token_open() {
    criterion_custody_case(
        CriterionStop::CriterionSetupRefused,
        false,
        Some(SetupProof::WorkTimedOut),
        None,
    )
    .await;
}

#[tokio::test]
async fn ordinary_start_release_cancellation_retains_custody_without_gating() {
    criterion_custody(CriterionStop::StartReleaseCancelled, false).await;
    criterion_custody(CriterionStop::StartReleaseCancelled, true).await;
}

#[tokio::test]
async fn ordinary_start_cancellation_after_creation_before_handoff_retains_claim() {
    criterion_custody(CriterionStop::StartPreparingCancelled, false).await;
}

#[tokio::test]
async fn ordinary_start_cancellation_while_native_reply_is_blocked_retains_claim() {
    criterion_custody(CriterionStop::StartNativeLaunchCancelled, false).await;
}

#[tokio::test]
async fn ordinary_start_cancel_settles_once_original_reap_arrives_after_claim_gate_releases() {
    criterion_custody(CriterionStop::StartNativeLaunchReapedAfterCancel, false).await;
}

#[tokio::test]
async fn ordinary_start_lost_native_reply_retains_original_claim_and_reap() {
    criterion_custody(CriterionStop::StartNativeReplyLost, false).await;
}

#[tokio::test]
async fn ordinary_start_hold_refusal_without_launch_marker_retains_claim() {
    criterion_custody(CriterionStop::StartPreparingHoldRefused, false).await;
}

#[tokio::test]
async fn ordinary_start_proven_no_launch_settles_claim() {
    criterion_custody(CriterionStop::StartPreSpawnRefused, false).await;
}

#[tokio::test]
async fn ordinary_start_physical_refusal_bounds_cleanup_while_advisory_open() {
    criterion_custody(CriterionStop::StartNativeReleaseRefused, false).await;
}

#[tokio::test]
async fn ordinary_start_delivery_cancellation_retains_custody_without_gating() {
    criterion_custody(CriterionStop::StartDeliveryCancelled, false).await;
    criterion_custody(CriterionStop::StartDeliveryCancelled, true).await;
}

#[tokio::test]
async fn criterion_pre_release_cancellation_retains_both_abort_results() {
    criterion_custody(CriterionStop::CancelBeforeRelease, false).await;
    criterion_custody(CriterionStop::CancelBeforeRelease, true).await;
}

#[tokio::test]
async fn criterion_silent_first_abort_drives_continuation_and_retains_proof() {
    criterion_custody(CriterionStop::SilentBeforeRelease, false).await;
}

#[tokio::test]
async fn criterion_authority_failure_gates_admission_with_native_custody_retained() {
    criterion_custody(CriterionStop::AuthorityRefused, false).await;
    criterion_custody(CriterionStop::AuthorityRefused, true).await;
}

#[tokio::test]
async fn criterion_pre_spawn_refusal_records_failure_without_native_custody() {
    criterion_custody(CriterionStop::PreSpawnRefused, false).await;
}

#[tokio::test]
async fn criterion_hold_refusal_after_launch_retains_native_custody() {
    criterion_custody(CriterionStop::HoldRefusedAfterLaunch, false).await;
}

#[tokio::test]
async fn criterion_hold_refusal_with_affirmed_advisory_and_lost_proof_retains_claim() {
    criterion_custody(CriterionStop::HoldRefusedAfterLaunch, true).await;
}

#[tokio::test]
async fn criterion_lost_native_reply_retains_original_claim_and_reap() {
    criterion_custody(CriterionStop::CriterionNativeReplyLost, false).await;
}

#[tokio::test]
async fn criterion_physical_refusal_bounds_cleanup_while_advisory_open() {
    criterion_custody(CriterionStop::CriterionPhysicalRefused, false).await;
}

#[tokio::test]
async fn criterion_release_refusal_retains_continuation_custody() {
    criterion_custody(CriterionStop::ReleaseRefused, false).await;
    criterion_custody(CriterionStop::ReleaseRefused, true).await;
}

#[tokio::test]
async fn criterion_delivery_cancellation_retains_cleanup_custody() {
    criterion_custody(CriterionStop::DeliveryCancelled, false).await;
    criterion_custody(CriterionStop::DeliveryCancelled, true).await;
}

#[tokio::test]
async fn criterion_deadline_wins_and_unrelated_work_keeps_running() {
    criterion_custody(CriterionStop::Deadline, false).await;
    criterion_custody(CriterionStop::Deadline, true).await;
}

#[tokio::test]
async fn criterion_supervision_cancellation_retains_custody() {
    criterion_custody(CriterionStop::SupervisionCancelled, false).await;
    criterion_custody(CriterionStop::SupervisionCancelled, true).await;
}

#[tokio::test]
async fn criterion_fixture_also_exercises_the_regular_agent_reap() {
    criterion_custody(CriterionStop::AgentCancelled, false).await;
    criterion_custody(CriterionStop::AgentCancelled, true).await;
}

async fn criterion_within<T>(stage: &str, work: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(super::HANG_GUARD, work)
        .await
        .unwrap_or_else(|_| panic!("criterion fixture timed out at {stage}"))
}

async fn criterion_custody(stop: CriterionStop, lost: bool) {
    criterion_custody_case(stop, lost, None, None).await;
}

async fn criterion_custody_case(
    stop: CriterionStop,
    lost: bool,
    setup: Option<SetupProof>,
    delivery_drop: Option<DeliveryDrop>,
) {
    use crate::container::held_launch::{
        AdapterProbe, HoldGate, LaunchSettlement, tests::real_bounded,
    };
    use orch_infra::process::held::{Completion, ReapUnresolved, SettleStage};
    use std::{os::unix::fs::PermissionsExt, time::Duration};

    const ORIGINAL: &str = "tsk_criterion_original";
    const LOCAL: &str = "tsk_criterion_local";
    const REMOTE: &str = "tsk_criterion_remote";
    const RUN: &str = "run_0000001";

    let f = Fixture::new("sqlite").await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let npm = root.path().join("npm");
    std::fs::write(
        &npm,
        b"#!/bin/sh\nprintf ready > \"$HOME/criterion-ready\"\nexec /bin/sleep 30\n",
    )
    .unwrap();
    std::fs::set_permissions(&npm, std::fs::Permissions::from_mode(0o700)).unwrap();
    let lineage = f
        .storage
        .transaction(caller(), Lane::Entities, move |u| {
            for (id, agent_id) in [(ORIGINAL, "original"), (LOCAL, "local"), (REMOTE, "remote")] {
                let mut task = orch_core::test_support::make_task();
                task.id = id.into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                task.review_criteria =
                    (id == ORIGINAL).then(|| vec![orch_domain::ReviewCriterion::Lint]);
                u.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = agent_id.into();
                agent.adapter = "shell".into();
                agent.config.model = Some(super::prespawn_usage::REQUESTED.into());
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some(
                    if id == ORIGINAL
                        && (stop == CriterionStop::AgentCancelled || stop.during_start())
                    {
                        if delivery_drop == Some(DeliveryDrop::CollectorExhaustion) {
                            r#"printf ready > "$HOME/agent-ready"; printf 'real collector event
'; exec /bin/sleep 30"#
                                .into()
                        } else {
                            r#"printf ready > "$HOME/agent-ready"; exec /bin/sleep 30"#.into()
                        }
                    } else {
                        "printf synthetic".into()
                    },
                );
                u.create(Entity::Agent(Box::new(agent)))?;
            }
            let ClaimOutcome::Granted(probe) = u.claim_lease(
                &NewLease {
                    task: "probe".into(),
                    agent: "probe".into(),
                    run: "probe".into(),
                },
                0,
            )?
            else {
                panic!("lineage probe was refused")
            };
            u.release_lease(&probe.task, &probe.lineage, probe.epoch)?;
            Ok(probe.lineage)
        })
        .await
        .unwrap();
    const REAP_BOUND: Duration = Duration::from_millis(350);
    // Keep the real SQLite read and writer deadlines on wall time. Shorten
    // only the native launch budget in the held-open admission witness.
    let launch_bound = (setup == Some(SetupProof::WorkTimedOut)).then_some(Duration::from_secs(2));
    let (manager, work, seal) = real_bounded(root.path(), Some(REAP_BOUND), launch_bound);
    let (holds, mut held) = HoldGate::new();
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let workspace_root = root.path().join("workspace");
    let removed_workspace = root.path().join("workspace-removed");
    let workspace = if matches!(
        stop,
        CriterionStop::PreSpawnRefused | CriterionStop::StartPreSpawnRefused
    ) {
        std::fs::create_dir_all(workspace_root.join(".orchestry")).unwrap();
        Arc::new(orch_infra::workspace::GitWorkspaceManager::new_checked(
            workspace_root.clone(),
            workspace_root.join(".orchestry"),
            ports.process.clone(),
        ))
    } else {
        ports.workspace
    };
    let settle_after_cancel = stop == CriterionStop::StartNativeLaunchReapedAfterCancel;
    let native_cancel = stop == CriterionStop::StartNativeLaunchCancelled || settle_after_cancel;
    let criterion_reply_lost = stop == CriterionStop::CriterionNativeReplyLost;
    let native_lost = stop == CriterionStop::StartNativeReplyLost || criterion_reply_lost;
    let criterion_physical = stop == CriterionStop::CriterionPhysicalRefused;
    let worker_capacity = if criterion_physical
        || setup.is_some()
        || delivery_drop.is_some()
        || native_cancel
        || native_lost
        || matches!(
            stop,
            CriterionStop::SilentBeforeRelease
                | CriterionStop::StartPreparingCancelled
                | CriterionStop::StartPreparingHoldRefused
        ) {
        1
    } else {
        2
    };
    let probe =
        (setup.is_some() || delivery_drop.is_some() || criterion_physical).then(AdapterProbe::new);
    let ordinary_factory = if probe.is_some() && !stop.during_start() {
        // The same native manager runs the preceding ordinary child, but a
        // separate adapter permit and no probe make the criterion observation
        // belong to exactly one attempt.
        Some(Arc::new(
            factory_for(ports.process.clone(), manager.clone(), 1).with_hold_gate(holds.clone()),
        ))
    } else {
        None
    };
    let factory =
        factory_for(ports.process, manager.clone(), worker_capacity).with_hold_gate(holds);
    let factory = Arc::new(if let Some(probe) = &probe {
        factory.with_adapter_probe(probe.clone())
    } else {
        factory
    });
    let deps = Dependencies {
        normal: None,
        inbound: None,
        storage: f.storage.clone(),
        caller: caller(),
        scratch: f.scratch.clone(),
        process: manager.clone(),
        factory: factory.clone(),
        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
        workspace,
        config: orch_domain::default_config(),
        templates: ports.templates,
        skills: Arc::new(FakeSkillLoader::new()),
        clock: Arc::new(FixedClock::new()),
        ids: Arc::new(SeqIdGenerator::new()),
        events: Arc::new(crate::events::EventBus::new()),
        drop_completion_workspace: false,
    };
    let spool = Arc::new(ObservedFinishSpool {
        inner: ports.spool,
        submissions: AtomicUsize::new(0),
    });
    let runtime = if probe.is_some() {
        let authority = Arc::new(
            crate::container::restart_authority::Authority::begin(
                Arc::new(f.sqlite.as_ref().unwrap().clone()),
                caller(),
            )
            .await
            .unwrap(),
        );
        Runtime::new_bound(deps, spool.clone(), authority)
            .await
            .unwrap()
    } else {
        Runtime::new(deps, spool.clone(), lineage).unwrap()
    };
    let dispatch = |task: &str, agent: &str| Dispatch {
        task: task.into(),
        agent: agent.into(),
        key: format!("criterion-custody-{task}"),
        explicit: false,
    };
    let job = criterion_within(
        "dispatch original",
        runtime.dispatch(dispatch(ORIGINAL, "original")),
    )
    .await
    .unwrap();
    let control = runtime
        .cancels
        .lock()
        .unwrap()
        .get(ORIGINAL)
        .unwrap()
        .clone();
    *control.seams.ordinary_factory.lock().unwrap() = ordinary_factory;
    let mut start_barrier = match stop {
        CriterionStop::StartReleaseCancelled | CriterionStop::StartNativeReleaseRefused => {
            Some(&control.seams.before_release)
        }
        CriterionStop::StartDeliveryCancelled => Some(&control.seams.before_delivery),
        CriterionStop::CriterionNativeReplyLost
        | CriterionStop::CriterionSetupRefused
        | CriterionStop::CriterionDeliveryDrop
        | CriterionStop::CriterionPhysicalRefused => Some(&control.seams.before_criterion_hold),
        CriterionStop::StartSetupRefused | CriterionStop::StartDeliveryDrop => {
            Some(&control.seams.before_hold)
        }
        CriterionStop::StartNativeLaunchCancelled
        | CriterionStop::StartNativeLaunchReapedAfterCancel
        | CriterionStop::StartNativeReplyLost => Some(&control.seams.before_hold),
        _ => None,
    }
    .map(|seam| {
        let (reached, wait) = oneshot::channel();
        let (proceed, resume) = oneshot::channel();
        *seam.lock().unwrap() = Some((reached, resume));
        (wait, proceed)
    });
    match stop {
        CriterionStop::PreSpawnRefused | CriterionStop::StartPreSpawnRefused => {
            let (workspace, removed) = (workspace_root.clone(), removed_workspace.clone());
            let seam = if stop == CriterionStop::StartPreSpawnRefused {
                &control.seams.start_before_hold
            } else {
                &control.seams.criterion_before_hold
            };
            *seam.lock().unwrap() = Some(Box::new(move || {
                std::fs::rename(workspace, removed).unwrap();
            }));
        }
        CriterionStop::CancelBeforeRelease | CriterionStop::SilentBeforeRelease => {
            let control_for_cancel = Arc::downgrade(&control);
            *control.seams.criterion_before_release.lock().unwrap() = Some(Box::new(move || {
                assert!(control_for_cancel.upgrade().unwrap().cancel());
            }));
        }
        CriterionStop::ReleaseRefused | CriterionStop::CriterionPhysicalRefused => {
            let work = work.clone();
            *control.seams.criterion_before_release.lock().unwrap() = Some(Box::new(move || {
                work.seal();
            }));
        }
        CriterionStop::DeliveryCancelled => {
            let control_for_cancel = Arc::downgrade(&control);
            *control.seams.criterion_before_delivery.lock().unwrap() = Some(Box::new(move || {
                assert!(control_for_cancel.upgrade().unwrap().cancel());
            }));
        }
        CriterionStop::Deadline => {
            *control.seams.criterion_timeout.lock().unwrap() = Some(Duration::from_secs(2));
        }
        CriterionStop::SupervisionCancelled
        | CriterionStop::HoldRefusedAfterLaunch
        | CriterionStop::CriterionNativeReplyLost
        | CriterionStop::CriterionSetupRefused
        | CriterionStop::StartSetupRefused
        | CriterionStop::CriterionDeliveryDrop
        | CriterionStop::StartDeliveryDrop
        | CriterionStop::AuthorityRefused
        | CriterionStop::AgentCancelled
        | CriterionStop::StartPreparingCancelled
        | CriterionStop::StartNativeLaunchCancelled
        | CriterionStop::StartNativeLaunchReapedAfterCancel
        | CriterionStop::StartNativeReplyLost
        | CriterionStop::StartPreparingHoldRefused
        | CriterionStop::StartReleaseCancelled
        | CriterionStop::StartNativeReleaseRefused
        | CriterionStop::StartDeliveryCancelled => {}
    }

    if stop == CriterionStop::StartPreSpawnRefused {
        let result = criterion_within("ordinary proven no-launch refusal", job.wait())
            .await
            .unwrap();
        // The ordinary refusal is settled by its finish (E753 O-1): the run
        // is Failed with the workspace's refusal, not a worker failure.
        assert!(
            matches!(
                result.as_ref(),
                Ok(Outcome::Finished(Disposition::Committed))
            ),
            "{result:?}"
        );
        assert!(removed_workspace.is_dir());
        assert!(held.try_recv().is_err(), "ordinary start created a child");
        assert!(work.is_idle());
        assert!(manager.reap_faults().unproved().is_empty());
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 1);
        let view = f.storage.read(caller()).await.unwrap();
        assert!(view.read_lease(ORIGINAL).await.unwrap().is_none());
        let Entity::Run(run) = view
            .get(EntityKind::Run, RUN)
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!("run row")
        };
        assert_eq!(run.status, RunStatus::Failed);
        assert!(run.pid.is_none());
        assert!(
            run.error
                .as_deref()
                .is_some_and(|error| error.contains("workspace")),
            "{run:?}"
        );
        // The run never spawned: the finish carries the requested model only.
        assert_eq!(
            view.read_run_usage(RUN).await.unwrap(),
            Some(super::prespawn_usage::requested_only())
        );
        drop(view);
        criterion_within("shutdown", runtime.shutdown()).await;
        criterion_within("close SQLite", f.sqlite.as_ref().unwrap().close())
            .await
            .unwrap();
        drop(seal);
        return;
    }

    let faults = manager.reap_faults();
    if let Some(phase) = delivery_drop {
        let (reached, proceed) = start_barrier.expect("before target hold");
        if !stop.during_start() {
            criterion_within("ordinary hold before delivery drop", held.recv())
                .await
                .unwrap()
                .proceed();
        }
        criterion_within("target about to prepare", reached)
            .await
            .unwrap();
        let (send, observe) = oneshot::channel();
        *control.seams.launch_observer.lock().unwrap() = Some(send);
        let probe = probe.as_ref().unwrap();
        let _release_worker = probe.release_on_drop();
        let delivered = matches!(
            phase,
            DeliveryDrop::AfterReceipt | DeliveryDrop::CancelAfterReceipt
        );
        if delivered {
            probe.hold_after_receipt();
        }
        let barrier = match (stop.during_start(), phase) {
            (
                true,
                DeliveryDrop::AfterHold
                | DeliveryDrop::PanicAfterHold
                | DeliveryDrop::HandoffLookupRefusal,
            ) => Some(&control.seams.after_hold),
            (
                false,
                DeliveryDrop::AfterHold
                | DeliveryDrop::PanicAfterHold
                | DeliveryDrop::HandoffLookupRefusal,
            ) => Some(&control.seams.after_criterion_hold),
            (true, DeliveryDrop::BeforeSend) => Some(&control.seams.before_delivery),
            (false, DeliveryDrop::BeforeSend) => Some(&control.seams.before_criterion_delivery),
            (true, DeliveryDrop::AfterJoin | DeliveryDrop::CollectorExhaustion) => {
                Some(&control.seams.after_delivery)
            }
            (false, DeliveryDrop::CollectorExhaustion) => {
                unreachable!("ordinary collector fixture")
            }
            (false, DeliveryDrop::AfterJoin) => Some(&control.seams.after_criterion_delivery),
            (_, DeliveryDrop::AfterReceipt | DeliveryDrop::CancelAfterReceipt) => None,
        };
        let phase_barrier = barrier.map(|barrier| {
            let (reached, arrival) = oneshot::channel();
            let (advance, wait) = oneshot::channel();
            *barrier.lock().unwrap() = Some((reached, wait));
            (arrival, advance)
        });
        let publication =
            (phase == DeliveryDrop::HandoffLookupRefusal).then(|| faults.arm_publication_latch());
        let _release_publication = publication.as_ref().map(|latch| latch.release_on_drop());
        proceed.send(()).unwrap();

        let (record, adapter_token) = criterion_within("observe exact target", observe)
            .await
            .unwrap();
        let ack = criterion_within("target held", held.recv()).await.unwrap();
        let identity = ack.identity.clone();
        let signals = faults.signals_sent();
        if publication.is_none() {
            faults.inject_inconclusive_wait();
        }
        ack.proceed();
        let advance = if let Some((arrival, advance)) = phase_barrier {
            criterion_within("target delivery phase", arrival)
                .await
                .unwrap();
            Some(advance)
        } else {
            criterion_within("actual child receipt and pending worker join", async {
                while probe.received().is_none() || !probe.join_pending() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            None
        };
        match phase {
            DeliveryDrop::AfterReceipt | DeliveryDrop::CancelAfterReceipt => {
                let received = probe.received().expect("actual child delivery");
                assert_eq!(received.pid, identity.pid);
                assert!(received.stdout && received.stderr);
                assert!(!received.stdin, "shell opts out of stdin");
                assert!(!probe.worker_exited());
                assert_eq!(factory.worker_permits_available(), 0);
            }
            DeliveryDrop::AfterJoin | DeliveryDrop::CollectorExhaustion => {
                assert_eq!(probe.received().unwrap().pid, identity.pid);
                assert!(probe.worker_exited());
                assert_eq!(factory.worker_permits_available(), 1);
            }
            _ => {
                assert!(probe.received().is_none());
                assert!(!probe.reply_closed());
                assert!(!probe.worker_exited());
                assert_eq!(factory.worker_permits_available(), 0);
            }
        }
        let held_only = matches!(
            phase,
            DeliveryDrop::AfterHold
                | DeliveryDrop::PanicAfterHold
                | DeliveryDrop::HandoffLookupRefusal
        );
        let marker = if stop.during_start() {
            "agent-ready"
        } else {
            "criterion-ready"
        };
        if held_only {
            assert!(!root.path().join(marker).exists());
        } else {
            appeared(&root.path().join(marker)).await;
        }
        assert_eq!(
            manager.observe(identity.pid).unwrap(),
            Some(identity.start.clone())
        );
        assert!(!adapter_token.is_cancelled());
        assert!(!control.cancelled());
        let before = criterion_rows(&f, ORIGINAL, RUN).await;
        let status = if stop.during_start() && held_only {
            RunStatus::Preparing
        } else {
            RunStatus::Running
        };
        assert!(matches!(&before.run.entity, Entity::Run(run) if run.status == status));
        if status == RunStatus::Running {
            assert_eq!(
                before
                    .restart_binding
                    .as_ref()
                    .expect("durable restart binding")
                    .lease,
                before.lease.clone().expect("exact lease")
            );
        }

        if let Some(publication) = publication {
            // Let native cleanup remove the actual registry entry, while its
            // original watch has yet to receive affirmative proof.
            drop(manager.retain_child(&identity).unwrap());
            criterion_within("registry removed with exact proof held", async {
                while !publication.arrived() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            assert!(manager.retain_child(&identity).is_err());
            assert!(work.is_idle());
            assert_eq!(
                record.settlement(),
                LaunchSettlement::Uncertain {
                    pid: Some(identity.pid),
                    state: Completion::Pending,
                }
            );
            advance.unwrap().send(()).unwrap();
            let result = criterion_within("real into_parts lookup refusal", job.wait())
                .await
                .unwrap();
            let retained = match result.as_ref() {
                Err(Error::Start(error)) if stop.during_start() => {
                    let StartError::AfterClaim(failure) = error.as_ref() else {
                        panic!("ordinary handoff lost the claim: {error:?}");
                    };
                    assert!(matches!(failure.cause.as_ref(), StartError::Process(cause)
                        if cause.to_string() == "held child is not owned"));
                    assert_eq!(failure.phase, StartPhase::Preparing);
                    failure.cleanup.as_ref().expect("ordinary handoff custody")
                }
                Err(Error::Reap { primary, cleanup }) if !stop.during_start() => {
                    assert_eq!(
                        primary.as_deref(),
                        Some("criterion handoff: held child is not owned")
                    );
                    assert_eq!(
                        start::retained_launch_cause(cleanup).unwrap().to_string(),
                        "held child is not owned"
                    );
                    cleanup
                }
                _ => panic!("handoff lost the original: {result:?}"),
            };
            assert!(
                start::retained_launch(retained)
                    .unwrap()
                    .same_attempt(&record)
            );
            let report = criterion_within("join after handoff refusal", runtime.drain()).await;
            assert_eq!(report.failed, 0);
            assert!(!control.cancelled());
            assert!(!adapter_token.is_cancelled());
            assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
            assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
            assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
            assert!(!publication.expired());
            publication.release();
            let settled = record.settle_within(super::HANG_GUARD).await;
            assert!(
                matches!(settled, LaunchSettlement::Reaped(_)),
                "{settled:?}"
            );
            assert_eq!(record.settle_within(REAP_BOUND).await, settled);
            assert_eq!(faults.signals_sent(), signals + 1);
            assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
            assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
            criterion_within("shutdown after handoff refusal", runtime.shutdown()).await;
            criterion_within("close handoff SQLite", f.sqlite.as_ref().unwrap().close())
                .await
                .unwrap();
            drop(seal);
            return;
        }

        let typed_cancel = phase == DeliveryDrop::CancelAfterReceipt;
        if typed_cancel {
            assert!(runtime.cancel(ORIGINAL).await);
            let result = criterion_within("explicit post-receipt cancellation", job.wait())
                .await
                .unwrap();
            let cleanup = match result.as_ref() {
                Err(Error::Start(error)) if stop.during_start() => {
                    let StartError::AfterClaim(failure) = error.as_ref() else {
                        panic!("ordinary cancellation lost claim: {error:?}");
                    };
                    assert!(matches!(failure.cause.as_ref(), StartError::Process(cause)
                        if cause.to_string() == "held execute cancelled"));
                    failure.delivery_cleanup.as_ref().unwrap()
                }
                Err(Error::Reap { primary, cleanup }) if !stop.during_start() => {
                    assert_eq!(primary.as_deref(), Some("held execute cancelled"));
                    cleanup
                }
                _ => panic!("post-receipt cancellation lost its typed result: {result:?}"),
            };
            let unresolved = ReapUnresolved::of(cleanup).expect("same-child delivery cleanup");
            assert_eq!(unresolved.identity.pid, identity.pid);
            assert_eq!(unresolved.state, Completion::Pending);
            let report = criterion_within("join typed cancellation", runtime.drain()).await;
            assert_eq!(report.failed, 0);
            assert_eq!(report.cancelled_joins, 0);
            assert!(
                runtime
                    .take_results()
                    .await
                    .iter()
                    .any(|joined| Arc::ptr_eq(joined, &result))
            );
        } else if phase == DeliveryDrop::CollectorExhaustion {
            *control.seams.ordinary_collector_sequence.lock().unwrap() = Some(u64::MAX);
            advance.unwrap().send(()).unwrap();
            let result = criterion_within("real event overflows ordinary collector", job.wait())
                .await
                .unwrap();
            assert!(
                matches!(
                    result.as_ref(),
                    Err(Error::Store(StoreError::CounterExhausted))
                ),
                "{result:?}"
            );
            let report = criterion_within("join ordinary collector failure", runtime.drain()).await;
            assert_eq!(report.failed, 1);
            assert_eq!(report.cancelled_joins, 0);
            assert!(runtime.admission_failed());
            assert!(
                runtime
                    .take_results()
                    .await
                    .iter()
                    .any(|joined| Arc::ptr_eq(joined, &result))
            );
        } else {
            if phase == DeliveryDrop::PanicAfterHold {
                // Disconnect the acknowledged barrier while its future owns the held child.
                drop(advance);
            } else {
                job.worker.as_ref().expect("selected worker").abort();
            }
            assert!(matches!(
                criterion_within("aborted job response", job.wait()).await,
                Err(Error::WorkerLost)
            ));
            let report = criterion_within("join aborted worker", runtime.drain()).await;
            assert_eq!(
                report.cancelled_joins,
                usize::from(phase != DeliveryDrop::PanicAfterHold)
            );
            assert_eq!(report.failed, 1);
            assert!(runtime.admission_failed());
            assert!(
                runtime.take_results().await.is_empty(),
                "aborted worker returned a Joined::Run"
            );
        }
        let gate = criterion_within("serial gate after worker exit", runtime.serial.lock()).await;
        drop(gate);
        assert_eq!(
            adapter_token.is_cancelled(),
            phase == DeliveryDrop::BeforeSend || typed_cancel
        );
        criterion_within("native guard's stop", async {
            while !faults.inconclusive_wait_seen() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert_eq!(faults.signals_sent(), signals + 1);
        assert_eq!(
            record.settlement(),
            LaunchSettlement::Uncertain {
                pid: Some(identity.pid),
                state: Completion::Pending
            }
        );
        assert!(!work.is_idle());
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
        assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
        assert!(spool.select().await.unwrap().selected.is_none());

        if delivered {
            assert!(
                !probe.worker_exited(),
                "dropping the join detached the parked worker"
            );
            assert_eq!(factory.worker_permits_available(), 0);
            assert!(!probe.reply_closed(), "the adapter had received the child");
        }
        faults.resume_reap();
        let settled = record.settle_within(super::HANG_GUARD).await;
        assert!(
            matches!(settled, LaunchSettlement::Reaped(_)),
            "{settled:?}"
        );
        assert_eq!(record.settle_within(REAP_BOUND).await, settled);
        assert_eq!(faults.signals_sent(), signals + 1);
        probe.release();
        criterion_within("adapter exit and permit after delivery", async {
            while !probe.worker_exited() || factory.worker_permits_available() != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert_eq!(
            probe.reply_closed(),
            phase == DeliveryDrop::BeforeSend || held_only
        );
        assert!(work.is_idle());
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
        assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
        assert!(spool.select().await.unwrap().selected.is_none());
        criterion_within("shutdown after Drop", runtime.shutdown()).await;
        criterion_within("close Drop SQLite", f.sqlite.as_ref().unwrap().close())
            .await
            .unwrap();
        drop(seal);
        return;
    }
    if let Some(setup) = setup {
        let (reached, proceed) = start_barrier.expect("before setup");
        if !stop.during_start() {
            criterion_within("ordinary hold before criterion", held.recv())
                .await
                .unwrap()
                .proceed();
        }
        criterion_within("durable receipt before setup", reached)
            .await
            .unwrap();
        let before = criterion_rows(&f, ORIGINAL, RUN).await;
        let expected_status = if stop.during_start() {
            RunStatus::Preparing
        } else {
            assert!(
                work.is_idle(),
                "ordinary original still owns native admission"
            );
            RunStatus::Running
        };
        assert!(matches!(&before.run.entity, Entity::Run(run) if run.status == expected_status));
        assert!(!control.cancelled());
        let signals = faults.signals_sent();
        let (send, observe) = oneshot::channel();
        *control.seams.launch_observer.lock().unwrap() = Some(send);
        let probe = probe.as_ref().unwrap();
        if matches!(setup, SetupProof::WorkCancelled | SetupProof::WorkTimedOut) {
            let cancelled = setup == SetupProof::WorkCancelled;
            let saturation =
                criterion_within("saturate senderless native work", manager.saturate_work()).await;
            let threads = faults.launch_threads_started();
            proceed.send(()).unwrap();
            let (record, adapter_token) = criterion_within("senderless caller record", observe)
                .await
                .unwrap();
            criterion_within("queued before native thread", async {
                while faults.launches_awaiting_work() != 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            assert_eq!(
                record.state(),
                orch_infra::process::held::LaunchState::Possible
            );
            assert_eq!(faults.launch_threads_started(), threads);
            if cancelled {
                assert!(runtime.cancel(ORIGINAL).await);
            }
            let result = criterion_within("senderless caller settled positively", job.wait())
                .await
                .unwrap();
            match result.as_ref() {
                Ok(Outcome::Cancelled) if cancelled && stop.during_start() => {}
                // The refusal is settled by its finish (E753 O-1): the run
                // carries the deadline, checked below.
                Ok(Outcome::Finished(Disposition::Committed))
                    if !cancelled && stop.during_start() => {}
                Err(Error::Completion {
                    primary,
                    finish: Disposition::Committed,
                    cleanup: None,
                }) if !stop.during_start() => {
                    let expected = if cancelled {
                        "held execute cancelled"
                    } else {
                        "held launch admission deadline elapsed"
                    };
                    assert!(
                        matches!(primary.as_ref(), Error::Process(cause) if cause.to_string() == expected)
                    );
                }
                _ => panic!("senderless exit was not positively settled: {result:?}"),
            }
            assert_eq!(adapter_token.is_cancelled(), cancelled);
            assert_eq!(
                record.state(),
                orch_infra::process::held::LaunchState::NeverLaunched
            );
            assert_eq!(faults.launch_threads_started(), threads);
            assert_eq!(faults.signals_sent(), signals);
            assert!(held.try_recv().is_err());
            if !cancelled {
                assert!(
                    probe.worker_exited(),
                    "open-token refusal must join the worker"
                );
                assert_eq!(probe.refusal_worker_exited(), Some(true));
            }
            criterion_within("senderless adapter exit and permit", async {
                while !probe.worker_exited() || factory.worker_permits_available() != 1 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            assert!(probe.reply_closed());
            assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 1);
            assert_eq!(spool.submissions.load(Ordering::SeqCst), 1);
            let view = f.storage.read(caller()).await.unwrap();
            assert!(view.read_lease(ORIGINAL).await.unwrap().is_none());
            if stop.during_start() && !cancelled {
                let Entity::Run(run) = view
                    .get(EntityKind::Run, RUN)
                    .await
                    .unwrap()
                    .unwrap()
                    .entity
                else {
                    panic!("run row")
                };
                assert_eq!(run.status, RunStatus::Failed);
                assert!(
                    run.error.as_deref().is_some_and(|error| {
                        error.ends_with("held launch admission deadline elapsed")
                    }),
                    "{run:?}"
                );
            }
            assert!(
                !view
                    .read_events(RUN, 0, 1000)
                    .await
                    .unwrap()
                    .iter()
                    .any(|row| row.event.event_type == orch_domain::RunEventType::CommandRun)
            );
            drop(view);
            assert!(!root.path().join("agent-ready").exists());
            assert!(!root.path().join("criterion-ready").exists());
            drop(saturation);
            assert!(work.is_idle());
            criterion_within("shutdown after senderless exit", runtime.shutdown()).await;
            criterion_within(
                "close senderless SQLite",
                f.sqlite.as_ref().unwrap().close(),
            )
            .await
            .unwrap();
            drop(seal);
            return;
        }
        let native_threads = faults.launch_threads_started();
        faults.refuse_setup_once();
        match setup {
            SetupProof::Pending => faults.inject_inconclusive_wait(),
            SetupProof::Lost => faults.lose_proof(),
            SetupProof::Reaped => {}
            SetupProof::WorkCancelled | SetupProof::WorkTimedOut => {
                unreachable!("senderless exits handled above")
            }
        }
        proceed.send(()).unwrap();
        let (original, adapter_token) = criterion_within("setup launch record", observe)
            .await
            .unwrap();
        if setup == SetupProof::Pending {
            criterion_within("native setup refusal wait is inconclusive", async {
                while !faults.inconclusive_wait_seen() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
        }
        // The signal is the job's own settlement, after the native refusal proof
        // and the worker join. The bound is a hang guard, never a measurement:
        // the assertions below check which proof settled it and in what order.
        let result = tokio::time::timeout(Duration::from_secs(120), job.wait())
            .await
            .expect("setup proof and worker join never settled the job")
            .unwrap();
        assert_eq!(
            probe.refusal_worker_exited(),
            Some(true),
            "the parked adapter had not exited at the native refusal join"
        );
        assert!(
            probe.worker_exited(),
            "native refusal returned before the parked adapter exited"
        );
        assert!(probe.reply_closed());
        assert_eq!(factory.worker_permits_available(), 1);
        let joined = criterion_within("join caller after real setup", runtime.drain()).await;
        assert!(!control.cancelled());
        assert!(!adapter_token.is_cancelled());
        assert_eq!(faults.signals_sent(), signals + 1);
        assert_eq!(faults.launch_threads_started(), native_threads + 1);
        assert!(held.try_recv().is_err(), "setup produced a held owner");
        assert!(!root.path().join("agent-ready").exists());
        assert!(!root.path().join("criterion-ready").exists());
        let workspace_failure = |cause: &orch_core::Error| {
            assert!(
                matches!(cause, orch_core::Error::Domain(orch_domain::DomainError::Workspace { message, .. })
                    if message == "held workspace handoff refused: injected setup refusal"),
                "{cause:?}"
            );
            assert!(LaunchRefused::of(cause).is_none());
        };
        // The same refusal as the failed run records it.
        let workspace_failure_text = |error: &Option<String>| {
            assert!(
                error.as_deref().is_some_and(|error| {
                    error.contains("held workspace handoff refused: injected setup refusal")
                }),
                "{error:?}"
            );
        };
        if setup == SetupProof::Reaped {
            assert!(matches!(original.settlement(), LaunchSettlement::Reaped(_)));
            if stop.during_start() {
                // The reaped setup refusal is settled by its finish (E753
                // O-1): the run carries the refusal, checked below.
                assert!(
                    matches!(
                        result.as_ref(),
                        Ok(Outcome::Finished(Disposition::Committed))
                    ),
                    "ordinary setup lost its settled failure: {result:?}"
                );
            } else {
                let Err(Error::Completion {
                    primary,
                    finish: Disposition::Committed,
                    cleanup: None,
                }) = result.as_ref()
                else {
                    panic!("criterion setup did not finish with its refusal: {result:?}");
                };
                let Error::Process(cause) = primary.as_ref() else {
                    panic!("criterion setup lost its process error: {primary:?}");
                };
                workspace_failure(cause);
            }
            assert!(work.is_idle());
            assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 1);
            let view = f.storage.read(caller()).await.unwrap();
            assert!(view.read_lease(ORIGINAL).await.unwrap().is_none());
            if stop.during_start() {
                let Entity::Run(run) = view
                    .get(EntityKind::Run, RUN)
                    .await
                    .unwrap()
                    .unwrap()
                    .entity
                else {
                    panic!("run row")
                };
                assert_eq!(run.status, RunStatus::Failed);
                workspace_failure_text(&run.error);
            }
            assert_eq!(spool.submissions.load(Ordering::SeqCst), 1);
        } else {
            let cleanup = match result.as_ref() {
                Err(Error::Start(error)) if stop.during_start() => {
                    let StartError::AfterClaim(failure) = error.as_ref() else {
                        panic!("ordinary refusal lost its claim: {error:?}");
                    };
                    let StartError::Process(cause) = failure.cause.as_ref() else {
                        panic!("ordinary refusal lost its process error: {failure:?}");
                    };
                    workspace_failure(cause);
                    assert_eq!(failure.phase, StartPhase::Preparing);
                    assert_eq!(
                        failure.claim.lease,
                        before.lease.clone().expect("exact lease")
                    );
                    assert!(failure.delivery_cleanup.is_none());
                    failure.cleanup.as_ref().expect("ordinary launch custody")
                }
                Err(Error::Reap { primary, cleanup }) if !stop.during_start() => {
                    let cause =
                        start::retained_launch_cause(cleanup).expect("typed criterion refusal");
                    workspace_failure(cause);
                    assert_eq!(
                        primary.as_deref(),
                        Some(format!("criterion hold: {cause}").as_str())
                    );
                    cleanup
                }
                _ => panic!("setup lost caller custody: {result:?}"),
            };
            let record = start::retained_launch(cleanup).expect("original launch record");
            let LaunchSettlement::Uncertain {
                pid: Some(pid),
                state,
            } = record.settle_within(REAP_BOUND).await
            else {
                panic!(
                    "setup lost the original native record: {:?}",
                    record.state()
                );
            };
            assert!(record.same_attempt(&original));
            assert_eq!(record.state(), original.state());
            assert_eq!(
                state,
                if setup == SetupProof::Pending {
                    Completion::Pending
                } else {
                    Completion::Lost
                }
            );
            assert_eq!(work.is_idle(), setup == SetupProof::Lost);
            assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
            assert!(spool.select().await.unwrap().selected.is_none());
            assert_eq!(joined.failed, 0);
            assert!(
                runtime
                    .take_results()
                    .await
                    .iter()
                    .any(|entry| Arc::ptr_eq(entry, &result))
            );
            assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
            assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
            let gate = criterion_within("unrelated admission after setup", runtime.admit_claim())
                .await
                .unwrap()
                .unwrap();
            let remote = criterion_within(
                "unrelated real claim after setup",
                f.storage.transaction(caller(), Lane::Claims, |u| {
                    u.claim_lease(
                        &NewLease {
                            task: REMOTE.into(),
                            agent: "remote".into(),
                            run: "remote-run".into(),
                        },
                        0,
                    )
                }),
            )
            .await
            .unwrap();
            assert!(matches!(remote, ClaimOutcome::Granted(_)));
            drop(gate);
            // The single adapter slot must be available for a real second dispatch
            // while the first native reaper still owns its separate admission.
            drop(held);
            let unrelated = criterion_within(
                "unrelated dispatch after setup",
                runtime.dispatch(dispatch(LOCAL, "local")),
            )
            .await
            .unwrap();
            let unrelated = criterion_within("unrelated finish after setup", unrelated.wait())
                .await
                .unwrap();
            assert!(
                matches!(unrelated.as_ref(), Ok(Outcome::Finished(_))),
                "{unrelated:?}"
            );
            assert_eq!(
                record.settlement(),
                LaunchSettlement::Uncertain {
                    pid: Some(pid),
                    state
                }
            );
            if setup == SetupProof::Pending {
                let signals = faults.signals_sent();
                let threads = faults.launch_threads_started();
                faults.resume_reap();
                let settled = record.settle_within(super::HANG_GUARD).await;
                assert!(
                    matches!(settled, LaunchSettlement::Reaped(_)),
                    "{settled:?}"
                );
                assert_eq!(record.settle_within(REAP_BOUND).await, settled);
                assert_eq!(faults.signals_sent(), signals);
                assert_eq!(faults.launch_threads_started(), threads);
                assert!(work.is_idle());
            }
            assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
            assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        }
        criterion_within("shutdown after setup", runtime.shutdown()).await;
        criterion_within("close setup SQLite", f.sqlite.as_ref().unwrap().close())
            .await
            .unwrap();
        drop(seal);
        return;
    }
    if native_cancel || native_lost {
        let (reached, proceed) = start_barrier.expect("native preparation barrier");
        if criterion_reply_lost {
            criterion_within("initial held agent", held.recv())
                .await
                .unwrap()
                .proceed();
        }
        criterion_within("durable claim before native launch", reached)
            .await
            .unwrap();
        let before = criterion_rows(&f, ORIGINAL, RUN).await;
        if criterion_reply_lost {
            assert!(matches!(&before.run.entity, Entity::Run(run)
                if run.status == RunStatus::Running && run.pid.is_some()));
        } else {
            assert!(matches!(&before.run.entity, Entity::Run(run)
                if run.status == RunStatus::Preparing && run.pid.is_none()));
        }
        let stage = if native_cancel {
            SettleStage::AfterSpawn
        } else {
            faults.lose_reply();
            SettleStage::WhileLive
        };
        faults.pause_settle(stage);
        let bootstrap = native_lost.then(|| faults.keep_next_bootstrap_open());
        proceed.send(()).unwrap();
        criterion_within("native child exists before ordinary handoff", async {
            while faults.settle_paused_at() != Some(stage) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        let _bootstrap = match bootstrap {
            Some(bootstrap) => Some(
                criterion_within("native bootstrap input", bootstrap)
                    .await
                    .unwrap(),
            ),
            None => None,
        };
        if settle_after_cancel {
            let (reached, waiting) = oneshot::channel();
            let (proceed, resume) = oneshot::channel();
            *control.seams.cancelled_launch_recheck.lock().unwrap() = Some((reached, resume));
            assert!(runtime.cancel(ORIGINAL).await);
            criterion_within("cancelled claim awaiting original proof", waiting)
                .await
                .unwrap();
            assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
            assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
            let gate = criterion_within(
                "unrelated claim beside proof recheck",
                runtime.admit_claim(),
            )
            .await
            .unwrap()
            .unwrap();
            drop(gate);
            faults.resume_reap();
            proceed.send(()).unwrap();

            let result = criterion_within("settled original cancellation", job.wait())
                .await
                .unwrap();
            assert!(
                matches!(result.as_ref(), Ok(Outcome::Cancelled)),
                "{result:?}"
            );
            assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 1);
            let view = f.storage.read(caller()).await.unwrap();
            assert!(view.read_lease(ORIGINAL).await.unwrap().is_none());
            assert!(
                matches!(view.get(EntityKind::Run, RUN).await.unwrap().unwrap().entity,
                Entity::Run(run) if run.status == RunStatus::Cancelled)
            );
            assert_eq!(
                view.read_run_usage(RUN).await.unwrap(),
                Some(super::prespawn_usage::requested_only())
            );
            drop(view);
            assert!(!root.path().join("agent-ready").exists());
            assert_eq!(
                criterion_within("shutdown after cancellation", runtime.shutdown())
                    .await
                    .failed,
                0
            );
            criterion_within("close SQLite", f.sqlite.as_ref().unwrap().close())
                .await
                .unwrap();
            drop(seal);
            return;
        }
        if native_cancel {
            assert!(runtime.cancel(ORIGINAL).await);
        }
        let result = criterion_within("failure before native handoff", job.wait())
            .await
            .unwrap();
        let cleanup = match result.as_ref() {
            Err(Error::Reap { primary, cleanup }) if criterion_reply_lost => {
                assert!(
                    primary
                        .as_deref()
                        .is_some_and(|cause| cause.starts_with("criterion hold:"))
                );
                cleanup
            }
            Err(Error::Start(error)) if !criterion_reply_lost => {
                let StartError::AfterClaim(failure) = error.as_ref() else {
                    panic!("ordinary preparation lost its claim: {error:?}");
                };
                assert_eq!(failure.phase, StartPhase::Preparing);
                assert!(failure.delivery_cleanup.is_none());
                if native_cancel {
                    assert!(matches!(failure.cause.as_ref(), StartError::Cancelled));
                } else {
                    assert!(matches!(failure.cause.as_ref(), StartError::Process(cause)
                        if LaunchRefused::of(cause).is_none()
                            && cause.to_string().contains("held worker exited")));
                }
                failure.cleanup.as_ref().expect("ordinary start cleanup")
            }
            _ => panic!("caller lost its claim or native refusal: {result:?}"),
        };
        let record = start::retained_launch(cleanup).expect("original launch evidence");
        let LaunchSettlement::Uncertain {
            pid: Some(pid),
            state: Completion::Pending,
        } = record.settle_within(REAP_BOUND).await
        else {
            panic!(
                "pending proof for the original native child: {:?}",
                record.settlement()
            );
        };
        let identity =
            native_lost.then(|| manager.observe(pid).unwrap().expect("native child is live"));
        assert!(held.try_recv().is_err());
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
        let report = criterion_within("join worker with unresolved launch", runtime.drain()).await;
        assert_eq!(report.failed, 0);
        assert!(
            runtime
                .take_results()
                .await
                .iter()
                .any(|entry| Arc::ptr_eq(entry, &result))
        );

        let gate = criterion_within("unrelated claim admission", runtime.admit_claim())
            .await
            .unwrap()
            .unwrap();
        let remote = criterion_within(
            "unrelated SQLite claim",
            f.storage.transaction(caller(), Lane::Claims, |u| {
                u.claim_lease(
                    &NewLease {
                        task: REMOTE.into(),
                        agent: "remote".into(),
                        run: "remote-run".into(),
                    },
                    0,
                )
            }),
        )
        .await
        .unwrap();
        assert!(matches!(remote, ClaimOutcome::Granted(_)));
        drop(gate);
        drop(held);
        let other = criterion_within(
            "unrelated local dispatch",
            runtime.dispatch(dispatch(LOCAL, "local")),
        )
        .await
        .unwrap();
        let other = criterion_within("unrelated local completion", other.wait())
            .await
            .unwrap();
        assert!(
            matches!(other.as_ref(), Ok(Outcome::Finished(_))),
            "{other:?}"
        );
        // AfterSpawn precedes the bootstrap handshake. The bootstrap may
        // reach its own deadline, but its original reaper is still paused.
        assert_eq!(faults.settle_paused_at(), Some(stage));
        assert_eq!(
            record.settlement(),
            LaunchSettlement::Uncertain {
                pid: Some(pid),
                state: Completion::Pending,
            }
        );
        if let Some(identity) = identity {
            assert_eq!(manager.observe(pid).unwrap(), Some(identity));
        }
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
        faults.resume_reap();
        let settled = record.settle_within(super::HANG_GUARD).await;
        assert!(
            matches!(settled, LaunchSettlement::Reaped(_)),
            "{settled:?}"
        );
        let signals = faults.signals_sent();
        assert_eq!(record.settle_within(REAP_BOUND).await, settled);
        assert_eq!(faults.signals_sent(), signals);
        assert!(!root.path().join("agent-ready").exists());
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
        assert_eq!(
            criterion_within("shutdown", runtime.shutdown())
                .await
                .failed,
            0
        );
        criterion_within("close SQLite", f.sqlite.as_ref().unwrap().close())
            .await
            .unwrap();
        drop(seal);
        return;
    }

    let preparing_cancel = stop == CriterionStop::StartPreparingCancelled;
    let preparing_refused = stop == CriterionStop::StartPreparingHoldRefused;
    let preparing = preparing_cancel || preparing_refused;
    let first_bootstrap =
        (preparing || stop == CriterionStop::StartNativeReleaseRefused).then(|| {
            faults.pause_settle(SettleStage::WhileLive);
            faults.keep_next_bootstrap_open()
        });
    let agent = criterion_within("initial held agent", held.recv())
        .await
        .unwrap();
    if preparing {
        let bootstrap = first_bootstrap.expect("preparing bootstrap");
        let input = criterion_within("held bootstrap input", bootstrap)
            .await
            .unwrap();
        let identity = agent.identity.clone();
        criterion_within("live child before caller handoff", async {
            while faults.settle_paused_at() != Some(SettleStage::WhileLive) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        let guard = manager.retain_child(&identity).unwrap();
        let proof = guard.completion().unwrap();
        guard.disarm();
        assert_eq!(
            manager.observe(identity.pid).unwrap(),
            Some(identity.start.clone())
        );
        let before = criterion_rows(&f, ORIGINAL, RUN).await;
        assert!(matches!(&before.run.entity, Entity::Run(run)
            if run.status == RunStatus::Preparing && run.pid.is_none()));
        assert!(
            before
                .start_intent
                .as_ref()
                .is_some_and(|intent| intent.done_at.is_none())
        );
        // Keep the gate held for the outer-cancel case. The refused hold
        // returns after the first native proof wait bounds out.
        let agent = if preparing_cancel {
            assert!(runtime.cancel(ORIGINAL).await);
            Some(agent)
        } else {
            agent.refuse();
            None
        };
        let result = criterion_within("unproved preparation return", job.wait())
            .await
            .unwrap();
        let Err(Error::Start(error)) = result.as_ref() else {
            panic!("preparation lost the original start failure: {result:?}");
        };
        let StartError::AfterClaim(failure) = error.as_ref() else {
            panic!("preparation lost the original claim: {error:?}");
        };
        assert_eq!(failure.phase, StartPhase::Preparing);
        assert!(failure.launch_unconfirmed());
        assert!(failure.delivery_cleanup.is_none());
        let native_retry = if preparing_cancel {
            assert!(matches!(failure.cause.as_ref(), StartError::Cancelled));
            None
        } else {
            let StartError::Process(error) = failure.cause.as_ref() else {
                panic!("hold refusal lost its process cause: {failure:?}");
            };
            assert!(LaunchRefused::of(error).is_none());
            let retry =
                ReapUnresolved::of(error).expect("unmarked hold retained the original reap");
            assert_eq!(retry.identity, identity);
            assert_eq!(retry.state, Completion::Pending);
            assert!(!control.cancelled());
            assert_start_reap_precedence(failure, retry);
            Some(retry)
        };
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        let report = criterion_within("join cancelled preparing worker", runtime.drain()).await;
        assert_eq!(report.failed, 0);
        assert!(
            runtime
                .take_results()
                .await
                .iter()
                .any(|entry| Arc::ptr_eq(entry, &result))
        );

        let gate = criterion_within("unrelated claim after cancellation", runtime.admit_claim())
            .await
            .unwrap()
            .unwrap();
        let claim = f
            .storage
            .transaction(caller(), Lane::Claims, |u| {
                u.claim_lease(
                    &NewLease {
                        task: REMOTE.into(),
                        agent: "remote".into(),
                        run: "remote-run".into(),
                    },
                    0,
                )
            })
            .await
            .unwrap();
        assert!(matches!(claim, ClaimOutcome::Granted(_)));
        drop(gate);
        drop(agent);
        drop(held);
        let other = criterion_within(
            "unrelated dispatch after cancellation",
            runtime.dispatch(dispatch(LOCAL, "local")),
        )
        .await
        .unwrap();
        let other = criterion_within("unrelated worker finish", other.wait())
            .await
            .unwrap();
        assert!(
            matches!(other.as_ref(), Ok(Outcome::Finished(_))),
            "{other:?}"
        );
        assert_eq!(proof.state(), Completion::Pending);
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
        assert!(!root.path().join("agent-ready").exists());
        faults.resume_reap();
        criterion_within("original native reap after cancellation", async {
            while proof.state() == Completion::Pending {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(matches!(proof.state(), Completion::Reaped(_)));
        if let Some(retry) = native_retry {
            let Completion::Reaped(outcome) = proof.state() else {
                unreachable!();
            };
            let signals = faults.signals_sent();
            assert_eq!(retry.prove_within(REAP_BOUND).await.unwrap(), outcome);
            assert_eq!(faults.signals_sent(), signals);
        }
        drop(input);
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        assert_eq!(
            criterion_within("shutdown", runtime.shutdown())
                .await
                .failed,
            0
        );
        criterion_within("close SQLite", f.sqlite.as_ref().unwrap().close())
            .await
            .unwrap();
        drop(seal);
        return;
    }

    if stop == CriterionStop::PreSpawnRefused {
        agent.proceed();
        let result = criterion_within("pre-spawn refusal", job.wait())
            .await
            .unwrap();
        assert!(
            matches!(result.as_ref(),
            Err(Error::Completion { primary, finish: Disposition::Committed, .. })
            if matches!(primary.as_ref(), Error::Process(error)
                if error.to_string().contains("workspace"))),
            "{result:?}"
        );
        assert!(removed_workspace.is_dir());
        std::fs::rename(removed_workspace, workspace_root).unwrap();
        assert!(
            held.try_recv().is_err(),
            "criterion launched a native child"
        );
        assert!(!root.path().join("criterion-ready").exists());
        assert!(work.is_idle());
        assert!(manager.reap_faults().unproved().is_empty());
        assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 1);
        let view = f.storage.read(caller()).await.unwrap();
        assert!(view.read_lease(ORIGINAL).await.unwrap().is_none());
        assert!(
            matches!(view.get(EntityKind::Run, RUN).await.unwrap().unwrap().entity,
            Entity::Run(run) if run.status == RunStatus::Succeeded)
        );
        assert!(matches!(
            view.get(EntityKind::Task, ORIGINAL).await.unwrap().unwrap().entity,
            Entity::Task(task) if task.status == TaskStatus::Review && task.review_results.is_none()
        ));
        drop(view);
        assert_eq!(
            criterion_within("shutdown", runtime.shutdown())
                .await
                .failed,
            1
        );
        criterion_within("close SQLite", f.sqlite.as_ref().unwrap().close())
            .await
            .unwrap();
        drop(seal);
        return;
    }
    let ordinary_physical = stop == CriterionStop::StartNativeReleaseRefused;
    let physical_silent = ordinary_physical || criterion_physical;
    let silent = stop == CriterionStop::SilentBeforeRelease || physical_silent;
    let mut bootstrap_input = if ordinary_physical {
        first_bootstrap
    } else {
        (silent && !criterion_physical).then(|| faults.keep_next_bootstrap_open())
    };
    let (held_child, ready) = if stop.during_start() {
        (agent, None)
    } else if stop == CriterionStop::AgentCancelled {
        (agent, Some("agent-ready"))
    } else {
        agent.proceed();
        if criterion_physical {
            let (reached, proceed) = start_barrier
                .take()
                .expect("criterion admission rendezvous");
            criterion_within("ordinary proof before criterion launch", reached)
                .await
                .unwrap();
            assert!(work.is_idle());
            bootstrap_input = Some(faults.keep_next_bootstrap_open());
            faults.pause_settle(SettleStage::WhileLive);
            proceed.send(()).unwrap();
        }
        let criterion = criterion_within("held criterion", held.recv())
            .await
            .unwrap();
        let ready = matches!(
            stop,
            CriterionStop::Deadline | CriterionStop::SupervisionCancelled
        )
        .then_some("criterion-ready");
        (criterion, ready)
    };
    let identity = held_child.identity.clone();
    let bootstrap_input = match bootstrap_input {
        Some(input) => Some(
            criterion_within("held bootstrap input", input)
                .await
                .unwrap(),
        ),
        None => None,
    };
    let signals_at_pause = faults.signals_sent();
    if silent {
        if !physical_silent {
            faults.pause_settle(SettleStage::WhileLive);
        }
        criterion_within("silent advisory on a live original child", async {
            while faults.settle_paused_at() != Some(SettleStage::WhileLive) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert_eq!(
            manager.observe(identity.pid).unwrap(),
            Some(identity.start.clone())
        );
    } else if lost {
        faults.lose_proof();
    } else {
        faults.inject_inconclusive_wait();
    }
    // For the agent branch, release publishes the Running row. Its explicit
    // marker proves the child reached supervision before we cancel.
    let authority_refused = stop == CriterionStop::AuthorityRefused;
    let before_outcome = authority_refused.then(|| {
        let (reached, returned) = oneshot::channel();
        let (resume, wait) = oneshot::channel();
        *control.seams.before_worker_outcome.lock().unwrap() = Some((reached, wait));
        (returned, resume)
    });
    if authority_refused {
        f.storage
            .transaction(caller(), Lane::Entities, |u| {
                let old = u.get(EntityKind::Agent, "original")?.unwrap();
                let Entity::Agent(mut agent) = old.entity else {
                    unreachable!()
                };
                agent.current_task = None;
                u.update(Entity::Agent(agent), old.revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    let physical_observation = if criterion_physical {
        assert_eq!(
            manager.held_advisory_state(&identity).unwrap(),
            orch_core::process::ExitState::Pending
        );
        let (send, receive) = oneshot::channel();
        *control.seams.criterion_physical_observation.lock().unwrap() = Some(send);
        Some(receive)
    } else {
        None
    };
    let before_release = tokio::time::Instant::now();
    let before = if let Some((reached, proceed)) = start_barrier {
        held_child.proceed();
        criterion_within("ordinary start barrier", reached)
            .await
            .unwrap();
        if stop == CriterionStop::StartDeliveryCancelled {
            appeared(&root.path().join("agent-ready")).await;
        } else {
            assert!(!root.path().join("agent-ready").exists());
        }
        assert_eq!(
            manager.observe(identity.pid).unwrap(),
            Some(identity.start.clone())
        );
        let before = criterion_rows(&f, ORIGINAL, RUN).await;
        if stop == CriterionStop::StartNativeReleaseRefused {
            // Seal the work gate before physical release, while the original
            // reaper is paused with both proof and advisory still pending.
            // The caller's continuation must be the first cleanup request.
            work.seal();
            assert!(!control.cancelled());
            assert_eq!(faults.settle_paused_at(), Some(SettleStage::WhileLive));
            assert_eq!(faults.signals_sent(), signals_at_pause);
        } else {
            assert!(runtime.cancel(ORIGINAL).await);
        }
        proceed.send(()).unwrap();
        before
    } else if stop == CriterionStop::AgentCancelled {
        held_child.proceed();
        appeared(&root.path().join("agent-ready")).await;
        criterion_rows(&f, ORIGINAL, RUN).await
    } else {
        let before = criterion_rows(&f, ORIGINAL, RUN).await;
        if stop == CriterionStop::HoldRefusedAfterLaunch {
            assert_eq!(
                manager.observe(identity.pid).unwrap(),
                Some(identity.start.clone())
            );
            held_child.refuse();
        } else {
            held_child.proceed();
        }
        before
    };
    assert!(
        matches!(&before.task.entity, Entity::Task(task) if task.status == TaskStatus::InProgress)
    );
    assert!(matches!(&before.run.entity, Entity::Run(run) if run.status == RunStatus::Running));
    assert!(
        before.start_intent.as_ref().is_some_and(|intent| {
            intent.payload.run() == Some(RUN) && intent.done_at.is_some()
        })
    );
    assert!(before.disposal_intent.is_none());
    assert!(before.result.is_none());
    drop(held);

    if let Some(ready) = ready {
        appeared(&root.path().join(ready)).await;
        assert!(!control.cancelled());
        assert_eq!(
            manager.observe(identity.pid).unwrap(),
            Some(identity.start.clone())
        );
        if stop != CriterionStop::Deadline {
            assert!(runtime.cancel(ORIGINAL).await);
        }
    }
    let hold_before_fatal = if let Some((returned, resume)) = before_outcome {
        criterion_within("criterion return before fatal classification", returned)
            .await
            .unwrap();
        let held = runtime.continuations.claims_held();
        let failed = runtime.admission_failed();
        resume.send(()).unwrap();
        Some((held, failed))
    } else {
        None
    };
    let result = criterion_within("unresolved caller return", job.wait())
        .await
        .unwrap();
    if let Some(observed) = physical_observation {
        let (started, parent_cancelled, adapter_cancelled, advisory) =
            criterion_within("physical release observation", observed)
                .await
                .unwrap();
        assert!(!parent_cancelled && !adapter_cancelled);
        assert!(advisory.is_none());
        assert_eq!(
            manager.held_advisory_state(&identity).unwrap(),
            orch_core::process::ExitState::Pending
        );
        assert!(started.elapsed() < REAP_BOUND * 2 + Duration::from_secs(2));
        let probe = probe.as_ref().unwrap();
        assert!(probe.worker_exited());
        assert!(probe.reply_closed());
        assert_eq!(factory.worker_permits_available(), 1);
        assert_eq!(spool.submissions.load(Ordering::SeqCst), 0);
    }
    assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
    assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
    if stop == CriterionStop::Deadline {
        assert!(!control.cancelled(), "deadline fixture cancelled the run");
    }
    let mut first_proof = None;
    let cleanup = match (stop, result.as_ref()) {
        (stop, Err(Error::Start(error))) if stop.during_start() => {
            let StartError::AfterClaim(failure) = error.as_ref() else {
                panic!("ordinary start lost its claim failure: {error:?}");
            };
            assert_eq!(failure.phase, StartPhase::RunningConfirmed);
            assert_eq!(failure.claim.process.as_ref(), Some(&identity));
            match stop {
                CriterionStop::StartReleaseCancelled => {
                    assert!(matches!(failure.cause.as_ref(), StartError::Cancelled));
                    assert!(!root.path().join("agent-ready").exists());
                }
                CriterionStop::StartNativeReleaseRefused => {
                    assert!(matches!(failure.cause.as_ref(), StartError::Process(cause)
                        if cause.to_string() == "held child unavailable"));
                    assert!(
                        failure.cleanup.is_none(),
                        "physical refusal bypasses legacy stop"
                    );
                    assert!(
                        matches!(*control.phase.lock().unwrap(), ControlPhase::Open),
                        "native release refusal did not use coordinator cancellation"
                    );
                    assert!(!root.path().join("agent-ready").exists());
                }
                CriterionStop::StartDeliveryCancelled => {
                    assert!(matches!(failure.cause.as_ref(), StartError::Process(_)));
                    assert!(failure.cleanup.is_none());
                }
                _ => unreachable!(),
            }
            let cleanup = failure
                .delivery_cleanup
                .as_ref()
                .expect("ordinary start continuation cleanup");
            assert_start_reap_precedence(
                failure,
                ReapUnresolved::of(cleanup).expect("ordinary start kept typed custody"),
            );
            cleanup
        }
        (
            CriterionStop::CancelBeforeRelease
            | CriterionStop::SilentBeforeRelease
            | CriterionStop::AuthorityRefused,
            Err(Error::Reap { primary, cleanup }),
        ) => {
            assert_eq!(primary.as_deref(), Some("criterion aborted before release"));
            let orch_core::Error::Io { source, .. } = cleanup else {
                panic!("cancellation lost the explicit abort results: {cleanup:?}");
            };
            let abort = source
                .get_ref()
                .and_then(|error| error.downcast_ref::<CriterionAbort>())
                .expect("typed abort results");
            if authority_refused {
                assert!(matches!(
                    abort.authority,
                    Some(Error::Store(StoreError::StaleEpoch))
                ));
            } else {
                assert!(abort.authority.is_none());
            }
            if lost {
                let first = abort
                    .child
                    .as_ref()
                    .and_then(ReapUnresolved::of)
                    .expect("first abort kept Lost typed");
                assert_eq!(first.identity, identity);
                assert_eq!(first.state, Completion::Lost);
            } else {
                let first = ReapUnresolved::of(abort.child.as_ref().expect("bounded first abort"))
                    .expect("first abort retained the proof capability");
                assert_eq!(first.identity, identity);
                assert_eq!(first.state, Completion::Pending);
                first_proof = Some(first);
            }
            abort
                .continuation
                .as_ref()
                .expect("explicit continuation abort result")
        }
        (_, Err(Error::Reap { primary, cleanup })) => {
            match stop {
                CriterionStop::Deadline => {
                    assert_eq!(primary.as_deref(), Some("criterion timed out"))
                }
                CriterionStop::SupervisionCancelled => {
                    assert_eq!(primary.as_deref(), Some("criterion cancelled"))
                }
                CriterionStop::HoldRefusedAfterLaunch => {
                    assert_eq!(
                        primary.as_deref(),
                        Some("criterion hold failed before proof")
                    )
                }
                CriterionStop::ReleaseRefused | CriterionStop::CriterionPhysicalRefused => {
                    assert_eq!(primary.as_deref(), Some("held child unavailable"))
                }
                CriterionStop::DeliveryCancelled => {
                    assert!(primary.as_deref().unwrap().contains("held execute"))
                }
                CriterionStop::AgentCancelled => assert!(primary.is_none(), "{primary:?}"),
                CriterionStop::CancelBeforeRelease
                | CriterionStop::SilentBeforeRelease
                | CriterionStop::AuthorityRefused
                | CriterionStop::PreSpawnRefused
                | CriterionStop::StartPreparingCancelled
                | CriterionStop::StartNativeLaunchCancelled
                | CriterionStop::StartNativeLaunchReapedAfterCancel
                | CriterionStop::StartNativeReplyLost
                | CriterionStop::CriterionNativeReplyLost
                | CriterionStop::CriterionSetupRefused
                | CriterionStop::StartSetupRefused
                | CriterionStop::CriterionDeliveryDrop
                | CriterionStop::StartDeliveryDrop
                | CriterionStop::StartPreparingHoldRefused
                | CriterionStop::StartPreSpawnRefused
                | CriterionStop::StartReleaseCancelled
                | CriterionStop::StartNativeReleaseRefused
                | CriterionStop::StartDeliveryCancelled => {
                    panic!("cancellation lost the explicit abort results")
                }
            }
            cleanup
        }
        _ => panic!("{stop:?}, lost={lost}: expected retained caller reap, got {result:?}"),
    };
    let unresolved = ReapUnresolved::of(cleanup).expect("typed original proof capability");
    assert_eq!(unresolved.identity, identity);
    if stop == CriterionStop::HoldRefusedAfterLaunch {
        assert_eq!(unresolved.refusal(), Some("test hold refused"));
    }
    if stop == CriterionStop::AgentCancelled {
        assert_supervision_reap_precedence(unresolved);
    }
    assert_eq!(
        unresolved.state,
        if lost {
            Completion::Lost
        } else {
            Completion::Pending
        }
    );
    if matches!(
        stop,
        CriterionStop::CancelBeforeRelease
            | CriterionStop::SilentBeforeRelease
            | CriterionStop::AuthorityRefused
            | CriterionStop::HoldRefusedAfterLaunch
            | CriterionStop::ReleaseRefused
            | CriterionStop::CriterionPhysicalRefused
    ) {
        assert!(
            !root.path().join("criterion-ready").exists(),
            "held command ran"
        );
    }

    // Exercise the atomic latch before the join is collected and the joined
    // failure accounting afterward. A native release refusal seals this test
    // manager, so the unrelated local launch is exercised on the open manager.
    if authority_refused {
        assert!(matches!(runtime.admit_claim().await, Err(Error::Stopped)));
        assert!(matches!(
            runtime.dispatch(dispatch(LOCAL, "local")).await,
            Err(Error::Stopped)
        ));
        let report = criterion_within("fatal authority worker join", runtime.drain()).await;
        assert_eq!(report.failed, 1);
        assert!(
            runtime
                .take_results()
                .await
                .iter()
                .any(|entry| Arc::ptr_eq(entry, &result))
        );
        faults.resume_reap();
    } else {
        if silent {
            let waits = if physical_silent { 1 } else { 2 };
            assert!(before_release.elapsed() >= REAP_BOUND * waits);
            assert_eq!(faults.settle_paused_at(), Some(SettleStage::WhileLive));
            assert_eq!(faults.signals_sent(), signals_at_pause);
            assert_eq!(
                manager.observe(identity.pid).unwrap(),
                Some(identity.start.clone())
            );
        } else if !lost {
            assert!(faults.inconclusive_wait_seen());
            assert!(faults.unproved().contains(&identity));
        }
        let gate = criterion_within("unrelated claim admission", runtime.admit_claim())
            .await
            .unwrap()
            .unwrap();
        let remote = criterion_within(
            "unrelated SQLite claim",
            f.storage.transaction(caller(), Lane::Claims, |u| {
                u.claim_lease(
                    &NewLease {
                        task: REMOTE.into(),
                        agent: "remote".into(),
                        run: "remote-run".into(),
                    },
                    0,
                )
            }),
        )
        .await
        .unwrap();
        assert!(matches!(remote, ClaimOutcome::Granted(_)));
        drop(gate);
        let report = criterion_within("worker join", runtime.drain()).await;
        let retained = runtime.take_results().await;
        assert!(retained.iter().any(|entry| Arc::ptr_eq(entry, &result)));
        if stop != CriterionStop::ReleaseRefused && !physical_silent {
            let unrelated = criterion_within(
                "unrelated dispatch",
                runtime.dispatch(dispatch(LOCAL, "local")),
            )
            .await
            .unwrap();
            let finished = criterion_within("unrelated finish", unrelated.wait())
                .await
                .unwrap();
            assert!(
                matches!(finished.as_ref(), Ok(Outcome::Finished(_))),
                "{finished:?}"
            );
        }
        assert_eq!(report.failed, 0);
        if silent {
            assert_eq!(faults.settle_paused_at(), Some(SettleStage::WhileLive));
            assert_eq!(
                manager.observe(identity.pid).unwrap(),
                Some(identity.start.clone())
            );
            assert_eq!(unresolved.completion().state(), Completion::Pending);
            if criterion_physical {
                assert_eq!(
                    manager.held_advisory_state(&identity).unwrap(),
                    orch_core::process::ExitState::Pending
                );
            }
        }
        assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
        if !lost {
            assert!(
                faults.unproved().contains(&identity),
                "unrelated work waited for proof"
            );
            // Keep the input open until the reaper can act on the already
            // queued abort. Dropping it first could exit the bootstrap by EOF.
            faults.resume_reap();
        }
    }
    criterion_within("original native admission and publication", async {
        while !work.is_idle() || !faults.unproved().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    drop(bootstrap_input);
    assert!(manager.retain_child(&identity).is_err());
    let signals = faults.signals_sent();
    if criterion_physical {
        assert_eq!(signals, signals_at_pause + 1);
    }
    let proof = unresolved.prove_within(Duration::from_millis(350)).await;
    if lost {
        let refusal = proof.expect_err("Lost is a definitive refusal");
        let refusal = ReapUnresolved::of(&refusal).unwrap();
        assert_eq!(refusal.identity, identity);
        assert_eq!(refusal.state, Completion::Lost);
    } else {
        let proof = proof.expect("first request after publication still proves the original reap");
        assert!(proof.code.is_some() || proof.signal.is_some());
        if let Some(first) = first_proof {
            assert_eq!(
                first
                    .prove_within(Duration::from_millis(350))
                    .await
                    .unwrap(),
                proof
            );
        }
    }
    assert_eq!(faults.signals_sent(), signals);
    assert_eq!(criterion_rows(&f, ORIGINAL, RUN).await, before);
    assert_eq!(control.seams.finish_submissions.load(Ordering::Relaxed), 0);
    assert_eq!(
        criterion_within("shutdown", runtime.shutdown())
            .await
            .failed,
        usize::from(authority_refused)
    );
    criterion_within("close SQLite", f.sqlite.as_ref().unwrap().close())
        .await
        .unwrap();
    drop(seal);
    if let Some(observed) = hold_before_fatal {
        assert_eq!(
            observed,
            (true, false),
            "criterion custody must hold claims before the fatal latch"
        );
    }
    eprintln!(
        "E251_CALLER stop={stop:?} lost={lost} finish_submissions=0 durable_rows_unchanged=true"
    );
}

#[derive(Debug, PartialEq)]
struct RunFootprint {
    task: Record,
    run: Record,
    agent: Record,
    /// Absent once the claim's lease was released by anyone.
    lease: Option<Lease>,
    request_key: orch_core::store::request_keys::KeyCheck,
    restart_binding: Option<orch_core::store::leases::restart::RestartBinding>,
    start_intent: Option<orch_core::store::intents::Intent>,
    disposal_intent: Option<orch_core::store::intents::Intent>,
    retry: Option<orch_core::store::retries::Retry>,
    usage: Option<orch_core::RunUsage>,
    result: Option<orch_core::store::finish::RunResult>,
    events: Vec<orch_core::store::events::SequencedEvent>,
    event_gaps: Vec<orch_core::store::events::EventGap>,
}

async fn criterion_rows(f: &Fixture, task: &str, run: &str) -> RunFootprint {
    criterion_within("exact durable footprint", async {
        let view = f.storage.read(caller()).await.unwrap();
        let lease = view.read_lease(task).await.unwrap();
        let run_row = view.get(EntityKind::Run, run).await.unwrap().unwrap();
        let Entity::Run(stored_run) = &run_row.entity else {
            panic!("not a run row")
        };
        let agent_id = stored_run.agent_id.clone();
        let dispatch = Dispatch {
            task: task.into(),
            agent: agent_id.clone(),
            key: format!("criterion-custody-{task}"),
            explicit: false,
        };
        let (request_key, restart_binding) = f.storage.transaction(caller(), Lane::Claims, move |u| {
            let scope = orch_core::store::request_keys::RequestScope::of(u.caller(), &dispatch.key)?;
            Ok((
                u.check_request_key(&scope, "run.start", &request_hash(&dispatch).unwrap(), 0)?,
                u.get_restart_binding(&dispatch.task)?,
            ))
        }).await.unwrap();
        RunFootprint {
            task: view.get(EntityKind::Task, task).await.unwrap().unwrap(),
            run: run_row,
            agent: view.get(EntityKind::Agent, &agent_id).await.unwrap().unwrap(),
            lease,
            request_key,
            restart_binding,
            // This fixture creates its first process-start intent for the
            // original run. The ordinary shared workspace has no removal intent.
            start_intent: view.read_intent(1).await.unwrap(),
            disposal_intent: view.read_pending_intents(0, 100).await.unwrap().into_iter()
                .find(|intent| matches!(&intent.payload, orch_core::store::intents::IntentPayload::WorkspaceRemove { task: owned, .. } if owned == task)),
            retry: view.read_retry(task).await.unwrap(),
            usage: view.read_run_usage(run).await.unwrap(),
            result: view.read_run_result(run).await.unwrap(),
            events: view.read_events(run, 0, 1000).await.unwrap(),
            event_gaps: view.read_event_gaps(run).await.unwrap(),
        }
    }).await
}

/// E253 L: caller settlement, disposal and post-receipt evidence (RQ-1 … RQ-15).
/// Every case drives the coordinator's own functions over real SQLite and the
/// real finish owner, with synthetic faults only, and compares independent
/// durable snapshots rather than the outward answer.
/// A single fresh X6 snapshot delegates every read except the selected intent
/// response. The underlying SQLite intent is read exactly once.
pub(super) struct X6IntentRead {
    original: orch_core::store::intents::Intent,
    offered: orch_core::store::intents::Intent,
    log: rq::Log,
}

impl X6IntentRead {
    pub(super) fn new(
        original: orch_core::store::intents::Intent,
        offered: orch_core::store::intents::Intent,
    ) -> Self {
        Self {
            original,
            offered,
            log: Default::default(),
        }
    }

    pub(super) fn wrap(self: Arc<Self>, inner: Box<dyn ReadSnapshot>) -> Box<dyn ReadSnapshot> {
        assert_eq!(inner.caller(), &caller());
        rq::x6_intent_view(inner, self)
    }

    pub(super) fn assert_once(&self) {
        assert_eq!(
            *self.log.lock().unwrap(),
            [
                "view-run",
                "view-lease",
                "x6-intent",
                "view-task",
                "view-agent"
            ],
            "X6 selected snapshot must perform exactly one complete receipt read"
        );
    }

    fn respond(
        &self,
        id: u64,
        row: Option<orch_core::store::intents::Intent>,
    ) -> Option<orch_core::store::intents::Intent> {
        assert_eq!(
            id, self.original.id,
            "X6 read selected the wrong intent key"
        );
        assert_eq!(row.as_ref(), Some(&self.original));
        rq::note(&self.log, "x6-intent");
        Some(self.offered.clone())
    }
}

mod rq {
    use super::*;
    use crate::container::finish_spool::port::DecisionContext;
    use crate::orchestrator::lifecycle_v2::{
        completion::Effects,
        finish::{CommitControl, CommitFault, disposal_test_spool, synthetic_sqlite},
    };
    use orch_core::store::UnitOfWork;
    use std::collections::VecDeque;
    use tokio::sync::Notify;

    /// A held evidence readback: `entered` fires on each readback and the
    /// readback waits for `release`. The first `refusals` readbacks fail.
    pub(super) struct Hold {
        pub entered: Notify,
        pub release: Notify,
        pub readbacks: AtomicUsize,
        pub refusals: usize,
        pub answers: std::sync::Mutex<Vec<bool>>,
        pub readback_trace: std::sync::Mutex<Option<(X5Trace, FinishRecord)>>,
    }
    impl Hold {
        pub(super) fn new(refusals: usize) -> Arc<Self> {
            Arc::new(Self {
                entered: Notify::new(),
                release: Notify::new(),
                readbacks: AtomicUsize::new(0),
                refusals,
                answers: Default::default(),
                readback_trace: Default::default(),
            })
        }
    }
    struct Observe {
        inner: Arc<dyn orch_core::store::CommitEvidence>,
        hold: Arc<Hold>,
    }
    #[async_trait::async_trait]
    impl orch_core::store::CommitEvidence for Observe {
        async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
            let n = self.hold.readbacks.fetch_add(1, Ordering::SeqCst) + 1;
            self.hold.entered.notify_one();
            self.hold.release.notified().await;
            if n <= self.hold.refusals {
                return Err(StoreError::Backend(orch_core::Error::other(
                    "synthetic readback refusal",
                )));
            }
            let answer = self.inner.committed(view).await?;
            self.hold.answers.lock().unwrap().push(answer);
            if answer
                && let Some((trace, record)) = self.hold.readback_trace.lock().unwrap().as_ref()
            {
                trace
                    .lock()
                    .unwrap()
                    .push(X5Event::Readback(record.clone()));
            }
            Ok(answer)
        }
    }

    /// One scripted answer for one entity-lane write.
    pub(super) enum Act {
        Pass,
        /// Returned before the callback runs: a definite non-commit.
        Refuse(fn() -> StoreError),
        /// Commit an intervening change before admitting the requested callback.
        ChangeBeforeWrite(WriteWork),
        /// Signal from the disposal poll that returns the failed write, with
        /// the retry timer frozen until the test has stopped the registry.
        RefuseBeforeDisposalWait(Arc<Notify>),
        /// The write commits for real, then its receipt is lost: the caller sees
        /// an unresolved `Backend` although the state is durable.
        CommitThenLost,
        /// The callback runs, then the real writer's COMMIT is unknown.
        Unknown {
            fault: CommitFault,
            hold: Option<Arc<Hold>>,
        },
    }
    type ReadObserver = Box<dyn FnMut() + Send>;

    pub(super) struct Wire {
        inner: Arc<dyn Storage>,
        control: Option<CommitControl>,
        plan: std::sync::Mutex<VecDeque<Act>>,
        pub(super) refuse_running_publication: std::sync::atomic::AtomicBool,
        pub submissions: AtomicUsize,
        pub callbacks: Arc<AtomicUsize>,
        /// Answers for the next snapshot opens, in order: false refuses it.
        reads: std::sync::Mutex<VecDeque<bool>>,
        pub read_calls: AtomicUsize,
        // For an original-caller trace, workspace preparation can use the
        // same lane. Only a persisted finish admits the B4/B5 fault.
        pub finish_only: std::sync::Mutex<Option<Arc<SpoolWire>>>,
        pub before_unknown: std::sync::Mutex<Option<Arc<Hold>>>,
        pub completion_trace: std::sync::Mutex<Option<(X5Trace, Intent)>>,
        pub read_observer: std::sync::Mutex<Option<ReadObserver>>,
        views: std::sync::Mutex<VecDeque<Option<ViewFault>>>,
        pub log: Log,
    }
    impl Wire {
        pub(super) fn new(
            inner: Arc<dyn Storage>,
            control: Option<CommitControl>,
            log: Log,
        ) -> Arc<Self> {
            Arc::new(Self {
                inner,
                control,
                plan: Default::default(),
                refuse_running_publication: Default::default(),
                submissions: AtomicUsize::new(0),
                callbacks: Arc::new(AtomicUsize::new(0)),
                reads: Default::default(),
                read_calls: AtomicUsize::new(0),
                finish_only: Default::default(),
                before_unknown: Default::default(),
                completion_trace: Default::default(),
                read_observer: Default::default(),
                views: Default::default(),
                log,
            })
        }

        /// One entry per snapshot open, in order: how that snapshot misbehaves.
        pub(super) fn views_as(&self, faults: impl IntoIterator<Item = Option<ViewFault>>) {
            self.views.lock().unwrap().extend(faults);
        }
        pub(super) fn reads_as(&self, answers: impl IntoIterator<Item = bool>) {
            self.reads.lock().unwrap().extend(answers);
        }
        pub(super) fn script(&self, acts: impl IntoIterator<Item = Act>) {
            self.plan.lock().unwrap().extend(acts);
        }
    }
    #[async_trait::async_trait]
    impl Storage for Wire {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(observe) = self.read_observer.lock().unwrap().as_mut() {
                observe();
            }
            let ok = self.reads.lock().unwrap().pop_front().unwrap_or(true);
            note(&self.log, if ok { "read" } else { "read-refused" });
            if !ok {
                return Err(StoreError::Backend(orch_core::Error::other(
                    "synthetic snapshot refusal",
                )));
            }
            let fault = self.views.lock().unwrap().pop_front().flatten();
            let inner = self.inner.read(caller).await?;
            Ok(match fault {
                None => inner,
                Some(fault) => Box::new(View {
                    inner,
                    fault,
                    log: self.log.clone(),
                    x6_intent: None,
                }),
            })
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
            if lane == Lane::Claims
                && self
                    .refuse_running_publication
                    .swap(false, Ordering::SeqCst)
            {
                return Err(StoreError::Backend(orch_core::Error::other("overloaded")));
            }
            if lane == Lane::Entities {
                note(&self.log, "write");
            }
            let before_spool = self
                .finish_only
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|spool| spool.persists.load(Ordering::SeqCst) == 0);
            if lane != Lane::Entities || before_spool {
                if before_spool && lane == Lane::Entities {
                    note(&self.log, "pre-finish entity write");
                }
                return self
                    .inner
                    .write_daemon_owned(caller, lane, work, evidence)
                    .await;
            }
            self.submissions.fetch_add(1, Ordering::SeqCst);
            let act = self.plan.lock().unwrap().pop_front().unwrap_or(Act::Pass);
            let callbacks = self.callbacks.clone();
            match act {
                Act::Refuse(make) => Err(make()),
                Act::ChangeBeforeWrite(change) => {
                    self.inner.write(caller.clone(), lane, change).await?;
                    self.inner
                        .write_daemon_owned(
                            caller,
                            lane,
                            Box::new(move |unit| {
                                callbacks.fetch_add(1, Ordering::SeqCst);
                                work(unit)
                            }),
                            evidence,
                        )
                        .await
                }
                Act::RefuseBeforeDisposalWait(entered) => {
                    tokio::time::pause();
                    entered.notify_one();
                    Err(backend())
                }
                Act::CommitThenLost => {
                    self.inner
                        .write_daemon_owned(
                            caller,
                            lane,
                            Box::new(move |unit| {
                                callbacks.fetch_add(1, Ordering::SeqCst);
                                work(unit)
                            }),
                            evidence,
                        )
                        .await?;
                    Err(StoreError::Backend(orch_core::Error::other(
                        "storage_unavailable",
                    )))
                }
                Act::Pass => {
                    self.inner
                        .write_daemon_owned(
                            caller.clone(),
                            lane,
                            Box::new(move |unit| {
                                callbacks.fetch_add(1, Ordering::SeqCst);
                                work(unit)
                            }),
                            evidence,
                        )
                        .await?;
                    let observed = self.completion_trace.lock().unwrap().clone();
                    if let Some((trace, expected)) = observed {
                        let view = self.inner.read(caller).await?;
                        let completed = view.read_intent(expected.id).await?.unwrap();
                        assert_eq!(completed.payload, expected.payload);
                        assert_eq!(completed.created_at, expected.created_at);
                        assert!(
                            completed.done_at.is_some(),
                            "B9 requires a durable completion"
                        );
                        trace.lock().unwrap().push(X5Event::Completed(completed));
                    }
                    Ok(())
                }
                Act::Unknown { fault, hold } => {
                    let submission = self.before_unknown.lock().unwrap().take();
                    if let Some(submission) = submission {
                        submission.entered.notify_one();
                        submission.release.notified().await;
                    }
                    let control = self
                        .control
                        .clone()
                        .expect("SQLite commit fault controller");
                    let evidence = match hold {
                        Some(hold) => Arc::new(Observe {
                            inner: evidence,
                            hold,
                        }) as Arc<dyn CommitEvidence>,
                        None => evidence,
                    };
                    self.inner
                        .write_daemon_owned(
                            caller,
                            lane,
                            Box::new(move |unit| {
                                callbacks.fetch_add(1, Ordering::SeqCst);
                                work(unit)?;
                                control.arm(fault).unwrap();
                                Ok(())
                            }),
                            evidence,
                        )
                        .await
                }
            }
        }
    }

    use crate::container::finish_spool::port::{
        FinishTraversal, Result as SpoolResult, SelectedFinish, Selection, SpoolError,
        StoredFinish, TraversalStep,
    };
    use orch_core::workspace::{LocalWorkspace, MergeResult, TaskWorkspaceManager};
    use std::path::PathBuf;

    /// Ordered facts every double appends to, so a case can prove an order.
    pub(super) type Log = Arc<std::sync::Mutex<Vec<&'static str>>>;
    pub(super) fn note(log: &Log, what: &'static str) {
        log.lock().unwrap().push(what);
    }

    /// The spool beside the real one: scripted failures and exact counters.
    pub(super) struct SpoolWire {
        inner: Arc<dyn FinishSpool>,
        persist_ok: std::sync::Mutex<VecDeque<bool>>,
        pub persist_rejection: std::sync::Mutex<SpoolError>,
        pub persists: AtomicUsize,
        pub last_persist: std::sync::Mutex<Option<FinishRecord>>,
        pub traversals: AtomicUsize,
        pub traverse_fail: AtomicUsize,
        pub exact_calls: AtomicUsize,
        pub exact_fail: AtomicUsize,
        pub ack_calls: AtomicUsize,
        pub ack_fail: AtomicUsize,
        pub ack_ok: AtomicUsize,
        pub ack_retry: std::sync::Mutex<Option<Arc<Hold>>>,
        pub traverse_panic: AtomicUsize,
        pub log: Log,
    }
    impl SpoolWire {
        pub(super) fn new(inner: Arc<dyn FinishSpool>, log: Log) -> Arc<Self> {
            Arc::new(Self {
                inner,
                log,
                traverse_panic: AtomicUsize::new(0),
                persist_ok: Default::default(),
                persist_rejection: std::sync::Mutex::new(SpoolError::Unavailable),
                persists: AtomicUsize::new(0),
                last_persist: Default::default(),
                traversals: AtomicUsize::new(0),
                traverse_fail: AtomicUsize::new(0),
                exact_calls: AtomicUsize::new(0),
                exact_fail: AtomicUsize::new(0),
                ack_calls: AtomicUsize::new(0),
                ack_fail: AtomicUsize::new(0),
                ack_ok: AtomicUsize::new(0),
                ack_retry: Default::default(),
            })
        }
        /// Answers for the next persists, in order. Later ones succeed.
        pub(super) fn persists_as(&self, answers: impl IntoIterator<Item = bool>) {
            self.persist_ok.lock().unwrap().extend(answers);
        }
        fn take(counter: &AtomicUsize) -> bool {
            counter
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok()
        }
    }
    struct Selected {
        inner: Arc<dyn SelectedFinish>,
        wire: Arc<SpoolWire>,
    }
    #[async_trait::async_trait]
    impl SelectedFinish for Selected {
        fn record(&self) -> &StoredFinish {
            self.inner.record()
        }
        async fn acknowledge(&self) -> SpoolResult<()> {
            self.wire.ack_calls.fetch_add(1, Ordering::SeqCst);
            note(&self.wire.log, "ack");
            if SpoolWire::take(&self.wire.ack_fail) {
                return Err(SpoolError::Unavailable);
            }
            let retry = self.wire.ack_retry.lock().unwrap().take();
            if let Some(retry) = retry {
                retry.entered.notify_one();
                retry.release.notified().await;
            }
            self.inner.acknowledge().await?;
            self.wire.ack_ok.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    pub(super) struct SpoolHandle(pub(super) Arc<SpoolWire>);
    #[async_trait::async_trait]
    impl FinishSpool for SpoolHandle {
        async fn persist(&self, finish: FinishRecord) -> SpoolResult<()> {
            self.0.persists.fetch_add(1, Ordering::SeqCst);
            *self.0.last_persist.lock().unwrap() = Some(finish.clone());
            let ok = self
                .0
                .persist_ok
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(true);
            if !ok {
                return Err(*self.0.persist_rejection.lock().unwrap());
            }
            self.0.inner.persist(finish).await
        }
        async fn select(&self) -> SpoolResult<Selection> {
            self.0.inner.select().await
        }
        async fn traverse(&self, cursor: &FinishTraversal) -> SpoolResult<TraversalStep> {
            self.0.traversals.fetch_add(1, Ordering::SeqCst);
            note(&self.0.log, "traverse");
            assert!(
                !SpoolWire::take(&self.0.traverse_panic),
                "synthetic spool worker panic"
            );
            if SpoolWire::take(&self.0.traverse_fail) {
                return Err(SpoolError::Unavailable);
            }
            let mut step = self.0.inner.traverse(cursor).await?;
            if let Some(Ok(selected)) = step.entry.take() {
                step.entry = Some(Ok(Arc::new(Selected {
                    inner: selected,
                    wire: self.0.clone(),
                })));
            }
            Ok(step)
        }
        async fn select_exact(
            &self,
            finish: FinishRecord,
        ) -> SpoolResult<Option<Arc<dyn SelectedFinish>>> {
            self.0.exact_calls.fetch_add(1, Ordering::SeqCst);
            note(&self.0.log, "exact");
            if SpoolWire::take(&self.0.exact_fail) {
                return Err(SpoolError::Unavailable);
            }
            Ok(self.0.inner.select_exact(finish).await?.map(|inner| {
                Arc::new(Selected {
                    inner,
                    wire: self.0.clone(),
                }) as Arc<dyn SelectedFinish>
            }))
        }
    }

    /// What the next `cleanup_for_task` does to the synthetic workspace.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Clean {
        Remove,
        /// Refuses before touching anything.
        Fail,
        /// Removes the directory name, then fails with administration and ref
        /// residue recorded, as the production checked manager can.
        RemoveThenFail,
    }
    pub(super) struct Space {
        pub path: PathBuf,
        pub sentinel: PathBuf,
        plan: std::sync::Mutex<VecDeque<Clean>>,
        pub calls: AtomicUsize,
        pub log: Log,
        /// The recorded ref the production checked manager still holds.
        pub ref_present: std::sync::atomic::AtomicBool,
        /// Runs once, inside the first physical cleanup.
        pub hook: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }
    impl Space {
        pub(super) fn then(&self, acts: impl IntoIterator<Item = Clean>) {
            self.plan.lock().unwrap().extend(acts);
        }
        pub(super) fn dir(&self) -> bool {
            self.path.is_dir()
        }
        pub(super) fn sentinel(&self) -> bool {
            self.sentinel.is_file()
        }
    }
    #[async_trait::async_trait]
    impl TaskWorkspaceManager for Space {
        async fn prepare_for_task(
            &self,
            _: &Task,
            _: &Agent,
            _: &OrchestratorConfig,
        ) -> orch_core::Result<LocalWorkspace> {
            panic!("settlement must not prepare a workspace")
        }
        async fn changed_files_for_task(&self, _: &str, _: &str) -> orch_core::Result<Vec<String>> {
            panic!("settlement must not inspect a workspace")
        }
        async fn merge_back_for_task(&self, _: &str, _: &str) -> orch_core::Result<MergeResult> {
            panic!("settlement must not merge")
        }
        async fn cleanup_for_task(&self, _: &str, _: Option<&str>) -> orch_core::Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            note(&self.log, "cleanup");
            if let Some(hook) = self.hook.lock().unwrap().take() {
                hook();
            }
            let act = self
                .plan
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Clean::Remove);
            let present = self.path.exists();
            match act {
                Clean::Fail => Err(orch_core::Error::other("synthetic cleanup refusal")),
                Clean::RemoveThenFail => {
                    std::fs::remove_dir_all(&self.path).unwrap();
                    self.ref_present.store(true, Ordering::SeqCst);
                    Err(orch_core::Error::other("synthetic administration residue"))
                }
                Clean::Remove if !present && self.ref_present.load(Ordering::SeqCst) => {
                    // A missing directory whose recorded ref remains is refused.
                    Err(orch_core::Error::other("synthetic ref residue refusal"))
                }
                Clean::Remove => {
                    if present {
                        std::fs::remove_dir_all(&self.path).unwrap();
                    }
                    Ok(())
                }
            }
        }
    }

    /// How one snapshot misbehaves for the authorization reads (3.0a-3.0e).
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum ViewFault {
        Observe,
        RunError,
        RunMissing,
        RunChanged,
        LeaseChanged,
        LeaseError,
        LeaseMissing,
        TaskError,
        TaskMissing,
        TaskNotInProgress,
        TaskOtherAssignee,
        AgentError,
        AgentMissing,
        AgentOtherTask,
    }
    struct View {
        inner: Box<dyn ReadSnapshot>,
        fault: ViewFault,
        log: Log,
        x6_intent: Option<Arc<X6IntentRead>>,
    }

    pub(super) fn x6_intent_view(
        inner: Box<dyn ReadSnapshot>,
        selected: Arc<X6IntentRead>,
    ) -> Box<dyn ReadSnapshot> {
        Box::new(View {
            inner,
            fault: ViewFault::Observe,
            log: selected.log.clone(),
            x6_intent: Some(selected),
        })
    }
    fn refused() -> StoreError {
        StoreError::Backend(orch_core::Error::other("synthetic read refusal"))
    }
    #[async_trait::async_trait]
    impl orch_core::store::finish::FinishRead for View {
        async fn read_run_usage(
            &self,
            run: &str,
        ) -> orch_core::store::Result<Option<orch_core::RunUsage>> {
            self.inner.read_run_usage(run).await
        }
        async fn read_run_result(
            &self,
            run: &str,
        ) -> orch_core::store::Result<Option<orch_core::store::finish::RunResult>> {
            self.inner.read_run_result(run).await
        }
        async fn read_totals(
            &self,
        ) -> orch_core::store::Result<orch_core::store::finish::ProjectTotals> {
            self.inner.read_totals().await
        }
    }
    #[async_trait::async_trait]
    impl orch_core::store::retries::stream::RetryTextRead for View {
        async fn read_retry_text(
            &self,
            after: Option<&orch_core::store::retries::RetryCursor>,
            limit: usize,
            sink: Box<dyn orch_core::store::retries::stream::RetryTextSink>,
            cancellation: CancellationToken,
        ) -> std::result::Result<
            orch_core::store::retries::stream::RetryTextPage,
            orch_core::store::retries::stream::RetryStreamError,
        > {
            self.inner
                .read_retry_text(after, limit, sink, cancellation)
                .await
        }
    }
    #[async_trait::async_trait]
    impl orch_core::store::attention::AttentionRead for View {
        async fn read_attention(
            &self,
            id: u64,
        ) -> orch_core::store::Result<Option<orch_core::store::attention::Attention>> {
            self.inner.read_attention(id).await
        }
        async fn read_attention_page(
            &self,
            filter: orch_core::store::attention::AttentionFilter,
            after: Option<&orch_core::store::attention::AttentionCursor>,
            limit: usize,
        ) -> orch_core::store::Result<orch_core::store::attention::AttentionPage> {
            self.inner.read_attention_page(filter, after, limit).await
        }
    }
    #[async_trait::async_trait]
    impl orch_core::store::events::EventRead for View {
        async fn read_events(
            &self,
            run: &str,
            after_seq: u64,
            limit: usize,
        ) -> orch_core::store::Result<Vec<orch_core::store::events::SequencedEvent>> {
            self.inner.read_events(run, after_seq, limit).await
        }
        async fn read_events_tail(
            &self,
            run: &str,
            count: usize,
        ) -> orch_core::store::Result<Vec<orch_core::store::events::SequencedEvent>> {
            self.inner.read_events_tail(run, count).await
        }
        async fn read_event_gaps(
            &self,
            run: &str,
        ) -> orch_core::store::Result<Vec<orch_core::store::events::EventGap>> {
            self.inner.read_event_gaps(run).await
        }
    }
    #[async_trait::async_trait]
    impl orch_core::store::intents::IntentRead for View {
        async fn read_intent(
            &self,
            id: u64,
        ) -> orch_core::store::Result<Option<orch_core::store::intents::Intent>> {
            let row = self.inner.read_intent(id).await?;
            Ok(match &self.x6_intent {
                Some(selected) => selected.respond(id, row),
                None => row,
            })
        }
        async fn read_pending_intents(
            &self,
            after: u64,
            limit: usize,
        ) -> orch_core::store::Result<Vec<orch_core::store::intents::Intent>> {
            self.inner.read_pending_intents(after, limit).await
        }
    }
    #[async_trait::async_trait]
    impl orch_core::store::leases::LeaseRead for View {
        async fn read_lease(&self, task: &str) -> orch_core::store::Result<Option<Lease>> {
            note(&self.log, "view-lease");
            match self.fault {
                ViewFault::LeaseError => Err(refused()),
                ViewFault::LeaseMissing => Ok(None),
                ViewFault::LeaseChanged => Ok(self.inner.read_lease(task).await?.map(|mut l| {
                    l.epoch += 1;
                    l
                })),
                _ => self.inner.read_lease(task).await,
            }
        }
        async fn read_agent_lease(&self, agent: &str) -> orch_core::store::Result<Option<Lease>> {
            self.inner.read_agent_lease(agent).await
        }
        async fn read_leases(&self) -> orch_core::store::Result<Vec<Lease>> {
            if self.x6_intent.is_some() {
                note(&self.log, "view-lease");
            }
            self.inner.read_leases().await
        }
    }
    #[async_trait::async_trait]
    impl orch_core::store::retries::RetryRead for View {
        async fn read_retry(
            &self,
            task: &str,
        ) -> orch_core::store::Result<Option<orch_core::store::retries::Retry>> {
            self.inner.read_retry(task).await
        }
        async fn read_due_retries(
            &self,
            now_ms: i64,
            limit: usize,
        ) -> orch_core::store::Result<Vec<orch_core::store::retries::Retry>> {
            self.inner.read_due_retries(now_ms, limit).await
        }
        async fn read_retries(
            &self,
            after: Option<&orch_core::store::retries::RetryCursor>,
            limit: usize,
        ) -> orch_core::store::Result<orch_core::store::retries::RetryPage> {
            self.inner.read_retries(after, limit).await
        }
    }

    impl orch_core::store::expiry::ExpiryRead for View {}

    #[async_trait::async_trait]
    impl ReadSnapshot for View {
        async fn outbound_identity(
            &self,
            message: &orch_domain::Message,
        ) -> orch_core::store::Result<orch_core::store::outbound::OutboundIdentityMatch> {
            match self.x6_intent {
                Some(_) => self.inner.outbound_identity(message).await,
                None => Err(StoreError::Unrepresentable),
            }
        }

        fn caller(&self) -> &Caller {
            self.inner.caller()
        }
        async fn get(
            &self,
            kind: EntityKind,
            id: &str,
        ) -> orch_core::store::Result<Option<Record>> {
            note(
                &self.log,
                match kind {
                    EntityKind::Run => "view-run",
                    EntityKind::Task => "view-task",
                    EntityKind::Agent => "view-agent",
                    _ => "view-other",
                },
            );
            let row = self.inner.get(kind, id).await?;
            Ok(match (kind, self.fault) {
                (EntityKind::Run, ViewFault::RunError)
                | (EntityKind::Task, ViewFault::TaskError)
                | (EntityKind::Agent, ViewFault::AgentError) => return Err(refused()),
                (EntityKind::Run, ViewFault::RunMissing)
                | (EntityKind::Task, ViewFault::TaskMissing)
                | (EntityKind::Agent, ViewFault::AgentMissing) => None,
                (EntityKind::Run, ViewFault::RunChanged) => row.map(|mut r| {
                    r.revision = r.revision.next().unwrap();
                    r
                }),
                (EntityKind::Task, ViewFault::TaskNotInProgress) => row.map(|mut r| {
                    if let Entity::Task(t) = &mut r.entity {
                        t.status = TaskStatus::Done;
                    }
                    r
                }),
                (EntityKind::Task, ViewFault::TaskOtherAssignee) => row.map(|mut r| {
                    if let Entity::Task(t) = &mut r.entity {
                        t.assignee = Some("someone_else".into());
                    }
                    r
                }),
                (EntityKind::Agent, ViewFault::AgentOtherTask) => row.map(|mut r| {
                    if let Entity::Agent(a) = &mut r.entity {
                        a.current_task = Some("another_task".into());
                    }
                    r
                }),
                _ => row,
            })
        }
        async fn list(
            &self,
            filter: &Filter,
            page: &PageRequest,
        ) -> orch_core::store::Result<orch_core::store::Page<Record>> {
            self.inner.list(filter, page).await
        }
    }

    /// Everything a settlement can touch for the one claim under test.
    #[derive(Debug, Clone, PartialEq)]
    pub(super) struct Snap {
        pub run: Option<Record>,
        pub lease: Option<Lease>,
        pub other_lease: Option<Lease>,
        pub task: Option<Record>,
        pub agent: Option<Record>,
        pub retry: Option<orch_core::store::retries::Retry>,
        pub usage: Option<orch_core::RunUsage>,
        pub result: Option<orch_core::store::finish::RunResult>,
        pub totals: orch_core::store::finish::ProjectTotals,
        pub gaps: Vec<orch_core::store::events::EventGap>,
        pub intents: Vec<orch_core::store::intents::Intent>,
        /// The workspace-removal intent, open or done (id 2 after the start intent).
        pub removal: Option<orch_core::store::intents::Intent>,
        pub start_intent: Option<orch_core::store::intents::Intent>,
    }
    pub(super) struct AtClock(pub i64);
    impl orch_core::clock::Clock for AtClock {
        fn now_ms(&self) -> i64 {
            self.0
        }
        fn now_iso(&self) -> String {
            "2026-01-01T00:00:00.000Z".into()
        }
    }
    pub(super) const TASK: &str = "tsk_stop0001";
    pub(super) const RUN: &str = "run_0000001";
    pub(super) const OTHER_RUN: &str = "run_other001";

    pub(super) struct Rig {
        pub f: Fixture,
        pub _data: (tempfile::TempDir, Arc<orch_infra::data_dir::DataDir>),
        pub sql: Arc<orch_infra::sqlite::SqliteStorage>,
        pub wire: Arc<Wire>,
        pub runtime: Arc<Runtime>,
        pub spool: Arc<dyn FinishSpool>,
        pub sw: Arc<SpoolWire>,
        pub space: Arc<Space>,
        pub log: Log,
        /// The native admission: idle once every launched child is reaped.
        pub work: Arc<orch_infra::process::gate::SpawnWork>,
        pub task: Record,
        pub agent: Record,
        pub run: Record,
        pub lease: Lease,
        pub intent: orch_core::store::intents::Intent,
        /// Declared last so the held-process unwind runs after the rest.
        pub _seal: Box<dyn std::any::Any + Send + Sync>,
    }

    impl Rig {
        /// `lineage` replaces the owner's lineage when a case needs the storage
        /// to report an earlier one.
        pub(super) async fn new(lineage: Option<&str>) -> Rig {
            Self::build(lineage, None, None).await
        }
        /// `clock_ms` and `retry_delay_ms` pin the caller's clock and the
        /// configured retry delay, so a delay computation can overflow.
        pub(super) async fn build(
            lineage: Option<&str>,
            clock_ms: Option<i64>,
            retry_delay_ms: Option<u64>,
        ) -> Rig {
            Self::build_with_attempts(lineage, clock_ms, retry_delay_ms, 0, 3).await
        }

        pub(super) async fn build_with_attempts(
            lineage: Option<&str>,
            clock_ms: Option<i64>,
            retry_delay_ms: Option<u64>,
            previous_attempts: u32,
            max_attempts: u32,
        ) -> Rig {
            let f = Fixture::new("memory").await;
            let (root, data, sql, control) = synthetic_sqlite();
            let sql = Arc::new(sql);
            sql.transaction(caller(), Lane::Entities, move |u| {
                let mut task = orch_core::test_support::make_task();
                task.id = TASK.into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = previous_attempts;
                task.max_attempts = max_attempts;
                u.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "agent".into();
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                u.create(Entity::Agent(Box::new(agent)))?;
                Ok(())
            })
            .await
            .unwrap();
            let view = sql.read(caller()).await.unwrap();
            let task = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
            let agent = view.get(EntityKind::Agent, "agent").await.unwrap().unwrap();
            drop(view);
            let outcome = start::prepare_start(
                sql.as_ref(),
                caller(),
                start::StartRequest {
                    selection: crate::orchestrator::claim_v2::ClaimRequest {
                        task_id: TASK.into(),
                        task_revision: task.revision,
                        agent_id: "agent".into(),
                        agent_revision: agent.revision,
                        run_id: RUN.into(),
                        now_ms: 1_000,
                    },
                    explicit: false,
                    key: "synthetic-rq-request-1".into(),
                    request_sha256: "a".repeat(64),
                },
                orch_core::process::NoopSpawnAdmission.reserve().await,
                CancellationToken::new(),
            )
            .await
            .unwrap();
            let PrepareOutcome::Prepared(prepared) = outcome else {
                panic!("not prepared")
            };
            let log: Log = Default::default();
            let wire = Wire::new(sql.clone(), Some(control), log.clone());
            // `dependencies_for` drops the unwind seal, which closes the held
            // process manager; criteria launch real children, so keep it.
            let (manager, work, seal) = real(f.root.path());
            let ports =
                crate::container::diagnostic_fixture::native_runtime_ports(f.root.path()).await;
            // Its spool holds the data-directory lock the rig's own spool needs.
            drop(ports.spool);
            let mut deps = Dependencies {
                normal: None,
                inbound: None,
                storage: f.storage.clone(),
                caller: caller(),
                scratch: f.scratch.clone(),
                process: manager.clone(),
                factory: Arc::new(factory_for(ports.process, manager, 2)),
                admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                workspace: ports.workspace,
                config: orch_domain::default_config(),
                templates: ports.templates,
                skills: Arc::new(FakeSkillLoader::new()),
                clock: Arc::new(FixedClock::new()),
                ids: Arc::new(SeqIdGenerator::new()),
                events: Arc::new(crate::events::EventBus::new()),
                drop_completion_workspace: false,
            };
            deps.storage = wire.clone();
            if let Some(ms) = clock_ms {
                deps.clock = Arc::new(AtClock(ms));
            }
            if let Some(delay) = retry_delay_ms {
                deps.config.scheduling.retry_base_delay_ms = delay;
                deps.config.scheduling.retry_max_delay_ms = delay;
            }
            let workspace = f.root.path().join("synthetic-workspace");
            std::fs::create_dir(&workspace).unwrap();
            std::fs::write(workspace.join("sentinel"), b"workspace content").unwrap();
            let space = Arc::new(Space {
                sentinel: workspace.join("sentinel"),
                path: workspace,
                plan: Default::default(),
                calls: AtomicUsize::new(0),
                log: log.clone(),
                ref_present: std::sync::atomic::AtomicBool::new(false),
                hook: Default::default(),
            });
            deps.workspace = space.clone();
            let spool = disposal_test_spool(&f).await;
            let sw = SpoolWire::new(spool.clone(), log.clone());
            let owner_lineage = lineage.unwrap_or(&prepared.lease.lineage).to_owned();
            let runtime = Arc::new(
                Runtime::new(deps, Arc::new(SpoolHandle(sw.clone())), owner_lineage).unwrap(),
            );
            Rig {
                f,
                _data: (root, data),
                sql,
                wire,
                runtime,
                spool,
                sw,
                space,
                log,
                work,
                task: prepared.task.clone(),
                agent: prepared.agent.clone(),
                run: prepared.run.clone(),
                lease: prepared.lease.clone(),
                intent: prepared.intent.clone(),
                _seal: Box::new(seal),
            }
        }

        pub(super) async fn tx<R: Send + 'static>(
            &self,
            work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<R> + Send + 'static,
        ) -> R {
            self.sql
                .transaction(caller(), Lane::Entities, work)
                .await
                .unwrap()
        }

        pub(super) async fn snap(&self) -> Snap {
            Self::read_snap(self.sql.as_ref()).await
        }

        pub(super) async fn read_snap(storage: &dyn Storage) -> Snap {
            let view = storage.read(caller()).await.unwrap();
            let lease = view.read_lease(TASK).await.unwrap();
            let (own, other) = match lease {
                Some(l) if l.run == RUN => (Some(l), None),
                other => (None, other),
            };
            Snap {
                run: view.get(EntityKind::Run, RUN).await.unwrap(),
                lease: own,
                other_lease: other,
                task: view.get(EntityKind::Task, TASK).await.unwrap(),
                agent: view.get(EntityKind::Agent, "agent").await.unwrap(),
                retry: view.read_retry(TASK).await.unwrap(),
                usage: view.read_run_usage(RUN).await.unwrap(),
                result: view.read_run_result(RUN).await.unwrap(),
                totals: view.read_totals().await.unwrap(),
                gaps: view.read_event_gaps(RUN).await.unwrap(),
                intents: view.read_pending_intents(0, 100).await.unwrap(),
                removal: view.read_intent(2).await.unwrap(),
                start_intent: view.read_intent(1).await.unwrap(),
            }
        }

        /// The claim's rows read through the writer lane: usable after the logical
        /// clock was advanced, which the read pool's own clock does not follow.
        pub(super) async fn rows_via_writer(
            &self,
        ) -> (
            Option<Record>,
            Option<Lease>,
            Option<Record>,
            Option<Record>,
        ) {
            self.tx(|u| {
                Ok((
                    u.get(EntityKind::Run, RUN)?,
                    u.get_lease(TASK)?,
                    u.get(EntityKind::Task, TASK)?,
                    u.get(EntityKind::Agent, "agent")?,
                ))
            })
            .await
        }
        /// The run reached its terminal state while its claim stays recorded.
        pub(super) async fn end_run(&self) {
            self.tx(|u| {
                let row = u.get(EntityKind::Run, RUN)?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    panic!()
                };
                run.status = RunStatus::Failed;
                run.finished_at = Some("2026-01-01T00:00:00.000Z".into());
                u.update(Entity::Run(run), row.revision)?;
                Ok(())
            })
            .await;
        }
        pub(super) async fn drop_lease(&self) {
            let lease = self.lease.clone();
            self.tx(move |u| {
                u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                Ok(())
            })
            .await;
        }
        /// Another run holds the task's lease: the exact one is not current.
        pub(super) async fn replace_lease(&self) -> Lease {
            let lease = self.lease.clone();
            self.tx(move |u| {
                u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                let ClaimOutcome::Granted(replacement) = u.claim_lease(
                    &NewLease {
                        task: lease.task.clone(),
                        agent: "agent".into(),
                        run: OTHER_RUN.into(),
                    },
                    2_000,
                )?
                else {
                    panic!("replacement lease refused")
                };
                Ok(replacement)
            })
            .await
        }
        pub(super) async fn delete_run(&self) {
            self.tx(|u| {
                let row = u.get(EntityKind::Run, RUN)?.unwrap();
                u.delete(EntityKind::Run, RUN, row.revision)?;
                Ok(())
            })
            .await;
        }
        pub(super) async fn put_retry(&self) {
            self.tx(|u| {
                u.put_retry(&orch_core::store::retries::Retry {
                    task: TASK.into(),
                    attempt: 2,
                    due_at: 5_000,
                    error: "earlier".into(),
                })?;
                Ok(())
            })
            .await;
        }
        /// Assign the claimed task to a second agent that exists.
        pub(super) async fn reassign_task(&self) -> Record {
            self.tx(|u| {
                let row = u.get(EntityKind::Task, TASK)?.expect("claimed task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected task")
                };
                task.assignee = Some("replacement".into());
                u.update(Entity::Task(task), row.revision)?;
                let mut replacement = orch_core::test_support::make_agent();
                replacement.id = "replacement".into();
                u.create(Entity::Agent(Box::new(replacement)))
            })
            .await
        }
        pub(super) async fn clear_current_task(&self) {
            self.tx(|u| {
                let row = u.get(EntityKind::Agent, "agent")?.expect("claiming agent");
                let Entity::Agent(mut agent) = row.entity else {
                    panic!("expected agent")
                };
                agent.current_task = None;
                u.update(Entity::Agent(agent), row.revision)?;
                Ok(())
            })
            .await;
        }

        pub(super) fn terminal(&self, usage: bool) -> Terminal {
            Terminal {
                status: RunStatus::Failed,
                error: Some("synthetic failure".into()),
                result: Some("synthetic summary".into()),
                usage: if usage {
                    orch_core::RunUsage {
                        tokens_input: Some(5),
                        ..Default::default()
                    }
                } else {
                    orch_core::RunUsage::default()
                },
                runtime_ms: 7,
                now_ms: 3_000,
                error_kind: None,
                tokens: None,
            }
        }
        pub(super) fn parts(&self) -> (Task, Agent) {
            let (Entity::Task(task), Entity::Agent(agent)) =
                (self.task.entity.clone(), self.agent.entity.clone())
            else {
                panic!()
            };
            (*task, *agent)
        }
        /// A fresh Failed record for the claim: a retry is due while attempts
        /// remain, and `gap` is a collector loss the finish must carry.
        pub(super) fn record(&self, usage: bool, gap: bool) -> FinishRecord {
            let (task, agent) = self.parts();
            let mut record = finish_record(
                &self.runtime.deps,
                &task,
                &agent,
                &self.lease,
                self.terminal(usage),
                None,
            )
            .unwrap();
            if gap {
                record.event_gaps = vec![(0, 3)];
                record.last_event_number = Some(3);
            }
            record
        }
        /// Successful process exit followed by an unexecuted effects decision.
        pub(super) fn succeeded_with_effects_error(
            &self,
            configuration: Vec<orch_domain::ReviewCriterion>,
        ) -> FinishRecord {
            use crate::container::finish_spool::port::{CriteriaObservation, CriteriaState};

            let (task, agent) = self.parts();
            let mut record = finish_record(
                &self.runtime.deps,
                &task,
                &agent,
                &self.lease,
                Terminal {
                    status: RunStatus::Succeeded,
                    error: None,
                    ..self.terminal(true)
                },
                Some(TaskStatus::Review),
            )
            .unwrap();
            record.policy.decision = Some(DecisionContext::Criteria {
                configuration,
                observation: CriteriaObservation {
                    state: CriteriaState::Unexecuted,
                    results: vec![],
                },
            });
            record
        }

        pub(super) async fn refuse_completion_effects(&self) -> Result<Effects> {
            self.wire.reads_as([false]);
            let effects = crate::orchestrator::lifecycle_v2::completion::workspace(
                &self.runtime.deps,
                &self.run,
                &self.lease,
                &LocalWorkspace::SharedRoot {
                    project_root: self.f.root.path().to_path_buf(),
                },
                false,
                &crate::orchestrator::lifecycle_v2::criteria::Report::none(),
                crate::orchestrator::lifecycle_v2::completion::MergeCustody {
                    control: &Control::new(),
                    markers: None,
                    gated: true,
                },
            )
            .await;
            assert!(
                matches!(&effects, Err(Error::Store(StoreError::Backend(cause)))
                    if cause.to_string().contains("synthetic snapshot refusal")),
                "effects must fail at the real workspace authorization: {:?}",
                effects.err()
            );
            effects.map(|_| unreachable!("the workspace authorization was refused"))
        }

        /// A completed record that removes the workspace: Done by explicit
        /// override, with the removal intent.
        pub(super) fn removing(&self) -> FinishRecord {
            let (task, agent) = self.parts();
            let mut record = finish_record(
                &self.runtime.deps,
                &task,
                &agent,
                &self.lease,
                Terminal {
                    status: RunStatus::Succeeded,
                    error: None,
                    ..self.terminal(false)
                },
                Some(TaskStatus::Done),
            )
            .unwrap();
            record.policy.retry = None;
            record.policy.remove_workspace = true;
            record.policy.decision = Some(DecisionContext::ExplicitOverride);
            record
        }
        pub(super) async fn complete_with(
            &self,
            record: FinishRecord,
            effects: Result<Effects>,
        ) -> Result<Outcome> {
            settle_completed(
                &self.runtime.deps,
                &self.runtime.finish,
                &self.runtime.continuations.disposals,
                self.lease.clone(),
                effects,
                record,
                Collector::default(),
            )
            .await
        }
        pub(super) async fn complete_removing(&self, record: FinishRecord) -> Result<Outcome> {
            settle_completed(
                &self.runtime.deps,
                &self.runtime.finish,
                &self.runtime.continuations.disposals,
                self.lease.clone(),
                Ok(Effects {
                    branch: None,
                    approved: true,
                    remove: true,
                }),
                record,
                Collector::default(),
            )
            .await
        }
        /// B:1896-1912, through the coordinator's own function.
        pub(super) async fn complete(&self, record: FinishRecord) -> Result<Outcome> {
            settle_completed(
                &self.runtime.deps,
                &self.runtime.finish,
                &self.runtime.continuations.disposals,
                self.lease.clone(),
                Ok(Effects {
                    branch: None,
                    approved: false,
                    remove: false,
                }),
                record,
                Collector::default(),
            )
            .await
        }
        /// B:2183-2195, through the coordinator's own function.
        pub(super) async fn fail_start(&self, control: &Control) -> Result<Outcome> {
            self.fail_start_as(
                control,
                self.lease.clone(),
                StartError::Process(orch_core::Error::other("delivery failed")),
            )
            .await
        }
        /// The same, with the claim's lease (its lineage selects the owner's
        /// earlier-generation arms) and cause (`Cancelled` finishes Cancelled).
        pub(super) async fn fail_start_as(
            &self,
            control: &Control,
            lease: Lease,
            cause: StartError,
        ) -> Result<Outcome> {
            let (task, agent) = self.parts();
            let failure = Box::new(start::ClaimFailure {
                claim: start::ClaimedStart {
                    caller: caller(),
                    task: self.task.clone(),
                    agent_revision: self.agent.revision,
                    run: self.run.clone(),
                    lease,
                    intent: self.intent.clone(),
                    process: None,
                },
                phase: StartPhase::Preparing,
                cause: Box::new(cause),
                cleanup: None,
                delivery_cleanup: None,
                cleanup_outcome: None,
            });
            settle_failed_start(
                &self.runtime.deps,
                &self.runtime.finish,
                &self.runtime.serial,
                control,
                None,
                &task,
                &agent,
                Instant::now(),
                failure,
            )
            .await
        }
        pub(super) async fn close(self) {
            let _ = self.runtime.finish.shutdown().await;
        }
    }
    pub(super) fn is_run(snap: &Snap, status: RunStatus) -> bool {
        matches!(&snap.run, Some(Record { entity: Entity::Run(run), .. }) if run.status == status)
    }
    pub(super) fn invalid_finish() -> StoreError {
        StoreError::InvalidFinish("synthetic permanent refusal".into())
    }
    pub(super) fn backend() -> StoreError {
        StoreError::Backend(orch_core::Error::other("synthetic definite noncommit"))
    }
    pub(super) fn committed(outcome: &Result<Outcome>) -> bool {
        matches!(outcome, Ok(Outcome::Finished(Disposition::Committed)))
    }
    pub(super) fn closed(outcome: &Result<Outcome>) -> bool {
        matches!(outcome, Ok(Outcome::Finished(Disposition::Closed)))
    }
}

/// RQ-12: release and close footprints, compared by durable snapshot.
mod rq12 {
    use super::rq::*;
    use super::*;
    use orch_core::store::events::EventGap;

    fn gap() -> Vec<EventGap> {
        vec![EventGap {
            after_seq: 0,
            dropped: 3,
        }]
    }
    fn unchanged_but(before: &Snap, after: &Snap, lease: bool, run: bool, gaps: bool) {
        assert_eq!(after.task, before.task, "task");
        assert_eq!(after.agent, before.agent, "agent");
        assert_eq!(after.retry, before.retry, "retry");
        assert_eq!(after.result, before.result, "result");
        assert_eq!(after.totals, before.totals, "totals");
        assert_eq!(after.intents, before.intents, "intents");
        if !lease {
            assert_eq!(after.lease, before.lease, "own lease");
            assert_eq!(after.other_lease, before.other_lease, "replacement lease");
        }
        if !run {
            assert_eq!(after.run, before.run, "run");
        }
        if !gaps {
            assert_eq!(after.gaps, before.gaps, "gaps");
        }
    }

    /// (a) unfinished run + exact lease: the whole finish.
    pub(super) async fn finished(rig: &Rig) -> (Snap, Snap) {
        let before = rig.snap().await;
        let out = rig.complete(rig.record(true, true)).await;
        assert!(committed(&out), "{out:?}");
        let after = rig.snap().await;
        assert!(is_run(&after, RunStatus::Failed));
        assert!(after.lease.is_none() && after.other_lease.is_none());
        assert_ne!(after.task, before.task, "task finished");
        assert_ne!(after.agent, before.agent, "agent finished");
        assert!(after.retry.is_some(), "retry stored");
        assert!(after.result.is_some(), "result stored");
        assert_eq!(after.totals.runs, 1);
        assert_eq!(after.gaps, gap(), "gap");
        assert_eq!(after.usage.as_ref().unwrap().tokens_input, Some(5));
        (before, after)
    }
    /// (b) already-ended run + exact lease: ReleasedOnly.
    pub(super) async fn released_only(rig: &Rig, usage: bool) -> (Snap, Snap) {
        rig.end_run().await;
        let before = rig.snap().await;
        assert!(before.lease.is_some());
        let out = rig.complete(rig.record(usage, true)).await;
        assert!(committed(&out), "{out:?}");
        let after = rig.snap().await;
        assert!(
            after.lease.is_none() && after.other_lease.is_none(),
            "lease released"
        );
        assert_eq!(after.gaps, gap(), "fresh gap persisted with the release");
        assert!(is_run(&after, RunStatus::Failed), "earlier outcome kept");
        if usage {
            assert_eq!(after.usage.as_ref().unwrap().tokens_input, Some(5));
        } else {
            assert_eq!(after.usage, before.usage);
        }
        unchanged_but(&before, &after, true, usage, true);
        (before, after)
    }
    /// (c) matched epoch, no exact current lease: RunOnly.
    pub(super) async fn run_only(
        rig: &Rig,
        ended: bool,
        usage: bool,
        replaced: bool,
    ) -> (Snap, Snap) {
        if ended {
            rig.end_run().await;
        }
        let replacement = if replaced {
            Some(rig.replace_lease().await)
        } else {
            rig.drop_lease().await;
            None
        };
        let before = rig.snap().await;
        let out = rig.complete(rig.record(usage, true)).await;
        assert!(committed(&out), "{out:?}");
        let after = rig.snap().await;
        assert_eq!(after.lease, None);
        assert_eq!(
            after.other_lease.as_ref(),
            replacement.as_ref(),
            "replacement lease kept"
        );
        assert_eq!(after.gaps, vec![], "RunOnly writes no gap");
        if !ended {
            assert!(
                is_run(&after, RunStatus::Failed),
                "unfinished run takes the outcome"
            );
        }
        if usage {
            assert_eq!(after.usage.as_ref().unwrap().tokens_input, Some(5));
        } else {
            assert_eq!(after.usage, before.usage);
        }
        unchanged_but(&before, &after, false, !ended || usage, false);
        if ended && !usage {
            assert_eq!(after, before, "RunOnly Nothing writes nothing at all");
        }
        (before, after)
    }

    #[tokio::test]
    async fn rq12_completed_release_footprints_differ_by_run_and_lease_state() {
        finished(&Rig::new(None).await).await;
        released_only(&Rig::new(None).await, false).await;
        released_only(&Rig::new(None).await, true).await;
        run_only(&Rig::new(None).await, false, true, false).await;
        run_only(&Rig::new(None).await, true, true, false).await;
        run_only(&Rig::new(None).await, true, false, false).await;
        run_only(&Rig::new(None).await, false, true, true).await;
        run_only(&Rig::new(None).await, true, false, true).await;
    }

    /// Closure: the first finish attempt ends permanently, so the shared R41
    /// judgement runs over a state the case arranged.
    async fn closure(rig: &Rig) -> (Snap, Result<Outcome>) {
        rig.wire.script([Act::Refuse(invalid_finish)]);
        let out = rig.complete(rig.record(false, true)).await;
        (rig.snap().await, out)
    }

    #[tokio::test]
    async fn rq12_completed_close_footprints_follow_the_run_ownership_predicates() {
        // (d) missing run, with and without the matching lease.
        let rig = Rig::new(None).await;
        rig.delete_run().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert!(
            after.lease.is_none() && after.run.is_none(),
            "lease-only release"
        );
        unchanged_but(&before, &after, true, true, false);
        let rig = Rig::new(None).await;
        rig.delete_run().await;
        rig.drop_lease().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert_eq!(after, before, "NoEffect");
        // (d) ended run: matching lease with a fresh gap releases; others do not.
        let rig = Rig::new(None).await;
        rig.end_run().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert!(after.lease.is_none());
        assert_eq!(
            after.gaps,
            gap(),
            "closure persists the gap before the release"
        );
        unchanged_but(&before, &after, true, false, true);
        let rig = Rig::new(None).await;
        rig.end_run().await;
        rig.drop_lease().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert_eq!(after, before, "ended run without its lease: NoEffect");
        let rig = Rig::new(None).await;
        rig.end_run().await;
        let replacement = rig.replace_lease().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert_eq!(after, before, "a replacement lease is never released");
        assert_eq!(after.other_lease, Some(replacement));
        // (e) unfinished run, matching task and agent: the run is cancelled and
        // the task and agent are reset with the retry deleted.
        let rig = Rig::new(None).await;
        rig.put_retry().await;
        let before = rig.snap().await;
        assert!(before.retry.is_some());
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert!(is_run(&after, RunStatus::Cancelled));
        assert!(after.lease.is_none());
        assert_eq!(after.gaps, gap());
        assert!(after.retry.is_none(), "retry deleted");
        let Some(Record {
            entity: Entity::Task(task),
            ..
        }) = &after.task
        else {
            panic!()
        };
        assert_eq!(task.status, TaskStatus::Cancelled);
        let Some(Record {
            entity: Entity::Agent(agent),
            ..
        }) = &after.agent
        else {
            panic!()
        };
        assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
        assert_eq!(agent.current_task, None);
        // (e) without ownership, the original pair being absent, the task and
        // agent are left alone.
        let rig = Rig::new(None).await;
        rig.put_retry().await;
        rig.clear_current_task().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert!(is_run(&after, RunStatus::Cancelled));
        assert!(after.lease.is_none());
        unchanged_but(&before, &after, true, true, true);
        // (e) a proven transfer (R41 D1): the old run closes, its agent is
        // freed and the task waits for its new assignee.
        let rig = Rig::new(None).await;
        rig.put_retry().await;
        let replacement = rig.reassign_task().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert!(is_run(&after, RunStatus::Cancelled));
        assert!(after.lease.is_none() && after.other_lease.is_none());
        assert_eq!(after.gaps, gap());
        let (
            Some(Record {
                entity: Entity::Task(old),
                ..
            }),
            Some(Record {
                entity: Entity::Task(task),
                ..
            }),
        ) = (&before.task, &after.task)
        else {
            panic!("expected task")
        };
        let mut expected = old.clone();
        expected.status = TaskStatus::Todo;
        expected.updated_at.clone_from(&task.updated_at);
        assert_eq!(task, &expected);
        let Some(Record {
            entity: Entity::Agent(agent),
            ..
        }) = &after.agent
        else {
            panic!("expected agent")
        };
        assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
        assert_eq!(agent.current_task, None);
        // Only the task and the original agent are written: the closure
        // neither schedules nor deletes a retry.
        assert_eq!(after.retry, before.retry);
        assert_eq!(after.result, before.result);
        assert_eq!(after.totals, before.totals);
        assert_eq!(after.intents, before.intents);
        let view = rig.sql.read(caller()).await.expect("snapshot");
        assert_eq!(
            view.get(EntityKind::Agent, "replacement")
                .await
                .expect("read replacement"),
            Some(replacement)
        );
        drop(view);
        // (e) a replacement lease: related rows and that lease are untouched.
        let rig = Rig::new(None).await;
        let replacement = rig.replace_lease().await;
        let before = rig.snap().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert!(is_run(&after, RunStatus::Cancelled));
        assert_eq!(after.other_lease, Some(replacement));
        unchanged_but(&before, &after, false, true, false);
        // (e) no lease at all: the related rows are still reset.
        let rig = Rig::new(None).await;
        rig.drop_lease().await;
        let (after, out) = closure(&rig).await;
        assert!(closed(&out), "{out:?}");
        assert!(is_run(&after, RunStatus::Cancelled));
        let Some(Record {
            entity: Entity::Task(task),
            ..
        }) = &after.task
        else {
            panic!()
        };
        assert_eq!(task.status, TaskStatus::Cancelled);
        assert_eq!(after.gaps, vec![], "no matching lease, no gap");
    }

    /// The paired control of the gap assertions: a legacy record without a
    /// collector loss writes no gap on any of the arms that write one for a
    /// record with a loss.
    #[tokio::test]
    async fn rq12_legacy_gap_free_records_write_no_gap_on_release_or_close() {
        // Whole finish.
        let rig = Rig::new(None).await;
        let out = rig.complete(rig.record(false, false)).await;
        assert!(committed(&out), "{out:?}");
        let after = rig.snap().await;
        assert!(is_run(&after, RunStatus::Failed) && after.lease.is_none());
        assert_eq!(after.gaps, vec![], "whole finish, no loss");
        // ReleasedOnly: the lease is released and nothing else is written.
        let rig = Rig::new(None).await;
        rig.end_run().await;
        let before = rig.snap().await;
        let out = rig.complete(rig.record(false, false)).await;
        assert!(committed(&out), "{out:?}");
        let after = rig.snap().await;
        assert!(after.lease.is_none());
        assert_eq!(after.gaps, vec![], "ReleasedOnly, no loss");
        unchanged_but(&before, &after, true, false, false);
        // Closure of an ended run that still holds its lease.
        let rig = Rig::new(None).await;
        rig.end_run().await;
        let before = rig.snap().await;
        rig.wire.script([Act::Refuse(invalid_finish)]);
        let out = rig.complete(rig.record(false, false)).await;
        assert!(closed(&out), "{out:?}");
        let after = rig.snap().await;
        assert!(after.lease.is_none());
        assert_eq!(after.gaps, vec![], "closure, no loss");
        unchanged_but(&before, &after, true, false, false);
    }

    #[tokio::test]
    async fn rq12_earlier_lineage_restore_closed_writes_nothing() {
        let rig = Rig::new(Some("earlier-lineage")).await;
        rig.end_run().await;
        rig.drop_lease().await;
        let before = rig.snap().await;
        let mut record = rig.record(false, true);
        record.lineage = "earlier-lineage".into();
        let out = rig.complete(record).await;
        assert!(
            matches!(out, Ok(Outcome::Finished(Disposition::RestoreClosed))),
            "{out:?}"
        );
        assert_eq!(rig.snap().await, before, "RestoreClosed writes nothing");
    }

    #[tokio::test]
    async fn rq12_failed_start_release_and_close_footprints_follow_the_same_predicates() {
        let start_primary = |out: &Result<Outcome>| {
            let error = out
                .as_ref()
                .expect_err("partial finish must remain an error");
            assert!(
                matches!(error, Error::Start(start) if matches!(start.as_ref(), StartError::AfterClaim(_))),
                "{out:?}"
            );
            assert!(classify_worker_failure(error, false) == WorkerFailure::Fatal);
        };
        // Whole finish.
        let rig = Rig::new(None).await;
        let before = rig.snap().await;
        let out = rig.fail_start(&Control::new()).await;
        assert!(committed(&out), "{out:?}");
        let after = rig.snap().await;
        assert!(is_run(&after, RunStatus::Failed) && after.lease.is_none());
        assert_ne!(after.task, before.task);
        assert_ne!(after.agent, before.agent);
        assert!(after.retry.is_some());
        let with_completed_start = |rig: &Rig, mut expected: Snap| {
            let mut intent = rig.intent.clone();
            assert_eq!(expected.start_intent.as_ref(), Some(&intent));
            assert_eq!(intent.done_at, None);
            assert!(matches!(
                &intent.payload,
                orch_core::store::intents::IntentPayload::ProcessStart { run } if run == RUN
            ));
            assert!(expected.intents.contains(&intent), "own start is pending");
            expected.intents.retain(|pending| pending.id != intent.id);
            intent.done_at = Some(rig.runtime.deps.clock.now_ms());
            expected.start_intent = Some(intent);
            expected
        };
        // Ended run with the exact lease: release it and complete the start.
        let rig = Rig::new(None).await;
        rig.end_run().await;
        let before = rig.snap().await;
        let out = rig.fail_start(&Control::new()).await;
        start_primary(&out);
        let mut expected = with_completed_start(&rig, before);
        expected.lease = None;
        assert_eq!(rig.snap().await, expected);
        // Ended run, no lease: only the start intent is completed.
        let rig = Rig::new(None).await;
        rig.end_run().await;
        rig.drop_lease().await;
        let before = rig.snap().await;
        let out = rig.fail_start(&Control::new()).await;
        start_primary(&out);
        assert_eq!(rig.snap().await, with_completed_start(&rig, before));
        // Unfinished run with a replacement lease: end the run and its start intent.
        let rig = Rig::new(None).await;
        let replacement = rig.replace_lease().await;
        let before = rig.snap().await;
        let out = rig.fail_start(&Control::new()).await;
        start_primary(&out);
        let after = rig.snap().await;
        assert!(is_run(&after, RunStatus::Failed));
        assert_eq!(after.other_lease, Some(replacement));
        let mut expected = with_completed_start(&rig, before);
        expected.run.clone_from(&after.run);
        assert_eq!(after, expected);
        // Closure of an unfinished claim after a permanent refusal.
        let rig = Rig::new(None).await;
        rig.put_retry().await;
        rig.wire.script([Act::Refuse(invalid_finish)]);
        let out = rig.fail_start(&Control::new()).await;
        start_primary(&out);
        let after = rig.snap().await;
        assert!(is_run(&after, RunStatus::Cancelled) && after.lease.is_none());
        assert!(after.retry.is_none());
        let Some(Record {
            entity: Entity::Agent(agent),
            ..
        }) = &after.agent
        else {
            panic!()
        };
        assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
    }
}

/// RQ-13: a later error of one finish episode cannot say what an earlier,
/// unresolved pass of the same episode did. RQ-14: the parked flags.
mod rq13 {
    use super::rq::*;
    use super::*;
    use crate::container::finish_spool::port::{SpoolError, StoredFinish};
    use crate::orchestrator::lifecycle_v2::finish::CommitFault;

    fn finish_error(out: &Result<Outcome>, kind: FinishFailure) -> bool {
        matches!(out, Err(Error::Finish { failure, .. }) if *failure == kind)
    }
    fn caller_primary_is_start(out: &Result<Outcome>) -> bool {
        matches!(out, Err(Error::Finish { primary: Some(p), .. })
            if matches!(p.as_ref(), Error::Start(start) if matches!(start.as_ref(), StartError::AfterClaim(_))))
    }
    async fn until(what: &str, mut ready: impl FnMut() -> bool) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while !ready() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what}"));
    }

    #[tokio::test]
    async fn rq13_callback_delivery_alone_causes_no_reply_ack_or_intent() {
        for fault in [
            CommitFault::CommittedUnknown,
            CommitFault::RolledBackUnknown,
        ] {
            let committed = fault == CommitFault::CommittedUnknown;
            let rig = Arc::new(Rig::new(None).await);
            let hold = Hold::new(0);
            rig.wire.script([Act::Unknown {
                fault,
                hold: Some(hold.clone()),
            }]);
            let before = rig.snap().await;
            let record = rig.removing();
            let settlement = tokio::spawn({
                let (rig, record) = (rig.clone(), record.clone());
                async move { rig.complete_removing(record).await }
            });
            hold.entered.notified().await;
            // An absence needs time to be observed: let a reply, an exact
            // acknowledgement or an intent installation happen if any would.
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1, "callback ran");
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 1);
            assert!(
                !settlement.is_finished(),
                "no caller reply from the callback alone"
            );
            assert!(
                rig.runtime.finish.workspace_intent(RUN).await.is_none(),
                "no intent installed by the callback alone"
            );
            assert_eq!(
                rig.sw.ack_calls.load(Ordering::SeqCst),
                0,
                "no acknowledgement"
            );
            assert!(
                rig.spool
                    .select_exact(record.clone())
                    .await
                    .unwrap()
                    .is_some(),
                "the exact spool entry is retained"
            );
            assert!(rig.runtime.finish.holds_unconfirmed_finish(&record).await);
            assert!(rig.space.dir() && rig.space.sentinel());
            let held = rig.snap().await;
            if committed {
                assert!(is_run(&held, RunStatus::Succeeded) && held.lease.is_none());
                assert_eq!(
                    held.intents.len(),
                    before.intents.len() + 1,
                    "open removal intent"
                );
            } else {
                assert_eq!(held, before, "rolled back: nothing durable");
            }
            hold.release.notify_one();
            if !committed {
                // The refused first evidence retries after its delay.
                until("rolled-back retry", || {
                    rig.wire.submissions.load(Ordering::SeqCst) == 2
                })
                .await;
            }
            let out = settlement.await.unwrap();
            assert!(committed_outcome(&out), "{out:?}");
            // The finish pass or passes, then the one removal completion write.
            assert_eq!(
                rig.wire.submissions.load(Ordering::SeqCst),
                if committed { 2 } else { 3 }
            );
            assert_eq!(
                rig.wire.callbacks.load(Ordering::SeqCst),
                if committed { 2 } else { 3 }
            );
            assert_eq!(hold.answers.lock().unwrap().clone(), vec![committed]);
            assert_eq!(rig.sw.ack_ok.load(Ordering::SeqCst), 1);
            assert!(!rig.space.dir(), "the exact intent drove the removal");
            let after = rig.snap().await;
            assert!(
                after
                    .intents
                    .iter()
                    .all(|i| i.done_at.is_some() || i.id == 1)
            );
            Arc::into_inner(rig).unwrap().close().await;
        }
    }
    fn committed_outcome(out: &Result<Outcome>) -> bool {
        committed(out)
    }

    /// The same final error kind over two different durable histories.
    #[tokio::test]
    async fn rq13_a_later_invalid_does_not_prove_the_first_pass_rolled_back() {
        let stale = || StoreError::StaleEpoch;
        for via_start in [false, true] {
            let mut footprints = Vec::new();
            for first_committed in [true, false] {
                use orch_infra::sqlite::{
                    FailureSource, FatalCause, SqliteStorage, StorageOptions,
                };

                let rig = Arc::new(Rig::new(None).await);
                rig.runtime.finish.recover().await.unwrap();
                let before = rig.snap().await;
                let hold = Hold::new(0);
                rig.wire.script([
                    Act::Unknown {
                        fault: if first_committed {
                            CommitFault::CommittedUnknown
                        } else {
                            CommitFault::RolledBackUnknown
                        },
                        hold: Some(hold.clone()),
                    },
                    Act::Refuse(stale),
                ]);
                let settlement = tokio::spawn({
                    let rig = rig.clone();
                    async move {
                        if via_start {
                            rig.fail_start(&Control::new()).await
                        } else {
                            rig.complete(rig.record(false, false)).await
                        }
                    }
                });
                criterion_within("first SQLite evidence read", hold.entered.notified()).await;
                assert!(!settlement.is_finished());
                assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1);
                assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 1);
                assert_eq!(rig.sw.ack_calls.load(Ordering::SeqCst), 0);
                assert!(rig.runtime.finish.workspace_intent(RUN).await.is_none());
                let at_evidence = rig.snap().await;
                if first_committed {
                    // Refuse the final evidence read through the actual writer
                    // failure latch while the first read remains held.
                    rig.sql
                        .failure_state()
                        .latch(FailureSource::Writer, FatalCause::SettlementFailed);
                } else {
                    hold.release.notify_one();
                }
                let out = criterion_within("later Invalid", settlement).await.unwrap();
                assert!(finish_error(&out, FinishFailure::Invalid), "{out:?}");
                assert_eq!(caller_primary_is_start(&out), via_start, "{out:?}");
                assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 2);
                assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1);
                assert_eq!(rig.sw.ack_calls.load(Ordering::SeqCst), 0);
                assert_eq!(
                    *hold.answers.lock().unwrap(),
                    if first_committed { vec![] } else { vec![false] }
                );
                let after = if first_committed {
                    rig.sql.close().await.unwrap();
                    let storage =
                        SqliteStorage::open(rig._data.1.clone(), StorageOptions::default())
                            .unwrap();
                    let snapshot = Rig::read_snap(&storage).await;
                    storage.close().await.unwrap();
                    snapshot
                } else {
                    rig.snap().await
                };
                assert_eq!(after, at_evidence, "a later Invalid writes nothing");
                if first_committed {
                    assert!(is_run(&after, RunStatus::Failed) && after.lease.is_none());
                    assert_eq!(
                        after.totals.runs, 1,
                        "the first pass durably finished the claim"
                    );
                } else {
                    assert_eq!(after, before, "the first pass rolled back");
                }
                let report = rig.runtime.finish.report().await;
                assert!(
                    report.recovery_required && report.last_error == Some(FinishFailure::Invalid)
                );
                assert!(!report.claims_allowed());
                assert_eq!(
                    rig.runtime.finish.unsafe_finishes().await,
                    Vec::<String>::new()
                );
                assert_eq!(report.active, 0);
                assert_eq!(report.unspooled, 0);
                let selected = rig.spool.select().await.unwrap().selected.unwrap();
                assert!(matches!(selected.record(), StoredFinish::V2(record) if record.run == RUN));
                footprints.push(after);
                Arc::into_inner(rig).unwrap().close().await;
            }
            assert_ne!(
                footprints[0], footprints[1],
                "the same Invalid hides two different durable outcomes"
            );
        }
    }

    #[tokio::test]
    async fn rq13_stop_after_an_unresolved_pass_leaves_the_first_commit_durable() {
        let rig = Arc::new(Rig::new(None).await);
        rig.wire.script([Act::CommitThenLost]);
        let record = rig.record(false, false);
        let settlement = tokio::spawn({
            let (rig, record) = (rig.clone(), record.clone());
            async move { rig.complete(record).await }
        });
        until("first pass committed", || {
            rig.wire.callbacks.load(Ordering::SeqCst) == 1
                && rig.wire.submissions.load(Ordering::SeqCst) == 1
        })
        .await;
        let _ = rig.runtime.finish.shutdown().await;
        let out = settlement.await.unwrap();
        assert!(finish_error(&out, FinishFailure::Stopped), "{out:?}");
        let after = rig.snap().await;
        assert!(is_run(&after, RunStatus::Failed) && after.lease.is_none());
        assert_eq!(
            rig.wire.submissions.load(Ordering::SeqCst),
            1,
            "no second attempt"
        );
        assert!(rig.spool.select_exact(record).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn rq13_logical_budget_exhaustion_refuses_retry_before_a_new_writer_attempt() {
        let rig = Arc::new(Rig::new(None).await);
        rig.runtime.finish.recover().await.unwrap();
        let mut acts = vec![Act::CommitThenLost];
        acts.extend((0..64).map(|_| Act::Refuse(backend)));
        rig.wire.script(acts);
        let record = rig.record(false, false);
        // The SQLite read pool keeps its own clock, so the logical clock is
        // paused only around the writer episode and resumed before any read.
        tokio::time::pause();
        let out = rig.complete(record.clone()).await;
        assert!(finish_error(&out, FinishFailure::RetrySpent), "{out:?}");
        let submissions = rig.wire.submissions.load(Ordering::SeqCst);
        assert!(
            submissions >= 3,
            "the budget spanned several passes: {submissions}"
        );
        let after = rig.rows_via_writer().await;
        assert!(
            matches!(&after.0, Some(Record { entity: Entity::Run(run), .. }) if run.status == RunStatus::Failed)
                && after.1.is_none(),
            "first pass is durable"
        );
        tokio::time::resume();
        // Read on a fresh real clock, without the SQLite read pool translating
        // an advanced test clock into an already-expired deadline.
        let report = tokio::task::spawn_blocking({
            let rig = rig.clone();
            move || {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(rig.runtime.finish.recover())
                    .unwrap()
            }
        })
        .await
        .unwrap();
        assert!(report.recovered);
        assert_eq!(
            (report.retry_spent, report.pending, report.unspooled),
            (1, 1, 0)
        );
        assert!(
            report.recovery_required && !report.claims_allowed(),
            "no matching lease survived the lost answer"
        );
        assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), submissions);
        assert_eq!(rig.rows_via_writer().await, after);
        assert!(rig.spool.select_exact(record).await.unwrap().is_some());
        Arc::into_inner(rig).unwrap().close().await;
    }

    /// The committed arm re-evaluates to RunOnly Nothing: the caller sees
    /// Committed, one durable open intent and no live disposal. The rolled-back
    /// arm performs the ordinary whole finish and drives the exact intent.
    #[tokio::test]
    async fn rq13_continued_retry_distinguishes_committed_from_rolled_back_by_footprint() {
        let mut ends = Vec::new();
        for first_committed in [true, false] {
            let rig = Rig::new(None).await;
            rig.wire.script([if first_committed {
                Act::CommitThenLost
            } else {
                Act::Refuse(backend)
            }]);
            let record = rig.removing();
            let out = rig.complete_removing(record).await;
            assert!(committed(&out), "{out:?}");
            // Committed arm: the lost pass, then RunOnly Nothing. Rolled-back
            // arm: the refused pass, the whole finish, then the intent write.
            assert_eq!(
                rig.wire.submissions.load(Ordering::SeqCst),
                if first_committed { 2 } else { 3 }
            );
            let after = rig.snap().await;
            let removal: Vec<_> = after
                .intents
                .iter()
                .filter(|i| {
                    matches!(
                        i.payload,
                        orch_core::store::intents::IntentPayload::WorkspaceRemove { .. }
                    )
                })
                .collect();
            if first_committed {
                assert_eq!(removal.len(), 1, "one durable open intent");
                assert!(removal[0].done_at.is_none());
                assert_eq!(
                    rig.runtime.continuations.disposals.len(),
                    0,
                    "no live disposal"
                );
                assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0);
                assert!(rig.space.dir() && rig.space.sentinel(), "workspace present");
                assert!(rig.runtime.finish.workspace_intent(RUN).await.is_none());
            } else {
                assert!(removal.is_empty(), "the exact intent completed and retired");
                assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
                assert!(
                    !rig.space.dir(),
                    "workspace removed through the exact intent"
                );
            }
            ends.push((after, rig.space.dir()));
            rig.close().await;
        }
        assert_ne!(ends[0].1, ends[1].1);
    }

    /// Closure: the final durable state is the permitted close either way, and
    /// the owner reports Closed either way. The first pass cannot be told apart
    /// from the caller, which is retained as a recorded gap of the caller view.
    #[tokio::test]
    async fn rq13_closure_after_an_unresolved_pass_reports_closed_and_one_durable_close() {
        for first_committed in [true, false] {
            let rig = Rig::new(None).await;
            rig.put_retry().await;
            rig.wire.script([
                Act::Refuse(invalid_finish),
                if first_committed {
                    Act::CommitThenLost
                } else {
                    Act::Refuse(backend)
                },
            ]);
            let out = rig.complete(rig.record(false, true)).await;
            assert!(closed(&out), "{out:?}");
            let after = rig.snap().await;
            assert!(is_run(&after, RunStatus::Cancelled) && after.lease.is_none());
            assert_eq!(after.gaps.len(), 1);
            assert!(after.retry.is_none());
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 3);
            rig.close().await;
        }
    }

    #[tokio::test]
    async fn rq13_later_terminal_close_error_preserves_both_unconfirmed_footprints() {
        use orch_infra::sqlite::{FailureSource, FatalCause, SqliteStorage, StorageOptions};

        for first_committed in [true, false] {
            let rig = Arc::new(Rig::new(None).await);
            rig.runtime.finish.recover().await.unwrap();
            rig.put_retry().await;
            let before = rig.snap().await;
            assert_eq!(before.lease.as_ref(), Some(&rig.lease));
            let record = rig.record(false, true);
            let hold = Hold::new(0);
            rig.wire.script([
                Act::Refuse(invalid_finish),
                Act::Unknown {
                    fault: if first_committed {
                        CommitFault::CommittedUnknown
                    } else {
                        CommitFault::RolledBackUnknown
                    },
                    hold: Some(hold.clone()),
                },
                Act::Refuse(invalid_finish),
            ]);
            let settlement = tokio::spawn({
                let (rig, record) = (rig.clone(), record.clone());
                async move {
                    rig.complete_with(record, Err(Error::Store(StoreError::StaleEpoch)))
                        .await
                }
            });
            criterion_within("first close evidence read", hold.entered.notified()).await;
            assert!(
                !settlement.is_finished(),
                "close callback is not settlement"
            );
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 2);
            assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1);
            assert_eq!(rig.sw.ack_calls.load(Ordering::SeqCst), 0);
            assert!(rig.runtime.finish.holds_unconfirmed_finish(&record).await);
            let at_evidence = rig.snap().await;
            if first_committed {
                assert!(is_run(&at_evidence, RunStatus::Cancelled));
                assert!(at_evidence.lease.is_none() && at_evidence.retry.is_none());
                assert_eq!(at_evidence.gaps.len(), 1);
            } else {
                assert_eq!(at_evidence, before, "unconfirmed close rolled back");
            }
            assert_eq!(at_evidence.usage, before.usage);
            assert_eq!(at_evidence.result, before.result);
            assert_eq!(at_evidence.totals, before.totals);
            assert_eq!(at_evidence.intents, before.intents);
            assert_eq!(at_evidence.removal, before.removal);
            // Drop the held read and leave final evidence unavailable in both
            // arms. Only the independent snapshot reveals what SQLite did.
            rig.sql
                .failure_state()
                .latch(FailureSource::Writer, FatalCause::SettlementFailed);

            let out = criterion_within("later terminal close Invalid", settlement)
                .await
                .unwrap();
            assert!(
                matches!(&out, Err(Error::Finish { failure: FinishFailure::Invalid, primary: Some(primary) })
                    if matches!(primary.as_ref(), Error::Store(StoreError::StaleEpoch))),
                "terminal close must preserve the Invalid and its effects primary: {out:?}"
            );
            assert!(
                hold.answers.lock().unwrap().is_empty(),
                "close evidence stayed unavailable"
            );
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 3);
            assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1);
            assert_eq!(rig.sw.ack_calls.load(Ordering::SeqCst), 0);
            assert!(
                rig.spool
                    .select_exact(record.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            let report = rig.runtime.finish.report().await;
            assert!(report.recovery_required && !report.claims_allowed());
            assert_eq!(report.last_error, Some(FinishFailure::Invalid));
            assert_eq!(report.active, 0);
            assert_eq!(report.unspooled, 0);
            assert!(rig.runtime.finish.workspace_intent(RUN).await.is_none());
            assert_eq!(rig.runtime.continuations.disposals.len(), 0);
            assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0);
            assert!(rig.space.dir() && rig.space.sentinel());

            // Conflicting same-run admission proves the live slot still owns
            // the original record after the caller receives the terminal reply.
            let mut conflict = record;
            conflict.result = Some("conflicting same-run result".into());
            rig.wire.script([Act::Refuse(invalid_finish)]);
            assert_eq!(
                rig.runtime.finish.submit(conflict).await,
                Err(FinishFailure::Spool(SpoolError::Conflict)),
                "terminal close retains volatile custody"
            );
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 3);
            assert_eq!(rig.sw.persists.load(Ordering::SeqCst), 1);

            rig.sql.close().await.unwrap();
            let storage =
                SqliteStorage::open(rig._data.1.clone(), StorageOptions::default()).unwrap();
            let after = Rig::read_snap(&storage).await;
            storage.close().await.unwrap();
            assert_eq!(
                after, at_evidence,
                "terminal close writes no finish or release"
            );
            Arc::into_inner(rig).unwrap().close().await;
        }
    }

    // ---- RQ-14: parked counter and recovery dispositions ----------------------

    fn exhausted() -> StoreError {
        StoreError::CounterExhausted
    }
    struct Parked {
        out: Result<Outcome>,
        report: crate::orchestrator::lifecycle_v2::finish::owner::Report,
        unsafe_runs: Vec<String>,
        spool_has: bool,
        claims: bool,
        persists: usize,
        after: Snap,
        before: Snap,
        persists_after_recover: usize,
    }
    async fn park(recovery: bool, persists: Vec<bool>, passes: Vec<fn() -> StoreError>) -> Parked {
        let rig = Rig::new(recovery.then_some("earlier-lineage")).await;
        rig.runtime.finish.recover().await.unwrap();
        if recovery {
            // The run is unfinished with its lease: the earlier lineage cannot be
            // closed by footprint, so the finish parks as RecoveryRequired.
        }
        rig.sw.persists_as(persists);
        rig.wire.script(passes.into_iter().map(Act::Refuse));
        let before = rig.snap().await;
        let mut record = rig.record(false, false);
        if recovery {
            record.lineage = "earlier-lineage".into();
        }
        let out = rig.complete(record.clone()).await;
        let report = rig.runtime.finish.report().await;
        let unsafe_runs = rig.runtime.finish.unsafe_finishes().await;
        let spool_has = rig
            .spool
            .select_exact(record.clone())
            .await
            .unwrap()
            .is_some();
        let persists = rig.sw.persists.load(Ordering::SeqCst);
        let after = rig.snap().await;
        let claims = report.claims_allowed();
        let _ = rig.runtime.finish.recover().await;
        let persists_after_recover = rig.sw.persists.load(Ordering::SeqCst);
        Parked {
            out,
            report,
            unsafe_runs,
            spool_has,
            claims,
            persists,
            after,
            before,
            persists_after_recover,
        }
    }

    #[tokio::test]
    async fn rq14_counter_parking_by_publication_history() {
        use crate::orchestrator::lifecycle_v2::finish::owner::Disposition as D;
        // First persist succeeds: volatile custody is removed, the spool owns it.
        let p = park(false, vec![], vec![exhausted]).await;
        assert!(
            matches!(p.out, Ok(Outcome::Finished(D::CounterExhausted))),
            "{:?}",
            p.out
        );
        assert!(p.report.counter_exhausted && !p.report.recovery_required);
        assert_eq!((p.report.unspooled, p.report.active), (0, 0));
        assert!(p.unsafe_runs.is_empty() && p.spool_has);
        assert!(p.claims, "a published counter park alone permits claims");
        assert_eq!(p.after, p.before, "no finish write");
        assert_eq!(
            p.persists_after_recover, p.persists,
            "volatile custody was removed"
        );
        // First persist fails and the finish parks at once: never published.
        let p = park(false, vec![false], vec![exhausted]).await;
        assert!(matches!(p.out, Ok(Outcome::Finished(D::CounterExhausted))));
        assert!(p.report.counter_exhausted && !p.report.recovery_required);
        assert_eq!(p.report.unspooled, 1);
        assert_eq!(
            p.unsafe_runs,
            vec![RUN.to_string()],
            "never published stays unsafe"
        );
        assert!(!p.spool_has);
        assert!(!p.claims, "an unpublished volatile record blocks claims");
        assert_eq!(p.after, p.before);
        // First persist fails, the retry's persist succeeds, then it parks.
        let p = park(false, vec![false, true], vec![backend, exhausted]).await;
        assert!(
            matches!(p.out, Ok(Outcome::Finished(D::CounterExhausted))),
            "{:?}",
            p.out
        );
        assert!(p.report.counter_exhausted && !p.report.recovery_required);
        assert_eq!(p.report.unspooled, 0);
        assert!(p.unsafe_runs.is_empty() && p.spool_has);
        assert!(p.claims);
        assert_eq!(
            p.persists_after_recover,
            p.persists + 1,
            "the now-published volatile record is left in place"
        );
        assert_eq!(p.after, p.before);
    }

    #[tokio::test]
    async fn rq14_recovery_required_parking_blocks_claims_in_every_publication_history() {
        use crate::orchestrator::lifecycle_v2::finish::owner::Disposition as D;
        for (persists, passes) in [
            (vec![], vec![]),
            (vec![false], vec![]),
            (vec![false, true], vec![backend as fn() -> StoreError]),
        ] {
            let first = persists.first().copied().unwrap_or(true);
            let later = persists.get(1).copied().unwrap_or(false);
            let p = park(true, persists, passes).await;
            assert!(
                matches!(p.out, Ok(Outcome::Finished(D::RecoveryRequired))),
                "{:?}",
                p.out
            );
            assert!(p.report.recovery_required && !p.report.counter_exhausted);
            assert!(!p.claims, "RecoveryRequired always blocks claims");
            assert_eq!(p.after, p.before, "no finish write");
            assert_eq!(p.unsafe_runs.is_empty(), first || later);
            assert_eq!(p.spool_has, first || later);
        }
    }

    #[tokio::test]
    async fn rq14_a_failed_traversal_keeps_the_parked_facts_and_sets_the_worker_flag() {
        for (persists, expect_spool) in [(vec![], true), (vec![false], false)] {
            let rig = Rig::new(None).await;
            rig.runtime.finish.recover().await.unwrap();
            rig.sw.persists_as(persists);
            rig.wire.script([Act::Refuse(exhausted)]);
            rig.sw.traverse_fail.store(1, Ordering::SeqCst);
            let record = rig.record(false, false);
            let out = rig.complete(record.clone()).await;
            assert!(
                matches!(
                    out,
                    Err(Error::Finish {
                        failure: FinishFailure::Spool(SpoolError::Unavailable),
                        primary: None
                    })
                ),
                "{out:?}"
            );
            let report = rig.runtime.finish.report().await;
            assert!(report.recovery_required && report.counter_exhausted);
            assert_eq!(
                report.last_error,
                Some(FinishFailure::Spool(SpoolError::Unavailable))
            );
            assert!(!report.claims_allowed());
            assert_eq!(
                rig.spool.select_exact(record).await.unwrap().is_some(),
                expect_spool
            );
            assert_eq!(
                rig.runtime.finish.unsafe_finishes().await.is_empty(),
                expect_spool
            );
            rig.close().await;
        }
    }

    #[tokio::test]
    async fn rq14_each_live_parking_history_observes_publication_after_worker_exit() {
        for recovery in [false, true] {
            for (first, later) in [(true, false), (false, false), (false, true)] {
                for traversal in [true, false] {
                    for effects_fail in [false, true] {
                        let rig = Rig::new(recovery.then_some("earlier-lineage")).await;
                        assert!(rig.runtime.finish.recover().await.unwrap().claims_allowed());
                        let before = rig.snap().await;
                        let context = format!(
                            "recovery={recovery} first={first} later={later} traverse={traversal} effects={effects_fail}"
                        );
                        // A publication refusal and a traversal refusal leave
                        // different last errors, even when parking set recovery first.
                        *rig.sw.persist_rejection.lock().unwrap() = SpoolError::Conflict;
                        rig.sw.persists_as([first, later]);
                        if later {
                            rig.wire.script([Act::Refuse(backend)]);
                        }
                        if !recovery {
                            rig.wire.script([Act::Refuse(exhausted)]);
                        }
                        if !traversal {
                            rig.sw.traverse_fail.store(1, Ordering::SeqCst);
                        }
                        let mut record = if effects_fail {
                            rig.succeeded_with_effects_error(vec![])
                        } else {
                            rig.record(false, false)
                        };
                        let effects = if effects_fail {
                            rig.refuse_completion_effects().await
                        } else {
                            super::rq7::effects(false)
                        };
                        if recovery {
                            record.lineage = "earlier-lineage".into();
                        }
                        let disposition = if recovery {
                            Disposition::RecoveryRequired
                        } else {
                            Disposition::CounterExhausted
                        };
                        let out = rig.complete_with(record.clone(), effects).await;
                        if !traversal {
                            assert!(
                                matches!(&out, Err(Error::Finish {
                                    failure: FinishFailure::Spool(SpoolError::Unavailable),
                                    primary,
                                }) if primary.as_deref().is_some_and(super::rq7::is_effects_refusal) == effects_fail
                                    && primary.is_some() == effects_fail),
                                "{context}: {out:?}"
                            );
                        } else if effects_fail {
                            assert!(
                                matches!(&out, Err(Error::Completion { primary, finish, cleanup: None })
                                    if *finish == disposition && super::rq7::is_effects_refusal(primary)),
                                "{context}: {out:?}"
                            );
                        } else {
                            assert!(
                                matches!(out, Ok(Outcome::Finished(d)) if d == disposition),
                                "{context}: {out:?}"
                            );
                        }
                        let published = first || later;
                        let report = rig.runtime.finish.report().await;
                        assert!(report.recovered && !report.failed, "{context}");
                        assert_eq!(report.active, 0, "{context}: worker exited");
                        assert_eq!(
                            report.unspooled,
                            usize::from(!published),
                            "{context}: unspooled"
                        );
                        assert_eq!(
                            report.counter_exhausted, !recovery,
                            "{context}: counter flag"
                        );
                        assert_eq!(
                            report.recovery_required,
                            recovery || !traversal,
                            "{context}: recovery flag"
                        );
                        assert_eq!(
                            report.claims_allowed(),
                            traversal && !recovery && published,
                            "{context}: claim gate"
                        );
                        if !traversal {
                            assert_eq!(
                                report.last_error,
                                Some(FinishFailure::Spool(SpoolError::Unavailable)),
                                "{context}: traversal error recorded by worker"
                            );
                        }
                        let unsafe_runs = if published {
                            vec![]
                        } else {
                            vec![RUN.to_owned()]
                        };
                        assert_eq!(
                            rig.runtime.finish.unsafe_finishes().await,
                            unsafe_runs,
                            "{context}: unsafe inventory"
                        );
                        let selected = rig.spool.select_exact(record.clone()).await.unwrap();
                        assert_eq!(selected.is_some(), published, "{context}: exact spool");
                        if let Some(selected) = selected {
                            assert!(
                                matches!(selected.record(), StoredFinish::V2(stored) if stored.as_ref() == &record),
                                "{context}"
                            );
                        }
                        assert_eq!(
                            rig.snap().await,
                            before,
                            "{context}: parked write footprint"
                        );
                        assert_eq!(
                            rig.wire.submissions.load(Ordering::SeqCst),
                            1 + usize::from(later),
                            "{context}"
                        );
                        assert_eq!(
                            rig.wire.callbacks.load(Ordering::SeqCst),
                            usize::from(recovery),
                            "{context}"
                        );
                        assert_eq!(rig.sw.ack_calls.load(Ordering::SeqCst), 0, "{context}");
                        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0, "{context}");
                        // Recovery republishes the exact volatile record before it
                        // traverses. Stop traversal to keep that observation separate.
                        let persists = rig.sw.persists.load(Ordering::SeqCst);
                        assert_eq!(persists, 1 + usize::from(later), "{context}");
                        rig.sw.traverse_fail.store(1, Ordering::SeqCst);
                        let _ = rig.runtime.finish.recover().await;
                        assert_eq!(
                            rig.sw.persists.load(Ordering::SeqCst) - persists,
                            usize::from(!first),
                            "{context}: exact volatile custody"
                        );
                        assert_eq!(
                            rig.sw.last_persist.lock().unwrap().as_ref(),
                            Some(&record),
                            "{context}"
                        );
                        eprintln!(
                            "E266 parking {context}: disposition={disposition:?} published={published} volatile={} active={} unspooled={} unsafe={unsafe_runs:?} counter={} recovery={} claims={} last_error={:?}",
                            !first,
                            report.active,
                            report.unspooled,
                            report.counter_exhausted,
                            report.recovery_required,
                            report.claims_allowed(),
                            report.last_error
                        );
                        rig.close().await;
                    }
                }
            }
        }
    }
}

/// RQ-15: disposal state changes during cleanup and across attempts.
mod rq15 {
    use super::rq::*;
    use super::*;
    use crate::orchestrator::lifecycle_v2::{completion::Effects, finish::CommitFault};

    pub(super) fn parked_primary(out: &Result<Outcome>) -> &Error {
        match out {
            Err(Error::Completion {
                primary,
                finish: Disposition::Committed,
                cleanup: None,
            }) => primary,
            other => panic!("not a parked disposal: {other:?}"),
        }
    }
    pub(super) async fn ticket(rig: &Rig) -> orch_core::store::intents::Intent {
        rig.runtime
            .finish
            .workspace_intent(RUN)
            .await
            .expect("the owner keeps the run's intent")
    }
    pub(super) fn absent(path: &std::path::Path) -> bool {
        matches!(std::fs::symlink_metadata(path), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
    }
    /// The ticket is still held by the live disposal and the claim stays blocked.
    pub(super) async fn held(rig: &Rig, intent: &orch_core::store::intents::Intent) {
        assert!(
            rig.runtime
                .continuations
                .disposals
                .holds(&rig.lease, intent),
            "original ticket"
        );
        assert!(
            rig.runtime.continuations.disposals.pending(),
            "claim blocked while pending"
        );
    }
    pub(super) async fn resolve(rig: &Rig, intent: &orch_core::store::intents::Intent) {
        rig.runtime
            .resolve_disposal(RUN, intent.id)
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
    }
    pub(super) async fn retired(rig: &Rig) {
        let after = rig.snap().await;
        assert!(
            after.removal.as_ref().unwrap().done_at.is_some(),
            "intent completed"
        );
        assert!(
            !rig.runtime.continuations.disposals.pending(),
            "ticket released"
        );
        assert!(
            rig.runtime.finish.workspace_intent(RUN).await.is_none(),
            "owner forgot it"
        );
    }

    #[tokio::test]
    async fn rq15_fail_before_deletion_keeps_the_workspace_and_the_open_intent() {
        let rig = Rig::new(None).await;
        rig.space.then([Clean::Fail, Clean::Fail, Clean::Fail]);
        let out = rig.complete_removing(rig.removing()).await;
        assert!(
            parked_primary(&out)
                .to_string()
                .contains("synthetic cleanup refusal"),
            "{out:?}"
        );
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 3);
        assert!(rig.space.dir() && rig.space.sentinel());
        let after = rig.snap().await;
        assert!(after.removal.as_ref().unwrap().done_at.is_none());
        let intent = ticket(&rig).await;
        held(&rig, &intent).await;
        resolve(&rig, &intent).await;
        retired(&rig).await;
        assert!(absent(&rig.space.path));
    }

    #[tokio::test]
    async fn rq15_fail_after_the_name_is_removed_leaves_residue_and_refuses_until_the_ref_clears() {
        let rig = Rig::new(None).await;
        rig.space.then([Clean::RemoveThenFail]);
        let out = rig.complete_removing(rig.removing()).await;
        assert!(
            parked_primary(&out)
                .to_string()
                .contains("ref residue refusal"),
            "{out:?}"
        );
        // Strict readback: the name is gone, the recorded ref remains, so the
        // later attempts refused instead of treating absence as completion.
        assert!(absent(&rig.space.path) && absent(&rig.space.sentinel));
        assert!(rig.space.ref_present.load(Ordering::SeqCst));
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 3);
        let intent = ticket(&rig).await;
        assert!(
            rig.snap().await.removal.unwrap().done_at.is_none(),
            "intent still open"
        );
        held(&rig, &intent).await;
        // Still refused while the ref remains.
        assert!(
            rig.runtime
                .resolve_disposal(RUN, intent.id)
                .await
                .unwrap()
                .wait()
                .await
                .is_err()
        );
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 4);
        // Restoring the residue lets the same ticket finish.
        rig.space.ref_present.store(false, Ordering::SeqCst);
        resolve(&rig, &intent).await;
        retired(&rig).await;
        // Contrast: a missing directory whose ref is also absent completes at once.
        let rig = Rig::new(None).await;
        std::fs::remove_dir_all(&rig.space.path).unwrap();
        let out = rig.complete_removing(rig.removing()).await;
        assert!(committed(&out), "{out:?}");
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
        retired(&rig).await;
    }

    #[tokio::test]
    async fn rq15_removal_then_a_failed_intent_write_parks_after_removal_in_each_arm() {
        // Rollback arm: every completion write is refused: absent, open, parked.
        let rig = Rig::new(None).await;
        rig.wire.script([
            Act::Pass,
            Act::Refuse(backend),
            Act::Refuse(backend),
            Act::Refuse(backend),
        ]);
        let out = rig.complete_removing(rig.removing()).await;
        assert!(
            matches!(parked_primary(&out), Error::Store(StoreError::Backend(_))),
            "{out:?}"
        );
        assert!(absent(&rig.space.path), "removal completed");
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            3,
            "cleanup re-ran on a missing directory"
        );
        let intent = ticket(&rig).await;
        assert!(rig.snap().await.removal.unwrap().done_at.is_none());
        held(&rig, &intent).await;
        assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 4);
        assert_eq!(
            rig.wire.callbacks.load(Ordering::SeqCst),
            1,
            "refusal before any disposal callback"
        );
        resolve(&rig, &intent).await;
        retired(&rig).await;
        // Committed-but-unconfirmed arm: the retry finds the completed intent and
        // retires without a second physical cleanup.
        let rig = Rig::new(None).await;
        rig.wire.script([Act::Pass, Act::CommitThenLost]);
        let out = rig.complete_removing(rig.removing()).await;
        assert!(committed(&out), "{out:?}");
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            1,
            "no second physical cleanup"
        );
        retired(&rig).await;
        // The same, parked after removal by later intent-read failures: the
        // durable intent is done while the ticket and owner entry are retained.
        let rig = Rig::new(None).await;
        rig.wire.script([Act::Pass, Act::CommitThenLost]);
        // finish settles without a read; attempt 1: intent read, cleanup read;
        // attempts 2 and 3 fail their intent read.
        rig.wire.reads_as([true, true, false, false]);
        let out = rig.complete_removing(rig.removing()).await;
        assert!(
            matches!(parked_primary(&out), Error::Store(StoreError::Backend(_))),
            "{out:?}"
        );
        assert!(absent(&rig.space.path));
        let intent = ticket(&rig).await;
        assert!(
            rig.snap().await.removal.unwrap().done_at.is_some(),
            "the write had committed"
        );
        held(&rig, &intent).await;
        resolve(&rig, &intent).await;
        retired(&rig).await;
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            1,
            "completed intent skips cleanup"
        );
        // Fence refusal arm: no retry, parked after removal at once.
        let rig = Rig::new(None).await;
        rig.wire
            .script([Act::Pass, Act::Refuse(|| StoreError::StaleEpoch)]);
        let out = rig.complete_removing(rig.removing()).await;
        assert!(
            matches!(parked_primary(&out), Error::Store(StoreError::StaleEpoch)),
            "{out:?}"
        );
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            1,
            "StaleEpoch is not retried"
        );
        assert!(absent(&rig.space.path));
        let intent = ticket(&rig).await;
        assert!(rig.snap().await.removal.unwrap().done_at.is_none());
        held(&rig, &intent).await;
        resolve(&rig, &intent).await;
        retired(&rig).await;
    }

    #[tokio::test]
    async fn rq15_removal_commit_evidence_distinguishes_rollback_from_committed_unknown() {
        for (fault, did_commit) in [
            (CommitFault::RolledBackUnknown, false),
            (CommitFault::CommittedUnknown, true),
        ] {
            let rig = Rig::new(None).await;
            let hold = Hold::new(0);
            rig.wire.script(
                std::iter::once(Act::Pass).chain((0..3).map(|index| Act::Unknown {
                    fault,
                    hold: (index == 0).then(|| hold.clone()),
                })),
            );
            let completion = rig.complete_removing(rig.removing());
            tokio::pin!(completion);
            tokio::select! {
                biased;
                out = &mut completion => panic!("{fault:?}: caller escaped the SQLite evidence barrier: {out:?}"),
                () = criterion_within("removal commit evidence", hold.entered.notified()) => {}
            }
            assert!(absent(&rig.space.path) && absent(&rig.space.sentinel));
            assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 2);
            assert_eq!(
                rig.wire.callbacks.load(Ordering::SeqCst),
                2,
                "real completion callback ran"
            );
            assert_eq!(rig.sw.ack_ok.load(Ordering::SeqCst), 1);
            let original = ticket(&rig).await;
            let mut expected = original.clone();
            if did_commit {
                expected.done_at = Some(rig.runtime.deps.clock.now_ms());
            }
            let mid = rig.snap().await;
            assert_eq!(
                mid.removal,
                Some(expected.clone()),
                "{fault:?}: actual SQLite outcome at first evidence"
            );
            assert!(mid.lease.is_none());
            held(&rig, &original).await;
            hold.release.notify_one();
            let out = criterion_within("removal settlement", &mut completion).await;
            assert_eq!(
                *hold.answers.lock().unwrap(),
                [did_commit],
                "{fault:?}: writer consumed actual evidence"
            );
            if did_commit {
                assert!(committed(&out), "{out:?}");
                assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
                assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 2);
                assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 2);
                retired(&rig).await;
            } else {
                assert!(
                    matches!(parked_primary(&out), Error::Store(StoreError::Backend(cause))
                        if cause.to_string().contains("daemon write did not commit")),
                    "{out:?}"
                );
                assert!(absent(&rig.space.path) && absent(&rig.space.sentinel));
                assert_eq!(
                    rig.snap().await,
                    mid,
                    "three rolled-back callbacks preserve the first open footprint"
                );
                assert_eq!(rig.space.calls.load(Ordering::SeqCst), 3);
                assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 4);
                assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 4);
                assert_eq!(ticket(&rig).await, original);
                held(&rig, &original).await;
                assert!(matches!(
                    rig.runtime.admit_claim().await,
                    Ok(Err(Blocked::Recovery))
                ));
                resolve(&rig, &original).await;
                retired(&rig).await;
            }
        }
    }

    #[tokio::test]
    async fn rq15_removed_workspace_fences_on_a_real_intervening_intent_or_task_write() {
        for change_intent in [true, false] {
            let rig = Rig::new(None).await;
            let path = rig.space.path.clone();
            let sentinel = rig.space.sentinel.clone();
            let observed = Arc::new(std::sync::Mutex::new(None));
            let readback = observed.clone();
            rig.wire.script([
                Act::Pass,
                Act::ChangeBeforeWrite(Box::new(move |unit| {
                    assert!(
                        absent(&path) && absent(&sentinel),
                        "physical removal preceded the writer fence"
                    );
                    let original = unit.get_intent(2)?.expect("original intent");
                    assert!(original.done_at.is_none());
                    *readback.lock().unwrap() = Some(original);
                    if change_intent {
                        unit.finish_intent(2, 7_001)?;
                        return Ok(());
                    }
                    let row = unit.get(EntityKind::Task, TASK)?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!();
                    };
                    assert_eq!(task.status, TaskStatus::Done);
                    task.status = TaskStatus::Review;
                    unit.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })),
            ]);
            let out = rig.complete_removing(rig.removing()).await;
            assert!(
                matches!(parked_primary(&out), Error::Store(StoreError::StaleEpoch)),
                "intent_change={change_intent}: {out:?}"
            );
            let original = observed
                .lock()
                .unwrap()
                .take()
                .expect("concurrent change executed");
            assert_eq!(ticket(&rig).await, original);
            held(&rig, &original).await;
            assert!(matches!(
                rig.runtime.admit_claim().await,
                Ok(Err(Blocked::Recovery))
            ));
            assert!(absent(&rig.space.path) && absent(&rig.space.sentinel));
            assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1, "immediate fence");
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 2);
            assert_eq!(
                rig.wire.callbacks.load(Ordering::SeqCst),
                2,
                "real fenced writer callback"
            );
            assert_eq!(rig.sw.ack_ok.load(Ordering::SeqCst), 1);
            let after = rig.snap().await;
            assert!(after.lease.is_none() && is_run(&after, RunStatus::Succeeded));
            let mut expected = original.clone();
            if change_intent {
                expected.done_at = Some(7_001);
            }
            assert_eq!(
                after.removal,
                Some(expected),
                "only the admitted intervening change persists"
            );
            let Entity::Task(task) = after.task.unwrap().entity else {
                panic!();
            };
            assert_eq!(
                task.status,
                if change_intent {
                    TaskStatus::Done
                } else {
                    TaskStatus::Review
                }
            );
            if !change_intent {
                rig.tx(|unit| {
                    let row = unit.get(EntityKind::Task, TASK)?.unwrap();
                    let Entity::Task(mut task) = row.entity else {
                        panic!()
                    };
                    task.status = TaskStatus::Done;
                    unit.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })
                .await;
            }
            resolve(&rig, &original).await;
            retired(&rig).await;
        }
    }

    #[tokio::test]
    async fn rq15_stop_in_retry_wait_keeps_the_exact_open_intent_after_removal() {
        let rig = Arc::new(Rig::new(None).await);
        let refused = Arc::new(tokio::sync::Notify::new());
        rig.wire.script([
            Act::Pass,
            Act::RefuseBeforeDisposalWait(refused.clone()),
            Act::Refuse(backend),
            Act::Refuse(backend),
        ]);
        let settlement = tokio::spawn({
            let rig = rig.clone();
            async move { rig.complete_removing(rig.removing()).await }
        });
        criterion_within("completion write refusal", refused.notified()).await;
        // On this current-thread runtime the refusal returns synchronously.
        // The coordinator reaches the retry select before yielding to this
        // task. Its clock is frozen and this task is already runnable.
        assert!(!settlement.is_finished(), "disposal still in retry wait");
        assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 2);
        assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1);
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
        assert!(absent(&rig.space.path) && absent(&rig.space.sentinel));
        let intent = ticket(&rig).await;
        assert!(intent.done_at.is_none());
        held(&rig, &intent).await;
        rig.runtime.continuations.disposals.stop();
        let out = criterion_within("disposal stop reply", settlement)
            .await
            .unwrap();
        tokio::time::resume();
        assert!(
            matches!(parked_primary(&out), Error::Stopped),
            "retry wait must return exact Stopped: {out:?}"
        );
        assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 2);
        assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1);
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
        assert_eq!(rig.snap().await.removal.as_ref(), Some(&intent));
        assert_eq!(ticket(&rig).await, intent);
        assert!(absent(&rig.space.path) && absent(&rig.space.sentinel));
        held(&rig, &intent).await;
        Arc::into_inner(rig).unwrap().close().await;
    }

    #[tokio::test]
    async fn rq15_missing_or_mismatched_intent_identity_never_runs_cleanup() {
        for mismatch in [false, true] {
            let rig = Rig::new(None).await;
            let finished = rig.runtime.finish.submit(rig.removing()).await;
            assert_eq!(finished, Ok(Disposition::Committed));
            let real = ticket(&rig).await;
            let mut wrong = real.clone();
            if mismatch {
                wrong.created_at += 1;
            } else {
                wrong.id += 100;
            }
            let effects = Effects {
                branch: None,
                approved: true,
                remove: true,
            };
            let out = rig
                .runtime
                .continuations
                .disposals
                .run(
                    &rig.runtime.deps,
                    &rig.runtime.finish,
                    PendingDisposal::new(rig.lease.clone(), effects, wrong.clone(), false),
                )
                .await;
            assert!(
                matches!(out, Err(Error::Store(StoreError::StaleEpoch))),
                "{out:?}"
            );
            assert_eq!(
                rig.space.calls.load(Ordering::SeqCst),
                0,
                "no physical cleanup"
            );
            assert!(
                rig.space.dir() && rig.space.sentinel(),
                "workspace untouched"
            );
            let after = rig.snap().await;
            assert!(
                after.removal.unwrap().done_at.is_none(),
                "the real intent stays open"
            );
            assert!(
                rig.runtime
                    .continuations
                    .disposals
                    .holds(&rig.lease, &wrong),
                "custody tied to the original ticket"
            );
            assert!(rig.runtime.continuations.disposals.pending());
        }
    }
}

/// RQ-9: exact selection and acknowledgement versus traversal after a
/// successful acknowledgement. RQ-5/6: the removal branch's other answers.
mod rq9 {
    use super::rq::*;
    use super::rq15::*;
    use super::*;
    use crate::container::finish_spool::port::SpoolError;
    use crate::orchestrator::lifecycle_v2::completion::Effects;

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fault {
        Select,
        Acknowledge,
        Traversal,
    }
    fn positions(log: &[&'static str], what: &str) -> Vec<usize> {
        log.iter()
            .enumerate()
            .filter(|(_, w)| **w == what)
            .map(|(i, _)| i)
            .collect()
    }

    #[tokio::test]
    async fn rq9_selection_and_acknowledgement_failures_retain_both_but_traversal_failure_retains_neither()
     {
        for fault in [Fault::Select, Fault::Acknowledge, Fault::Traversal] {
            // Mid-state: the submission alone, before any disposal.
            let rig = Rig::new(None).await;
            match fault {
                Fault::Select => rig.sw.exact_fail.store(1, Ordering::SeqCst),
                Fault::Acknowledge => rig.sw.ack_fail.store(1, Ordering::SeqCst),
                Fault::Traversal => rig.sw.traverse_fail.store(1, Ordering::SeqCst),
            }
            let record = rig.removing();
            let submitted = rig.runtime.finish.submit(record.clone()).await;
            assert_eq!(
                submitted,
                Err(FinishFailure::Spool(SpoolError::Unavailable)),
                "{fault:?}"
            );
            let intent = ticket(&rig).await;
            let mid = rig.snap().await;
            assert!(
                is_run(&mid, RunStatus::Succeeded) && mid.lease.is_none(),
                "committed first"
            );
            assert_eq!(mid.removal.as_ref().unwrap(), &intent);
            assert!(
                mid.removal.unwrap().done_at.is_none(),
                "same committed intent, open"
            );
            let spool_has = rig
                .spool
                .select_exact(record.clone())
                .await
                .unwrap()
                .is_some();
            assert_eq!(
                spool_has,
                fault != Fault::Traversal,
                "{fault:?}: spool retained or gone"
            );
            let acks = rig.sw.ack_calls.load(Ordering::SeqCst);
            assert_eq!(acks, usize::from(fault != Fault::Select), "{fault:?}");
            let report = rig.runtime.finish.report().await;
            assert!(report.recovery_required && !report.claims_allowed());
            // The settlement path drives the disposal from the same state.
            let effects = Effects {
                branch: None,
                approved: true,
                remove: true,
            };
            let calls_before = rig.sw.exact_calls.load(Ordering::SeqCst);
            let acks_before = rig.sw.ack_ok.load(Ordering::SeqCst);
            let out = rig
                .runtime
                .continuations
                .disposals
                .run(
                    &rig.runtime.deps,
                    &rig.runtime.finish,
                    PendingDisposal::new(rig.lease.clone(), effects, intent.clone(), true),
                )
                .await;
            assert!(out.is_ok(), "{fault:?}: {out:?}");
            retired(&rig).await;
            let log = rig.log.lock().unwrap().clone();
            let cleanup = positions(&log, "cleanup");
            assert_eq!(cleanup.len(), 1, "{fault:?}: one cleanup");
            match fault {
                Fault::Traversal => {
                    // The record was already acknowledged: the disposal's exact
                    // acknowledgement acts on nothing, so no second selection or ack.
                    assert_eq!(rig.sw.exact_calls.load(Ordering::SeqCst), calls_before);
                    assert_eq!(rig.sw.ack_ok.load(Ordering::SeqCst), acks_before);
                    assert_eq!(
                        rig.sw.ack_calls.load(Ordering::SeqCst),
                        1,
                        "no duplicate acknowledgement"
                    );
                }
                _ => {
                    // The exact acknowledgement is retried once, before any cleanup.
                    assert_eq!(rig.sw.ack_ok.load(Ordering::SeqCst), 1);
                    assert_eq!(rig.sw.exact_calls.load(Ordering::SeqCst), calls_before + 1);
                    let last_ack = *positions(&log, "ack").last().unwrap();
                    assert!(
                        last_ack < cleanup[0],
                        "{fault:?}: acknowledgement before cleanup: {log:?}"
                    );
                }
            }
            assert!(
                rig.spool.select_exact(record).await.unwrap().is_none(),
                "retired in every arm"
            );
        }
    }

    /// Through the coordinator's own settlement the same arms reach the disposal.
    #[tokio::test]
    async fn rq9_the_settlement_path_retires_each_arm_exactly_once() {
        for fault in [Fault::Select, Fault::Acknowledge, Fault::Traversal] {
            let rig = Rig::new(None).await;
            match fault {
                Fault::Select => rig.sw.exact_fail.store(1, Ordering::SeqCst),
                Fault::Acknowledge => rig.sw.ack_fail.store(1, Ordering::SeqCst),
                Fault::Traversal => rig.sw.traverse_fail.store(1, Ordering::SeqCst),
            }
            let out = rig.complete_removing(rig.removing()).await;
            assert!(committed(&out), "{fault:?}: {out:?}");
            retired(&rig).await;
            assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
            assert_eq!(rig.sw.ack_ok.load(Ordering::SeqCst), 1);
            assert!(!rig.space.dir());
        }
    }

    // ---- RQ-5 / RQ-6 -----------------------------------------------------------

    /// An installed intent with no disposal custody: the first submission
    /// settled and acknowledged the finish, then a second answer arrives.
    async fn installed(rig: &Rig) -> orch_core::store::intents::Intent {
        assert_eq!(
            rig.runtime.finish.submit(rig.removing()).await,
            Ok(Disposition::Committed)
        );
        ticket(rig).await
    }

    #[tokio::test]
    async fn rq5_a_second_refusal_with_an_installed_intent_runs_no_disposal() {
        let rig = Rig::new(None).await;
        // Hold the finish unacknowledged so the second submission is refused.
        rig.sw.ack_fail.store(1, Ordering::SeqCst);
        let record = rig.removing();
        assert_eq!(
            rig.runtime.finish.submit(record.clone()).await,
            Err(FinishFailure::Spool(SpoolError::Unavailable))
        );
        let intent = ticket(&rig).await;
        let before = rig.snap().await;
        let out = rig.complete_removing(record).await;
        assert!(
            matches!(
                out,
                Err(Error::Finish {
                    failure: FinishFailure::Full,
                    primary: None
                })
            ),
            "{out:?}"
        );
        assert_eq!(rig.snap().await, before, "nothing durable changed");
        assert_eq!(
            rig.runtime.continuations.disposals.len(),
            0,
            "no disposal registered"
        );
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0);
        assert!(
            rig.space.dir() && rig.space.sentinel(),
            "workspace retained"
        );
        assert_eq!(ticket(&rig).await, intent, "intent retained");
        assert!(rig.snap().await.removal.unwrap().done_at.is_none());
    }

    #[tokio::test]
    async fn rq5_receiver_closure_with_an_installed_intent_runs_no_disposal() {
        let rig = Rig::new(None).await;
        rig.sw.traverse_panic.store(1, Ordering::SeqCst);
        let out = rig.complete_removing(rig.removing()).await;
        assert!(
            matches!(
                out,
                Err(Error::Finish {
                    failure: FinishFailure::Stopped,
                    primary: None
                })
            ),
            "{out:?}"
        );
        let intent = ticket(&rig).await;
        let after = rig.snap().await;
        assert!(
            is_run(&after, RunStatus::Succeeded) && after.lease.is_none(),
            "finish committed"
        );
        assert!(after.removal.unwrap().done_at.is_none());
        assert_eq!(rig.runtime.continuations.disposals.len(), 0);
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0);
        assert!(rig.space.dir() && rig.space.sentinel());
        assert!(
            rig.runtime.finish.shutdown().await.is_err(),
            "the panicked worker marks the owner failed"
        );
        let _ = intent;
    }

    #[tokio::test]
    async fn rq6_a_non_committed_answer_with_an_installed_intent_runs_no_disposal() {
        let rig = Rig::new(None).await;
        let intent = installed(&rig).await;
        // A second record for the same run under another epoch is not the claim.
        let mut stranger = rig.removing();
        stranger.epoch += 1;
        let before = rig.snap().await;
        let out = rig.complete_removing(stranger).await;
        assert!(
            matches!(out, Ok(Outcome::Finished(Disposition::Closed))),
            "{out:?}"
        );
        assert_eq!(rig.snap().await, before, "the closure wrote nothing");
        assert_eq!(rig.runtime.continuations.disposals.len(), 0, "no disposal");
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0);
        assert!(
            rig.space.dir() && rig.space.sentinel(),
            "workspace retained"
        );
        assert_eq!(ticket(&rig).await, intent);
        // An earlier lineage token is parked, not applied.
        let mut earlier = rig.removing();
        earlier.lineage = "earlier-lineage".into();
        let out = rig.complete_removing(earlier).await;
        assert!(
            matches!(out, Ok(Outcome::Finished(Disposition::RecoveryRequired))),
            "{out:?}"
        );
        assert_eq!(rig.runtime.continuations.disposals.len(), 0);
        assert!(rig.space.dir());
    }

    #[tokio::test]
    async fn rq5_rq6_a_single_submission_always_takes_the_normal_committed_cleanup() {
        let rig = Rig::new(None).await;
        let out = rig.complete_removing(rig.removing()).await;
        assert!(committed(&out), "{out:?}");
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
        retired(&rig).await;
        assert!(absent(&rig.space.path));
    }
}

mod rq1 {
    use super::rq::*;
    use super::*;
    use crate::orchestrator::lifecycle_v2::criteria;
    use orch_core::workspace::LocalWorkspace;
    use orch_domain::ReviewCriterion;
    use std::os::unix::fs::PermissionsExt;

    const FAULTS: [ViewFault; 13] = [
        ViewFault::RunError,
        ViewFault::RunMissing,
        ViewFault::RunChanged,
        ViewFault::LeaseError,
        ViewFault::LeaseMissing,
        ViewFault::LeaseChanged,
        ViewFault::TaskError,
        ViewFault::TaskMissing,
        ViewFault::TaskNotInProgress,
        ViewFault::TaskOtherAssignee,
        ViewFault::AgentError,
        ViewFault::AgentMissing,
        ViewFault::AgentOtherTask,
    ];
    const CRITERIA: [ReviewCriterion; 2] = [ReviewCriterion::Lint, ReviewCriterion::TestPass];

    /// The reads of the faulted snapshot, in order: run, lease, task, agent.
    fn expected_reads(fault: ViewFault) -> Vec<&'static str> {
        let all = ["view-run", "view-lease", "view-task", "view-agent"];
        let upto = match fault {
            ViewFault::Observe => 4,
            ViewFault::RunError | ViewFault::RunMissing | ViewFault::RunChanged => 1,
            ViewFault::LeaseError | ViewFault::LeaseMissing | ViewFault::LeaseChanged => 2,
            ViewFault::TaskError
            | ViewFault::TaskMissing
            | ViewFault::TaskNotInProgress
            | ViewFault::TaskOtherAssignee => 3,
            ViewFault::AgentError | ViewFault::AgentMissing | ViewFault::AgentOtherTask => 4,
        };
        all[..upto].to_vec()
    }
    fn is_read_refusal(fault: ViewFault) -> bool {
        matches!(
            fault,
            ViewFault::RunError
                | ViewFault::LeaseError
                | ViewFault::TaskError
                | ViewFault::AgentError
        )
    }
    /// The task's criteria are configured and a stub `npm` records each launch.
    async fn arm(rig: &Rig) {
        let npm = rig.f.root.path().join("npm");
        std::fs::write(&npm, "#!/bin/sh\nprintf l >> launches\n").unwrap();
        std::fs::set_permissions(npm, std::fs::Permissions::from_mode(0o700)).unwrap();
        rig.tx(|u| {
            let row = u.get(EntityKind::Task, TASK)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                panic!()
            };
            task.review_criteria = Some(CRITERIA.to_vec());
            u.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await;
    }
    fn launches(rig: &Rig) -> usize {
        std::fs::read_to_string(rig.f.root.path().join("launches")).map_or(0, |text| text.len())
    }
    fn shared(rig: &Rig) -> LocalWorkspace {
        LocalWorkspace::SharedRoot {
            project_root: rig.f.root.path().to_path_buf(),
        }
    }
    async fn run(
        rig: &Rig,
        workspace: Option<&LocalWorkspace>,
        collector: &mut Collector,
    ) -> Result<criteria::Report> {
        run_with_control(rig, workspace, collector, &Control::new()).await
    }

    async fn run_with_control(
        rig: &Rig,
        workspace: Option<&LocalWorkspace>,
        collector: &mut Collector,
        control: &Control,
    ) -> Result<criteria::Report> {
        criteria::run(
            &rig.runtime.deps,
            &rig.run,
            &rig.lease,
            workspace,
            control,
            collector,
            &CRITERIA,
        )
        .await
    }
    fn task_of(snap: &Snap) -> Task {
        let Some(Record {
            entity: Entity::Task(task),
            ..
        }) = &snap.task
        else {
            panic!()
        };
        (**task).clone()
    }

    #[tokio::test]
    async fn rq1_clean_run_reads_authority_six_times_and_persists_once() {
        let rig = Rig::new(None).await;
        arm(&rig).await;
        let before = rig.wire.read_calls.load(Ordering::SeqCst);
        let ws = shared(&rig);
        let report = run(&rig, Some(&ws), &mut Collector::default())
            .await
            .unwrap();
        assert!(report.executed && report.passed && report.results.len() == 2);
        // entry, then per criterion: before launch and before release; then persist.
        assert_eq!(rig.wire.read_calls.load(Ordering::SeqCst) - before, 6);
        assert_eq!(launches(&rig), 2);
        let task = task_of(&rig.snap().await);
        assert_eq!(task.review_results.as_ref(), Some(&report.results));
        assert_eq!(
            task.proof.unwrap().test_results.as_deref(),
            Some(report.summary.as_str())
        );
    }

    struct OriginalReaps {
        position: usize,
        next: oneshot::Receiver<(LaunchRecord, CancellationToken)>,
        held: Vec<(LaunchRecord, u32)>,
    }

    impl OriginalReaps {
        fn watch_next(control: &Control) -> oneshot::Receiver<(LaunchRecord, CancellationToken)> {
            let (send, receive) = oneshot::channel();
            *control.seams.launch_observer.lock().unwrap() = Some(send);
            receive
        }

        fn observe(&mut self, control: &Control) {
            use orch_infra::process::held::LaunchState;
            match self.position {
                2 | 4 => {
                    let (record, _) = self.next.try_recv().expect("original held launch");
                    let LaunchState::Launched {
                        pid,
                        proof: orch_infra::process::held::Completion::Pending,
                    } = record.state()
                    else {
                        panic!(
                            "release authorization requires the original held child: {:?}",
                            record.state()
                        );
                    };
                    assert!(
                        self.held
                            .iter()
                            .all(|(earlier, _)| !record.same_attempt(earlier)),
                        "criterion attempts must have distinct original watches"
                    );
                    self.held.push((record, pid));
                }
                3 | 5 => {
                    self.assert_reaped((self.position - 1) / 2);
                    if self.position == 3 {
                        self.next = Self::watch_next(control);
                    }
                }
                _ => {}
            }
            self.position += 1;
        }

        fn assert_reaped(&self, expected: usize) {
            assert_eq!(
                self.held.len(),
                expected,
                "authorization position {}: original watch count",
                self.position
            );
            use orch_infra::process::held::LaunchState;
            for (record, original_pid) in &self.held {
                assert!(
                    matches!(record.state(), LaunchState::Launched {
                        pid, proof: orch_infra::process::held::Completion::Reaped(_)
                    } if pid == *original_pid),
                    "authorization position {} lacks definitive reap for original PID {original_pid}: {:?}",
                    self.position,
                    record.state()
                );
            }
        }
    }

    #[tokio::test]
    async fn rq1_each_authorization_read_stops_the_path_at_its_own_position() {
        for index in 0..6 {
            for fault in FAULTS {
                check_refusal(index, Some(fault)).await;
            }
        }
    }

    #[tokio::test]
    async fn rq1_snapshot_open_refusal_stops_at_each_authorization_position() {
        for index in 0..6 {
            check_refusal(index, None).await;
        }
    }

    async fn check_refusal(index: usize, fault: Option<ViewFault>) {
        let rig = Rig::new(None).await;
        arm(&rig).await;
        let before = rig.snap().await;
        let base = rig.wire.read_calls.load(Ordering::SeqCst);
        let context = format!("read {} fault {fault:?}", index + 1);
        let control = Arc::new(Control::new());
        let originals = Arc::new(std::sync::Mutex::new(OriginalReaps {
            position: 0,
            next: OriginalReaps::watch_next(&control),
            held: vec![],
        }));
        *rig.wire.read_observer.lock().unwrap() = Some(Box::new({
            let originals = originals.clone();
            let control = control.clone();
            move || originals.lock().unwrap().observe(&control)
        }));
        rig.wire
            .views_as(std::iter::repeat_n(Some(ViewFault::Observe), index).chain([fault]));
        if fault.is_none() {
            rig.wire
                .reads_as(std::iter::repeat_n(true, index).chain([false]));
        }
        let ws = shared(&rig);
        let error = run_with_control(&rig, Some(&ws), &mut Collector::default(), &control)
            .await
            .err()
            .unwrap_or_else(|| panic!("{context}: did not fail"));
        rig.wire.read_observer.lock().unwrap().take();
        match fault {
            None => assert!(
                matches!(&error, Error::Store(StoreError::Backend(cause))
                    if cause.to_string().contains("synthetic snapshot refusal")),
                "{context}: {error:?}"
            ),
            Some(fault) if is_read_refusal(fault) => assert!(
                matches!(&error, Error::Store(StoreError::Backend(cause))
                    if cause.to_string().contains("synthetic read refusal")),
                "{context}: {error:?}"
            ),
            Some(_) => assert!(
                matches!(&error, Error::Store(StoreError::StaleEpoch)),
                "{context}: {error:?}"
            ),
        }
        assert_eq!(
            rig.wire.read_calls.load(Ordering::SeqCst) - base,
            index + 1,
            "{context}"
        );
        assert_eq!(launches(&rig), [0, 0, 0, 1, 1, 2][index], "{context}");
        originals
            .lock()
            .unwrap()
            .assert_reaped(usize::from(index >= 2) + usize::from(index >= 4));
        assert!(rig.work.is_idle(), "{context}: native work leaked");
        let mut expected = Vec::new();
        for _ in 0..index {
            expected.push("read");
            expected.extend(expected_reads(ViewFault::Observe));
        }
        if let Some(fault) = fault {
            expected.push("read");
            expected.extend(expected_reads(fault));
        } else {
            expected.push("read-refused");
        }
        assert_eq!(
            *rig.log.lock().unwrap(),
            expected,
            "{context}: authorization read prefix"
        );
        assert_eq!(rig.snap().await, before, "{context}: unchanged footprint");
        let expected_primary = format!("{error:?}");
        let record = if fault.is_none() {
            rig.succeeded_with_effects_error(CRITERIA.to_vec())
        } else {
            rig.record(false, false)
        };
        let out = rig.complete_with(record, Err(error)).await;
        assert!(
            matches!(out, Err(Error::Completion { primary, finish: Disposition::Committed, cleanup: None })
                if format!("{primary:?}") == expected_primary),
            "{context}: settlement changed the criteria primary"
        );
        if fault.is_none() {
            let after = rig.snap().await;
            assert!(
                is_run(&after, RunStatus::Succeeded),
                "{context}: successful agent exit persisted"
            );
            assert_eq!(task_of(&after).status, TaskStatus::Review, "{context}");
            assert!(after.lease.is_none() && after.retry.is_none(), "{context}");
            assert!(after.removal.is_none(), "{context}");
            assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1, "{context}");
            assert_eq!(rig.sw.ack_ok.load(Ordering::SeqCst), 1, "{context}");
            assert_eq!(launches(&rig), [0, 0, 0, 1, 1, 2][index], "{context}");
        }
    }

    #[tokio::test]
    async fn rq2_a_missing_workspace_records_one_unexecuted_decision_and_launches_nothing() {
        let rig = Rig::new(None).await;
        arm(&rig).await;
        let base = rig.wire.read_calls.load(Ordering::SeqCst);
        let mut collector = Collector::default();
        let report = run(&rig, None, &mut collector).await.unwrap();
        assert!(report.configured && !report.executed && !report.passed);
        assert!(report.results.is_empty());
        assert!(
            report
                .summary
                .contains("original checked workspace unavailable")
        );
        assert_eq!(collector.last_sequence(), 1);
        assert_eq!(launches(&rig), 0);
        let task = task_of(&rig.snap().await);
        assert_eq!(task.review_results, None);
        assert_eq!(
            task.proof.unwrap().test_results.as_deref(),
            Some(report.summary.as_str())
        );
        // entry authorization plus the persist authorization, nothing else.
        assert_eq!(rig.wire.read_calls.load(Ordering::SeqCst) - base, 2);
    }

    #[tokio::test]
    async fn rq2_a_collector_exhaustion_or_persist_failure_keeps_the_primary_and_persists_nothing()
    {
        // Collector exhausted while recording the missing workspace.
        let rig = Rig::new(None).await;
        arm(&rig).await;
        let before = rig.snap().await;
        let error = run(&rig, None, &mut Collector::after(u64::MAX))
            .await
            .err()
            .expect("an exhausted collector must refuse the path with its error");
        assert!(
            matches!(error, Error::Store(StoreError::CounterExhausted)),
            "{error:?}"
        );
        assert_eq!(launches(&rig), 0);
        assert_eq!(rig.snap().await, before);

        // Collector exhausted after a criterion really ran: the run happened, the
        // decision is not persisted.
        let rig = Rig::new(None).await;
        arm(&rig).await;
        let before = rig.snap().await;
        let ws = shared(&rig);
        let error = run(&rig, Some(&ws), &mut Collector::after(u64::MAX))
            .await
            .err()
            .unwrap();
        assert!(
            matches!(error, Error::Store(StoreError::CounterExhausted)),
            "{error:?}"
        );
        assert_eq!(launches(&rig), 1);
        assert_eq!(rig.snap().await, before);

        // Persist authorization fails (the second read) after the event was
        // collected: the event stays collected, no row is written.
        for fault in FAULTS {
            let rig = Rig::new(None).await;
            arm(&rig).await;
            let before = rig.snap().await;
            rig.wire.views_as([None, Some(fault)]);
            let mut collector = Collector::default();
            let error = run(&rig, None, &mut collector)
                .await
                .err()
                .expect("a refused persist must refuse the path with its error");
            assert!(
                matches!(
                    error,
                    Error::Store(StoreError::Backend(_) | StoreError::StaleEpoch)
                ),
                "{fault:?}: {error:?}"
            );
            assert_eq!(collector.last_sequence(), 1, "{fault:?}");
            assert_eq!(launches(&rig), 0, "{fault:?}");
            assert_eq!(rig.snap().await, before, "{fault:?}");
        }
    }
}

/// RQ-7/11 (the non-removal settlement) and RQ-3a/4 (retry-due overflow).
mod rq7 {
    use super::rq::*;
    use super::*;
    use crate::container::finish_spool::port::SpoolError;
    use crate::orchestrator::lifecycle_v2::completion::Effects;

    #[derive(Clone, Copy, Debug)]
    enum Case {
        Committed,
        Closed,
        RestoreClosed,
        CounterExhausted,
        RecoveryRequired,
        Invalid,
        Stopped,
        Full,
        Spool,
    }
    const CASES: [Case; 9] = [
        Case::Committed,
        Case::Closed,
        Case::RestoreClosed,
        Case::CounterExhausted,
        Case::RecoveryRequired,
        Case::Invalid,
        Case::Stopped,
        Case::Full,
        Case::Spool,
    ];
    fn primary() -> Error {
        Error::Process(orch_core::Error::other("synthetic completion primary"))
    }
    pub(super) fn is_effects_refusal(error: &Error) -> bool {
        matches!(error, Error::Store(StoreError::Backend(cause))
            if cause.to_string().contains("synthetic snapshot refusal"))
    }

    pub(super) fn is_primary(error: &Error) -> bool {
        matches!(error, Error::Process(cause) if cause.to_string().contains("synthetic completion primary"))
    }
    pub(super) fn effects(fails: bool) -> Result<Effects> {
        if fails {
            Err(primary())
        } else {
            Ok(Effects {
                branch: None,
                approved: false,
                remove: false,
            })
        }
    }

    /// B:1896-1912. The settled answer and the completion effects combine into
    /// exactly one typed result, and the durable footprint is the storage's.
    #[tokio::test]
    async fn rq7_rq11_the_settled_answer_and_the_effects_combine_into_one_typed_result() {
        for case in CASES {
            for fails in [false, true] {
                let context = format!("{case:?} effects_fail={fails}");
                let rig = Rig::new(match case {
                    Case::RestoreClosed => Some("earlier-lineage"),
                    _ => None,
                })
                .await;
                let mut record = rig.record(false, false);
                match case {
                    Case::Committed | Case::CounterExhausted | Case::Full | Case::Spool => {}
                    Case::Closed => {
                        // No run and no lease: nothing of this claim remains.
                        rig.delete_run().await;
                        rig.drop_lease().await;
                    }
                    Case::RestoreClosed => {
                        rig.end_run().await;
                        rig.drop_lease().await;
                        record.lineage = "earlier-lineage".into();
                    }
                    Case::RecoveryRequired => record.lineage = "earlier-lineage".into(),
                    Case::Invalid => record.policy.decision = None,
                    Case::Stopped => {
                        let _ = rig.runtime.finish.shutdown().await;
                    }
                }
                match case {
                    Case::CounterExhausted => rig
                        .wire
                        .script([Act::Refuse(|| StoreError::CounterExhausted)]),
                    // An unacknowledgeable spool answers Spool after the commit.
                    Case::Spool => rig.sw.ack_fail.store(1, Ordering::SeqCst),
                    Case::Full => {
                        rig.sw.ack_fail.store(1, Ordering::SeqCst);
                        let first = rig.complete(record.clone()).await;
                        assert!(
                            matches!(
                                &first,
                                Err(Error::Finish {
                                    failure: FinishFailure::Spool(_),
                                    primary: None
                                })
                            ),
                            "{context}: the first, unacknowledged submission: {first:?}"
                        );
                    }
                    _ => {}
                }
                let before = rig.snap().await;
                let out = rig.complete_with(record, effects(fails)).await;
                let after = rig.snap().await;
                let expect_disposition = match case {
                    Case::Committed => Some(Disposition::Committed),
                    Case::Closed => Some(Disposition::Closed),
                    Case::RestoreClosed => Some(Disposition::RestoreClosed),
                    Case::CounterExhausted => Some(Disposition::CounterExhausted),
                    Case::RecoveryRequired => Some(Disposition::RecoveryRequired),
                    _ => None,
                };
                if let Some(expected) = expect_disposition {
                    if fails {
                        match &out {
                            Err(Error::Completion {
                                primary: p,
                                finish,
                                cleanup: None,
                            }) if *finish == expected && is_primary(p) => {}
                            other => panic!("{context}: {other:?}"),
                        }
                    } else {
                        assert!(
                            matches!(&out, Ok(Outcome::Finished(d)) if *d == expected),
                            "{context}: {out:?}"
                        );
                    }
                } else {
                    let want = match case {
                        Case::Invalid => FinishFailure::Invalid,
                        Case::Stopped => FinishFailure::Stopped,
                        Case::Full => FinishFailure::Full,
                        Case::Spool => FinishFailure::Spool(SpoolError::Unavailable),
                        _ => unreachable!(),
                    };
                    match &out {
                        Err(Error::Finish {
                            failure,
                            primary: p,
                        }) if *failure == want => {
                            assert_eq!(p.as_deref().is_some_and(is_primary), fails, "{context}");
                            assert_eq!(p.is_some(), fails, "{context}");
                        }
                        other => panic!("{context}: {other:?}"),
                    }
                }
                // Footprint: only the Committed case writes anything here.
                match case {
                    Case::Committed => {
                        assert!(is_run(&after, RunStatus::Failed), "{context}");
                        assert!(after.lease.is_none(), "{context}");
                    }
                    Case::Closed
                    | Case::RestoreClosed
                    | Case::CounterExhausted
                    | Case::RecoveryRequired
                    | Case::Invalid
                    | Case::Stopped
                    | Case::Full => {
                        assert_eq!(after, before, "{context}: footprint");
                    }
                    Case::Spool => {}
                }
                // The effects never decide the finish: the same submissions happen.
                if matches!(case, Case::Committed) {
                    assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 1, "{context}");
                }
            }
        }
    }

    /// B:2183-2195 (2.22h2/h3): the failed start's one caller answer over every
    /// disposition and failure. The ordinary failed finish answers with its
    /// committed outcome (E753 O-1). Recovery closure and refusal preserve
    /// the start failure as primary (RQ-3b/3c/3d, RQ-12).
    #[tokio::test]
    async fn rq3bcd_failed_start_answers_every_disposition_and_failure_with_the_start_primary() {
        let after_claim = |out: &Result<Outcome>| matches!(out, Err(Error::Start(start)) if matches!(start.as_ref(), StartError::AfterClaim(_)));
        let finish_with_start = |out: &Result<Outcome>, want: FinishFailure| {
            matches!(out, Err(Error::Finish { failure, primary: Some(p) })
                if *failure == want
                    && matches!(p.as_ref(), Error::Start(start) if matches!(start.as_ref(), StartError::AfterClaim(_))))
        };
        for case in CASES {
            let context = format!("{case:?}");
            let rig = Rig::new(match case {
                Case::RestoreClosed => Some("earlier-lineage"),
                Case::RecoveryRequired => Some("a-different-owner-lineage"),
                _ => None,
            })
            .await;
            let mut lease = rig.lease.clone();
            match case {
                Case::Committed | Case::CounterExhausted | Case::Full | Case::Spool => {}
                Case::Closed => {
                    rig.delete_run().await;
                    rig.drop_lease().await;
                }
                Case::RestoreClosed => {
                    rig.end_run().await;
                    rig.drop_lease().await;
                    lease.lineage = "earlier-lineage".into();
                }
                Case::RecoveryRequired => {}
                Case::Invalid => rig.wire.script([Act::Refuse(|| StoreError::StaleEpoch)]),
                Case::Stopped => {
                    let _ = rig.runtime.finish.shutdown().await;
                }
            }
            match case {
                Case::CounterExhausted => rig
                    .wire
                    .script([Act::Refuse(|| StoreError::CounterExhausted)]),
                Case::Spool => rig.sw.ack_fail.store(1, Ordering::SeqCst),
                Case::Full => {
                    rig.sw.ack_fail.store(1, Ordering::SeqCst);
                    let first = rig.fail_start(&Control::new()).await;
                    assert!(
                        finish_with_start(&first, FinishFailure::Spool(SpoolError::Unavailable)),
                        "{context}: {first:?}"
                    );
                }
                _ => {}
            }
            let before = rig.snap().await;
            let out = rig
                .fail_start_as(
                    &Control::new(),
                    lease,
                    StartError::Process(orch_core::Error::other("delivery failed")),
                )
                .await;
            let after = rig.snap().await;
            match case {
                Case::Committed => {
                    assert!(
                        matches!(&out, Ok(Outcome::Finished(Disposition::Committed))),
                        "{context}: {out:?}"
                    );
                }
                Case::Closed
                | Case::RestoreClosed
                | Case::CounterExhausted
                | Case::RecoveryRequired => {
                    assert!(after_claim(&out), "{context}: {out:?}");
                }
                Case::Invalid => assert!(
                    finish_with_start(&out, FinishFailure::Invalid),
                    "{context}: {out:?}"
                ),
                Case::Stopped => assert!(
                    finish_with_start(&out, FinishFailure::Stopped),
                    "{context}: {out:?}"
                ),
                Case::Full => assert!(
                    finish_with_start(&out, FinishFailure::Full),
                    "{context}: {out:?}"
                ),
                Case::Spool => assert!(
                    finish_with_start(&out, FinishFailure::Spool(SpoolError::Unavailable)),
                    "{context}: {out:?}"
                ),
            }
            // The durable footprint, not the answer, separates the arms.
            match case {
                Case::Committed => {
                    assert!(
                        is_run(&after, RunStatus::Failed) && after.lease.is_none(),
                        "{context}"
                    );
                    assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 1, "{context}");
                }
                Case::Spool => {
                    assert!(
                        is_run(&after, RunStatus::Failed) && after.lease.is_none(),
                        "{context}: committed before the spool error"
                    );
                    assert!(
                        !rig.runtime.finish.report().await.claims_allowed(),
                        "{context}"
                    );
                }
                _ => assert_eq!(after, before, "{context}: footprint"),
            }
            let report = rig.runtime.finish.report().await;
            match case {
                Case::CounterExhausted => assert!(
                    report.counter_exhausted && !report.recovery_required,
                    "{context}"
                ),
                Case::RecoveryRequired => assert!(
                    report.recovery_required && !report.claims_allowed(),
                    "{context}"
                ),
                Case::Invalid | Case::Stopped | Case::Full | Case::Spool => {
                    assert!(
                        report.recovery_required && !report.claims_allowed(),
                        "{context}"
                    )
                }
                _ => {}
            }
        }
        // A cancelled start answers `Cancelled` for a disposition and the typed
        // `Finish` error for a failure, whatever the owner did.
        let rig = Rig::new(None).await;
        let out = rig
            .fail_start_as(&Control::new(), rig.lease.clone(), StartError::Cancelled)
            .await;
        assert!(matches!(out, Ok(Outcome::Cancelled)), "{out:?}");
        assert!(is_run(&rig.snap().await, RunStatus::Cancelled));
        let rig = Rig::new(None).await;
        rig.wire.script([Act::Refuse(|| StoreError::StaleEpoch)]);
        let out = rig
            .fail_start_as(&Control::new(), rig.lease.clone(), StartError::Cancelled)
            .await;
        assert!(
            matches!(&out, Err(Error::Finish { failure: FinishFailure::Invalid, primary: Some(p) })
                if matches!(p.as_ref(), Error::Start(start) if matches!(start.as_ref(), StartError::AfterClaim(_)))),
            "{out:?}"
        );
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum LiveFailure {
        ReplyClosed,
        AckFailed,
        TraverseAfterAck,
        TraverseAfterPark,
    }

    /// Compare using an independent SQLite read and the episode's accepted
    /// input. The finish builder and writer are deliberately not used as oracles.
    fn whole_finish(before: &Snap, after: &Snap, record: &FinishRecord, context: &str) {
        use orch_core::store::{events::EventGap, finish::RunResult, retries::Retry};

        let succeeded = record.outcome.status == RunStatus::Succeeded;
        let mut expected = before.clone();
        let run_row = expected.run.as_mut().unwrap();
        let Entity::Run(run) = &mut run_row.entity else {
            panic!()
        };
        run.status = record.outcome.status;
        run.finished_at = Some(record.outcome.finished_at.clone());
        run.error = record.outcome.error.clone();
        run.error_kind = record.outcome.error_kind;
        run.tokens = record.outcome.tokens;
        run_row.revision = run_row.revision.next().unwrap();
        assert_eq!(after.run, expected.run, "{context}: run");
        expected.lease = None;
        assert_eq!(after.lease, expected.lease, "{context}: lease");

        let task_row = expected.task.as_mut().unwrap();
        let Entity::Task(task) = &mut task_row.entity else {
            panic!()
        };
        task.updated_at = record.outcome.finished_at.clone();
        if succeeded {
            task.status = TaskStatus::Review;
            task.proof
                .get_or_insert_with(Default::default)
                .agent_summary = record.result.clone();
            task.feedback = None;
        } else {
            task.status = TaskStatus::Retrying;
        }
        task_row.revision = task_row.revision.next().unwrap();
        assert_eq!(after.task, expected.task, "{context}: task");

        let agent_row = expected.agent.as_mut().unwrap();
        let Entity::Agent(agent) = &mut agent_row.entity else {
            panic!()
        };
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        agent.stats.total_runs += 1;
        agent.stats.total_runtime_ms += record.policy.runtime_ms;
        if succeeded {
            agent.stats.tasks_completed += 1;
        } else {
            agent.stats.tasks_failed += 1;
            agent.last_error = Some(orch_domain::AgentLastError {
                message: record.outcome.error.clone().unwrap(),
                kind: "unknown".into(),
                timestamp: record.outcome.finished_at.clone(),
            });
        }
        agent_row.revision = agent_row.revision.next().unwrap().next().unwrap();
        agent_row.position += 1;
        assert_eq!(after.agent, expected.agent, "{context}: agent");

        if !succeeded {
            let config = orch_domain::default_config();
            let delay = orch_domain::calculate_retry_delay(
                0,
                config.scheduling.retry_base_delay_ms,
                config.scheduling.retry_max_delay_ms,
            );
            expected.retry = Some(Retry {
                task: TASK.into(),
                attempt: 2,
                due_at: record.policy.now_ms + i64::try_from(delay).unwrap(),
                error: "delivery failed".into(),
            });
        }
        assert_eq!(after.retry, expected.retry, "{context}: retry");
        expected.result = record.result.clone().map(|summary| RunResult { summary });
        assert_eq!(after.result, expected.result, "{context}: result");
        if succeeded {
            expected.usage = Some(orch_core::RunUsage {
                tokens_input: Some(5),
                ..Default::default()
            });
        }
        assert_eq!(after.usage, expected.usage, "{context}: usage");
        expected.totals.runs += 1;
        expected.totals.runtime_ms += record.policy.runtime_ms;
        if succeeded {
            expected.totals.tasks_completed += 1;
            expected.totals.tokens_input = Some(5);
        }
        assert_eq!(after.totals, expected.totals, "{context}: totals");
        if succeeded {
            expected.gaps.push(EventGap {
                after_seq: 0,
                dropped: 3,
            });
        }
        assert_eq!(after.gaps, expected.gaps, "{context}: gaps");
        if !succeeded {
            // Only this failed-start caller hands its claimed intent to finish.
            let mut intent = before
                .start_intent
                .clone()
                .expect("claimed start intent before settlement");
            assert_eq!(intent.done_at, None, "{context}: start was pending");
            assert!(
                matches!(&intent.payload, orch_core::store::intents::IntentPayload::ProcessStart { run }
                    if run == &record.run),
                "{context}: own process.start payload"
            );
            assert!(expected.intents.contains(&intent), "{context}: pending row");
            expected.intents.retain(|pending| pending.id != intent.id);
            intent.done_at = Some(record.policy.now_ms);
            expected.start_intent = Some(intent);
        }
        assert_eq!(
            after, &expected,
            "{context}: other intents and whole finish"
        );
        eprintln!("E266 whole finish {context}: {after:?}");
    }

    async fn live_failure(start: bool, remove: bool, effects_fail: bool, phase: LiveFailure) {
        let rig = Rig::new(None).await;
        assert!(rig.runtime.finish.recover().await.unwrap().claims_allowed());
        let context = format!("start={start} remove={remove} effects={effects_fail} {phase:?}");
        let parked = phase == LiveFailure::TraverseAfterPark;
        let ack_failed = phase == LiveFailure::AckFailed;
        let reply_closed = phase == LiveFailure::ReplyClosed;
        if remove && !parked {
            // ReleasedOnly commits without installing a removal intent.
            rig.end_run().await;
        }
        let before = rig.snap().await;
        let initial_traversals = rig.sw.traversals.load(Ordering::SeqCst);
        if parked {
            rig.wire
                .script([Act::Refuse(|| StoreError::CounterExhausted)]);
        }
        match phase {
            LiveFailure::ReplyClosed => rig.sw.traverse_panic.store(1, Ordering::SeqCst),
            LiveFailure::AckFailed => rig.sw.ack_fail.store(1, Ordering::SeqCst),
            LiveFailure::TraverseAfterAck | LiveFailure::TraverseAfterPark => {
                rig.sw.traverse_fail.store(1, Ordering::SeqCst);
            }
        }
        let control = Control::new();
        let out = if start {
            rig.fail_start(&control).await
        } else if remove {
            rig.complete_removing(rig.removing()).await
        } else {
            let mut record = if effects_fail {
                rig.succeeded_with_effects_error(vec![])
            } else {
                rig.record(false, false)
            };
            let effects = if effects_fail {
                record.event_gaps = vec![(0, 3)];
                record.last_event_number = Some(3);
                rig.refuse_completion_effects().await
            } else {
                effects(false)
            };
            rig.complete_with(record, effects).await
        };
        let wanted = if reply_closed {
            FinishFailure::Stopped
        } else {
            FinishFailure::Spool(SpoolError::Unavailable)
        };
        let Err(Error::Finish { failure, primary }) = &out else {
            panic!("{context}: expected typed finish failure, got {out:?}");
        };
        assert_eq!(*failure, wanted, "{context}");
        if start {
            assert!(
                matches!(primary.as_deref(), Some(Error::Start(error))
                    if matches!(error.as_ref(), StartError::AfterClaim(claim)
                        if matches!(claim.cause.as_ref(), StartError::Process(cause)
                            if cause.to_string().contains("delivery failed"))
                            && claim.claim.lease == rig.lease && claim.cleanup.is_none())),
                "{context}: exact failed-start primary {primary:?}"
            );
            assert_eq!(
                control.seams.finish_submissions.load(Ordering::Relaxed),
                1,
                "{context}"
            );
        } else if effects_fail {
            assert!(
                primary.as_deref().is_some_and(is_effects_refusal),
                "{context}: completion primary {primary:?}"
            );
        } else {
            assert!(primary.is_none(), "{context}: no effects primary");
        }
        let after = rig.snap().await;
        let record = rig
            .sw
            .last_persist
            .lock()
            .unwrap()
            .clone()
            .expect("admitted publication");
        if parked {
            assert_eq!(after, before, "{context}: parked before callback");
        } else if remove {
            let mut expected = before;
            expected.lease = None;
            assert_eq!(after, expected, "{context}: release only");
        } else if start || effects_fail {
            assert_eq!(
                record.outcome.status,
                if start {
                    RunStatus::Failed
                } else {
                    RunStatus::Succeeded
                }
            );
            assert!(!record.policy.remove_workspace, "{context}");
            whole_finish(&before, &after, &record, &context);
        } else {
            assert!(
                is_run(&after, RunStatus::Failed) && after.lease.is_none(),
                "{context}"
            );
            assert!(after.retry.is_some(), "{context}: failed run retry");
        }
        assert!(
            after.removal.is_none(),
            "{context}: no durable removal intent"
        );
        assert!(
            rig.runtime.finish.workspace_intent(RUN).await.is_none(),
            "{context}"
        );
        assert!(
            rig.space.dir() && rig.space.sentinel(),
            "{context}: workspace retained"
        );
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0, "{context}");
        assert!(!rig.runtime.continuations.disposals.pending(), "{context}");
        assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 1, "{context}");
        assert_eq!(
            rig.wire.callbacks.load(Ordering::SeqCst),
            usize::from(!parked),
            "{context}"
        );
        assert_eq!(
            rig.sw.ack_calls.load(Ordering::SeqCst),
            usize::from(!parked),
            "{context}"
        );
        assert_eq!(
            rig.sw.ack_ok.load(Ordering::SeqCst),
            usize::from(!parked && !ack_failed),
            "{context}: exact acknowledgement success"
        );
        assert_eq!(
            rig.sw.traversals.load(Ordering::SeqCst) - initial_traversals,
            usize::from(!ack_failed),
            "{context}: failure phase"
        );
        assert_eq!(record.run, RUN, "{context}");
        let selected = rig.spool.select_exact(record.clone()).await.unwrap();
        assert_eq!(
            selected.is_some(),
            parked || ack_failed,
            "{context}: exact spool custody"
        );
        assert!(
            rig.runtime.finish.unsafe_finishes().await.is_empty(),
            "{context}"
        );
        if !reply_closed {
            let report = rig.runtime.finish.report().await;
            assert!(
                report.recovered && report.recovery_required && !report.failed,
                "{context}"
            );
            assert_eq!(report.last_error, Some(wanted), "{context}");
            assert_eq!((report.active, report.unspooled), (0, 0), "{context}");
            assert_eq!(report.counter_exhausted, parked, "{context}");
            assert!(!report.claims_allowed(), "{context}");
        }
        // Volatile replay precedes traversal. A second refusal at traversal
        // keeps an exact lookup or a republish attributable to volatile custody.
        rig.sw.traverse_fail.store(1, Ordering::SeqCst);
        let before_ack = rig.sw.ack_calls.load(Ordering::SeqCst);
        let before_select = rig.sw.exact_calls.load(Ordering::SeqCst);
        let _ = rig.runtime.finish.recover().await;
        assert_eq!(
            rig.sw.exact_calls.load(Ordering::SeqCst) - before_select,
            usize::from(ack_failed),
            "{context}: volatile exact lookup only when ack failed"
        );
        assert_eq!(
            rig.sw.ack_calls.load(Ordering::SeqCst) - before_ack,
            usize::from(ack_failed),
            "{context}: volatile acknowledgement retained only when ack failed"
        );
        assert_eq!(
            rig.sw.persists.load(Ordering::SeqCst),
            1,
            "{context}: no volatile republication"
        );
        eprintln!(
            "E266 live {context}: {wanted:?} durable status={:?} retry={:?} usage={:?} result={:?} totals={:?} gaps={:?} intents={:?} start_intent={:?} removal={:?}",
            record.outcome.status,
            after.retry,
            after.usage,
            after.result,
            after.totals,
            after.gaps,
            after.intents,
            after.start_intent,
            after.removal
        );
        if reply_closed {
            assert_eq!(
                rig.runtime.finish.shutdown().await.unwrap_err(),
                FinishFailure::Stopped,
                "{context}"
            );
            let report = rig.runtime.finish.report().await;
            assert!(
                report.failed && report.active == 0 && !report.claims_allowed(),
                "{context}"
            );
        }
        rig.close().await;
    }

    #[tokio::test]
    async fn rq3_failed_start_traversal_after_parking_retains_each_publication_history() {
        for recovery in [false, true] {
            for (first, later) in [(true, false), (false, false), (false, true)] {
                let rig = Rig::new(recovery.then_some("earlier-lineage")).await;
                assert!(rig.runtime.finish.recover().await.unwrap().claims_allowed());
                let before = rig.snap().await;
                let context =
                    format!("failed start recovery={recovery} first={first} later={later}");
                let mut lease = rig.lease.clone();
                if recovery {
                    lease.lineage = "earlier-lineage".into();
                }
                rig.sw.persists_as([first, later]);
                if later {
                    rig.wire.script([Act::Refuse(backend)]);
                }
                if !recovery {
                    rig.wire
                        .script([Act::Refuse(|| StoreError::CounterExhausted)]);
                }
                rig.sw.traverse_fail.store(1, Ordering::SeqCst);
                let control = Control::new();
                let out = rig
                    .fail_start_as(
                        &control,
                        lease.clone(),
                        StartError::Process(orch_core::Error::other("delivery failed")),
                    )
                    .await;
                assert!(
                    matches!(&out, Err(Error::Finish {
                        failure: FinishFailure::Spool(SpoolError::Unavailable), primary: Some(primary),
                    }) if matches!(primary.as_ref(), Error::Start(start) if
                        matches!(start.as_ref(), StartError::AfterClaim(claim) if claim.claim.lease == lease
                            && matches!(claim.cause.as_ref(), StartError::Process(cause)
                                if cause.to_string().contains("delivery failed"))))),
                    "{context}: exact typed primary and traversal failure: {out:?}"
                );
                assert_eq!(
                    control.seams.finish_submissions.load(Ordering::SeqCst),
                    1,
                    "{context}"
                );
                assert_eq!(
                    rig.wire.submissions.load(Ordering::SeqCst),
                    1 + usize::from(later),
                    "{context}"
                );
                assert_eq!(
                    rig.wire.callbacks.load(Ordering::SeqCst),
                    usize::from(recovery),
                    "{context}"
                );
                assert_eq!(rig.sw.ack_calls.load(Ordering::SeqCst), 0, "{context}");
                assert_eq!(rig.snap().await, before, "{context}: parked footprint");
                assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0, "{context}");
                assert!(rig.space.dir() && rig.space.sentinel(), "{context}");
                assert!(!rig.runtime.continuations.disposals.pending(), "{context}");
                assert!(
                    rig.runtime.finish.workspace_intent(RUN).await.is_none(),
                    "{context}"
                );

                let record = rig.sw.last_persist.lock().unwrap().clone().unwrap();
                assert_eq!(record.outcome.status, RunStatus::Failed, "{context}");
                assert_eq!(record.lineage, lease.lineage, "{context}");
                assert!(!record.policy.remove_workspace, "{context}");
                let published = first || later;
                assert_eq!(
                    rig.spool
                        .select_exact(record.clone())
                        .await
                        .unwrap()
                        .is_some(),
                    published,
                    "{context}: exact spool"
                );
                let report = rig.runtime.finish.report().await;
                assert!(
                    report.recovered && !report.failed && report.recovery_required,
                    "{context}"
                );
                assert_eq!(
                    report.counter_exhausted, !recovery,
                    "{context}: counter flag"
                );
                assert_eq!(
                    report.last_error,
                    Some(FinishFailure::Spool(SpoolError::Unavailable)),
                    "{context}"
                );
                assert_eq!(
                    (report.active, report.unspooled),
                    (0, usize::from(!published)),
                    "{context}"
                );
                assert!(!report.claims_allowed(), "{context}");
                let unsafe_runs = if published {
                    vec![]
                } else {
                    vec![RUN.to_owned()]
                };
                assert_eq!(
                    rig.runtime.finish.unsafe_finishes().await,
                    unsafe_runs,
                    "{context}: unsafe inventory"
                );
                let persists = rig.sw.persists.load(Ordering::SeqCst);
                assert_eq!(persists, 1 + usize::from(later), "{context}");
                rig.sw.traverse_fail.store(1, Ordering::SeqCst);
                let _ = rig.runtime.finish.recover().await;
                assert_eq!(
                    rig.sw.persists.load(Ordering::SeqCst) - persists,
                    usize::from(!first),
                    "{context}: exact volatile custody"
                );
                assert_eq!(
                    rig.sw.last_persist.lock().unwrap().as_ref(),
                    Some(&record),
                    "{context}"
                );
                eprintln!(
                    "E266 {context}: published={published} volatile={} unspooled={} callbacks={} no ack or finish writes",
                    !first,
                    report.unspooled,
                    usize::from(recovery)
                );
                rig.close().await;
            }
        }
    }

    #[tokio::test]
    async fn rq7_removal_marked_recovery_required_keeps_workspace_without_an_intent() {
        for traversal in [true, false] {
            let rig = Rig::new(Some("earlier-lineage")).await;
            assert!(rig.runtime.finish.recover().await.unwrap().claims_allowed());
            let before = rig.snap().await;
            rig.sw
                .traverse_fail
                .store(usize::from(!traversal), Ordering::SeqCst);
            let mut record = rig.removing();
            record.lineage = "earlier-lineage".into();
            assert!(record.policy.remove_workspace);
            let out = rig.complete_removing(record.clone()).await;
            if traversal {
                assert!(
                    matches!(out, Ok(Outcome::Finished(Disposition::RecoveryRequired))),
                    "{out:?}"
                );
            } else {
                assert!(
                    matches!(
                        out,
                        Err(Error::Finish {
                            failure: FinishFailure::Spool(SpoolError::Unavailable),
                            primary: None,
                        })
                    ),
                    "{out:?}"
                );
            }
            let report = rig.runtime.finish.report().await;
            assert!(report.recovered && report.recovery_required && !report.failed);
            assert_eq!(
                report.last_error,
                (!traversal).then_some(FinishFailure::Spool(SpoolError::Unavailable)),
                "removal-marked worker traversal classification"
            );
            assert!(!report.counter_exhausted && !report.claims_allowed());
            assert_eq!((report.active, report.unspooled), (0, 0));
            assert_eq!(
                rig.snap().await,
                before,
                "parked removal must write nothing"
            );
            assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 1);
            assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 1);
            assert_eq!(rig.sw.ack_calls.load(Ordering::SeqCst), 0);
            assert!(rig.spool.select_exact(record).await.unwrap().is_some());
            assert!(rig.runtime.finish.workspace_intent(RUN).await.is_none());
            assert!(!rig.runtime.continuations.disposals.pending());
            assert_eq!(rig.space.calls.load(Ordering::SeqCst), 0);
            assert!(rig.space.dir() && rig.space.sentinel());
            eprintln!(
                "E266 removal-marked RecoveryRequired traversal={traversal}: published, no finish writes, no ack, no cleanup"
            );
            rig.close().await;
        }
    }

    #[tokio::test]
    async fn rq3_failed_start_distinguishes_admitted_reply_close_ack_and_both_traversal_errors() {
        for phase in [
            LiveFailure::ReplyClosed,
            LiveFailure::AckFailed,
            LiveFailure::TraverseAfterAck,
            LiveFailure::TraverseAfterPark,
        ] {
            live_failure(true, false, false, phase).await;
        }
        let rig = Rig::new(None).await;
        rig.runtime.finish.shutdown().await.unwrap();
        let before = rig.snap().await;
        let out = rig.fail_start(&Control::new()).await;
        assert!(matches!(out, Err(Error::Finish {
            failure: FinishFailure::Stopped, primary: Some(primary),
        }) if matches!(primary.as_ref(), Error::Start(error)
            if matches!(error.as_ref(), StartError::AfterClaim(claim)
                if matches!(claim.cause.as_ref(), StartError::Process(cause)
                    if cause.to_string().contains("delivery failed"))))));
        assert_eq!(
            rig.wire.submissions.load(Ordering::SeqCst),
            0,
            "pre-admission stop"
        );
        assert_eq!(rig.wire.callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(rig.sw.traversals.load(Ordering::SeqCst), 0);
        assert_eq!(rig.snap().await, before);
    }

    #[tokio::test]
    async fn rq7_rq11_completion_distinguishes_admitted_reply_close_ack_and_both_traversal_errors()
    {
        for phase in [
            LiveFailure::ReplyClosed,
            LiveFailure::AckFailed,
            LiveFailure::TraverseAfterAck,
            LiveFailure::TraverseAfterPark,
        ] {
            live_failure(false, false, false, phase).await;
            live_failure(false, false, true, phase).await;
            // The valid caller sets removal only on successful effects.
            live_failure(false, true, false, phase).await;
        }
    }

    /// 3.17m2, route (i): the removal flag is set but the finish was not a whole
    /// one, so the owner holds no intent. No disposal runs, the workspace stays,
    /// and the caller still reads `Committed`. Route (ii) is the continued retry
    /// in `rq13_continued_retry_distinguishes_committed_from_rolled_back_by_footprint`.
    #[tokio::test]
    async fn rq6_rq11_a_removal_flag_without_an_owner_intent_runs_no_disposal() {
        for replaced in [false, true] {
            // ReleasedOnly: the run had already ended, its exact lease is current.
            // RunOnly: the exact lease is gone (dropped, or replaced by another run).
            for (ended, lease) in [(true, true), (true, false), (false, false)] {
                let rig = Rig::new(None).await;
                if ended {
                    rig.end_run().await;
                }
                let replacement = if !lease {
                    if replaced {
                        Some(rig.replace_lease().await)
                    } else {
                        rig.drop_lease().await;
                        None
                    }
                } else if replaced {
                    continue;
                } else {
                    None
                };
                let context = format!("replaced={replaced} ended={ended} exact_lease={lease}");
                let before = rig.snap().await;
                let out = rig.complete_removing(rig.removing()).await;
                assert!(committed(&out), "{context}: {out:?}");
                let after = rig.snap().await;
                assert!(
                    rig.runtime.finish.workspace_intent(RUN).await.is_none(),
                    "{context}: no owner intent"
                );
                assert_eq!(
                    rig.runtime.continuations.disposals.len(),
                    0,
                    "{context}: no live disposal"
                );
                assert_eq!(
                    rig.space.calls.load(Ordering::SeqCst),
                    0,
                    "{context}: no physical cleanup"
                );
                assert!(
                    rig.space.dir() && rig.space.sentinel(),
                    "{context}: workspace retained"
                );
                assert_eq!(
                    after.removal, None,
                    "{context}: no removal intent was written"
                );
                assert_eq!(after.intents, before.intents, "{context}");
                assert_eq!(
                    after.other_lease.as_ref(),
                    replacement.as_ref(),
                    "{context}"
                );
            }
        }
    }

    /// B:2177 and the B:1774-1804 data path: the due time of a retry must not
    /// wrap. Native call-site propagation of B:1804 is not synthetic.
    #[tokio::test]
    async fn rq3a_a_retry_due_overflow_refuses_before_any_writer_attempt_and_keeps_the_claim() {
        for (clock, delay) in [(Some(i64::MAX - 5), None), (None, Some(u64::MAX))] {
            let rig = Rig::build(None, clock, delay).await;
            let before = rig.snap().await;
            let out = rig.fail_start(&Control::new()).await;
            assert!(
                matches!(&out, Err(Error::Store(StoreError::CounterExhausted))),
                "{clock:?} {delay:?}: {out:?}"
            );
            assert_eq!(
                rig.wire.submissions.load(Ordering::SeqCst),
                0,
                "no writer attempt"
            );
            assert_eq!(rig.sw.persists.load(Ordering::SeqCst), 0, "nothing spooled");
            assert_eq!(rig.snap().await, before, "claim, run and lease are kept");
            assert!(before.lease.is_some() && before.run.is_some());
        }
        // Control: the same claim with a legal clock and delay finishes the run.
        let rig = Rig::build(None, None, None).await;
        let out = rig.fail_start(&Control::new()).await;
        assert!(
            matches!(&out, Ok(Outcome::Finished(Disposition::Committed))),
            "{out:?}"
        );
        assert_eq!(rig.wire.submissions.load(Ordering::SeqCst), 1);
        let after = rig.snap().await;
        assert!(is_run(&after, RunStatus::Failed) && after.lease.is_none());
    }

    #[tokio::test]
    async fn local_finish_retry_uses_zero_based_delay_and_replays_without_rescheduling() {
        for (attempt, expected_retry) in [
            (1, Some((2, 10_000))),
            (2, Some((3, 20_000))),
            (6, Some((7, 300_000))),
            (7, None),
        ] {
            let rig = Rig::build_with_attempts(None, None, None, attempt - 1, 7).await;
            let record = rig.record(false, false);
            assert_eq!(record.policy.attempt, attempt);
            assert_eq!(
                record
                    .policy
                    .retry
                    .as_ref()
                    .map(|retry| (retry.next_attempt, retry.due_at_ms - record.policy.now_ms)),
                expected_retry,
                "attempt {attempt}: sampled retry"
            );

            // Leave the committed finish in the spool for recovery.
            rig.sw.ack_fail.store(1, Ordering::SeqCst);
            let outcome = rig.complete_with(record.clone(), effects(false)).await;
            assert!(matches!(
                outcome,
                Err(Error::Finish {
                    failure: FinishFailure::Spool(SpoolError::Unavailable),
                    ..
                })
            ));
            let settled = rig.snap().await;
            assert!(is_run(&settled, RunStatus::Failed) && settled.lease.is_none());
            assert_eq!(
                settled
                    .retry
                    .as_ref()
                    .map(|retry| (retry.attempt, retry.due_at - record.policy.now_ms)),
                expected_retry,
                "attempt {attempt}: stored retry"
            );
            assert!(
                rig.spool
                    .select_exact(record.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(rig.runtime.finish.recover().await.unwrap().claims_allowed());
            assert!(rig.spool.select_exact(record).await.unwrap().is_none());
            assert_eq!(rig.snap().await, settled, "attempt {attempt}: replay");
            rig.close().await;
        }
    }

    /// The completion-side record constructor at the same boundaries.
    #[tokio::test]
    async fn rq4_finish_record_overflow_arms_are_typed_and_the_legal_boundary_is_not() {
        // The record's due time is `terminal.now_ms + delay`; the clock is
        // sampled by the caller, so the terminal carries it.
        let build = |rig: &Rig, attempts: u32, now_ms: i64| {
            let (mut task, agent) = rig.parts();
            task.attempts = attempts;
            let mut terminal = rig.terminal(false);
            terminal.now_ms = now_ms;
            finish_record(&rig.runtime.deps, &task, &agent, &rig.lease, terminal, None)
        };
        // The attempt counter cannot be incremented past its width.
        let rig = Rig::build(None, None, None).await;
        let (task, _) = rig.parts();
        let mut deps_task = task.clone();
        deps_task.max_attempts = u32::MAX;
        let (_, agent) = rig.parts();
        let out = finish_record(
            &rig.runtime.deps,
            &Task {
                attempts: u32::MAX - 1,
                ..deps_task.clone()
            },
            &agent,
            &rig.lease,
            rig.terminal(false),
            None,
        );
        assert!(out.is_ok(), "attempts MAX-1 + 1 still fits");
        let out = finish_record(
            &rig.runtime.deps,
            &Task {
                attempts: u32::MAX,
                ..deps_task
            },
            &agent,
            &rig.lease,
            rig.terminal(false),
            None,
        );
        assert!(
            out.is_ok() && out.unwrap().policy.retry.is_none(),
            "attempts at max: no retry, no overflow"
        );
        // The due time wraps: refused, not clamped.
        let rig = Rig::build(None, None, None).await;
        assert!(matches!(
            build(&rig, 0, i64::MAX - 5),
            Err(Error::Store(StoreError::CounterExhausted))
        ));
        // The delay does not fit a signed time: refused.
        let rig = Rig::build(None, None, Some(u64::MAX)).await;
        assert!(matches!(
            build(&rig, 0, 3_000),
            Err(Error::Store(StoreError::CounterExhausted))
        ));
        // A legal due time is built.
        let rig = Rig::build(None, None, None).await;
        assert!(build(&rig, 0, 3_000).is_ok());
    }
}

/// RQ-8/10: the disposal's own exits, each driven through `Disposals::run`.
mod rq10 {
    use super::rq::*;
    use super::rq15::*;
    use super::*;
    use crate::container::finish_spool::port::SpoolError;
    use crate::orchestrator::lifecycle_v2::completion::Effects;
    use std::time::{Duration, Instant};

    fn effects() -> Effects {
        Effects {
            branch: None,
            approved: true,
            remove: true,
        }
    }
    /// The finish is committed and acknowledged; the intent is open and held by
    /// the owner. `ack_pending` leaves the finish unacknowledged instead.
    async fn staged(rig: &Rig, ack_pending: bool) -> orch_core::store::intents::Intent {
        if ack_pending {
            rig.sw.ack_fail.store(1, Ordering::SeqCst);
        }
        let first = rig.runtime.finish.submit(rig.removing()).await;
        assert_eq!(first.is_err(), ack_pending, "{first:?}");
        ticket(rig).await
    }
    async fn run(
        rig: &Rig,
        intent: &orch_core::store::intents::Intent,
        effects: Effects,
        ack_pending: bool,
    ) -> Result<()> {
        rig.runtime
            .continuations
            .disposals
            .run(
                &rig.runtime.deps,
                &rig.runtime.finish,
                PendingDisposal::new(rig.lease.clone(), effects, intent.clone(), ack_pending),
            )
            .await
    }
    fn reads(rig: &Rig) -> usize {
        rig.wire.read_calls.load(Ordering::SeqCst)
    }
    fn untouched(rig: &Rig) {
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            0,
            "no physical cleanup"
        );
        assert!(
            rig.space.dir() && rig.space.sentinel(),
            "workspace untouched"
        );
    }

    /// 3.17j1 and 3.17j9c: an entry for the run exists, so nothing is attempted
    /// and the earlier entry stays exactly as it was.
    #[tokio::test]
    async fn rq10_j1_a_registry_conflict_attempts_nothing_and_keeps_the_earlier_entry() {
        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.space.then([Clean::Fail, Clean::Fail, Clean::Fail]);
        let first = run(&rig, &intent, effects(), false).await;
        assert!(first.is_err());
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 3);
        held(&rig, &intent).await;
        let calls = rig.space.calls.load(Ordering::SeqCst);
        let base = reads(&rig);
        let second = run(&rig, &intent, effects(), false).await;
        assert!(
            matches!(second, Err(Error::Store(StoreError::StaleEpoch))),
            "{second:?}"
        );
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            calls,
            "no attempt in the second call"
        );
        assert_eq!(reads(&rig), base, "no read either");
        held(&rig, &intent).await;
        assert_eq!(rig.runtime.continuations.disposals.len(), 1);
        assert!(rig.snap().await.removal.unwrap().done_at.is_none());
    }

    /// 3.17j2 and 3.17j9c: a stop before the first attempt, and a stop in the
    /// wait after a failed one.
    #[tokio::test]
    async fn rq10_j2_a_stop_before_or_between_attempts_returns_stopped_and_keeps_the_entry() {
        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.runtime.continuations.disposals.stop();
        let base = reads(&rig);
        let out = run(&rig, &intent, effects(), false).await;
        assert!(matches!(out, Err(Error::Stopped)), "{out:?}");
        untouched(&rig);
        assert_eq!(reads(&rig), base, "the stop is checked before any read");
        held(&rig, &intent).await;
        assert!(rig.snap().await.removal.unwrap().done_at.is_none());

        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.space.then([Clean::Fail, Clean::Remove]);
        let runtime = rig.runtime.clone();
        *rig.space.hook.lock().unwrap() =
            Some(Box::new(move || runtime.continuations.disposals.stop()));
        let out = run(&rig, &intent, effects(), false).await;
        assert!(matches!(out, Err(Error::Stopped)), "{out:?}");
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            1,
            "no second attempt"
        );
        assert!(rig.space.dir(), "the failed attempt removed nothing");
        held(&rig, &intent).await;
        assert!(rig.snap().await.removal.unwrap().done_at.is_none());
    }

    /// 3.17j3: the exact acknowledgement's three arms and the retry they take.
    #[tokio::test]
    async fn rq10_j3_the_exact_acknowledgement_arms() {
        // Not this intent: Invalid on every attempt, never any cleanup.
        let rig = Rig::new(None).await;
        let real = staged(&rig, true).await;
        let mut other = real.clone();
        other.id += 100;
        let started = Instant::now();
        let out = run(&rig, &other, effects(), true).await;
        assert!(
            matches!(
                &out,
                Err(Error::Finish {
                    failure: FinishFailure::Invalid,
                    primary: None
                })
            ),
            "{out:?}"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(190),
            "two waits before the third attempt"
        );
        untouched(&rig);
        assert_eq!(
            rig.sw.ack_ok.load(Ordering::SeqCst),
            0,
            "nothing acknowledged"
        );
        held(&rig, &other).await;

        // No volatile record: the acknowledgement is a successful no-op, and the
        // cleanup runs once.
        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        let acks = rig.sw.ack_calls.load(Ordering::SeqCst);
        run(&rig, &intent, effects(), true).await.unwrap();
        assert_eq!(
            rig.sw.ack_calls.load(Ordering::SeqCst),
            acks,
            "no second acknowledgement"
        );
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
        retired(&rig).await;

        // A retained record that is not Committed: Invalid, nothing removed.
        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.sw.ack_fail.store(1, Ordering::SeqCst);
        let mut stranger = rig.removing();
        stranger.epoch += 1;
        // The stranger's Closed answer is retained unacknowledged.
        let closed = rig.runtime.finish.submit(stranger).await;
        assert_eq!(closed, Err(FinishFailure::Spool(SpoolError::Unavailable)));
        let out = run(&rig, &intent, effects(), true).await;
        assert!(
            matches!(
                &out,
                Err(Error::Finish {
                    failure: FinishFailure::Invalid,
                    primary: None
                })
            ),
            "{out:?}"
        );
        untouched(&rig);
    }

    /// 3.17j4: a refused snapshot is retried within the bound; an absent intent
    /// is covered by rq15's identity test.
    #[tokio::test]
    async fn rq10_j4_a_refused_intent_read_is_retried_within_the_bound() {
        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.wire.reads_as([false]);
        run(&rig, &intent, effects(), false).await.unwrap();
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
        retired(&rig).await;

        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.wire.reads_as([false, false, false]);
        let out = run(&rig, &intent, effects(), false).await;
        assert!(
            matches!(&out, Err(Error::Store(StoreError::Backend(_)))),
            "{out:?}"
        );
        untouched(&rig);
        held(&rig, &intent).await;
        assert!(rig.snap().await.removal.unwrap().done_at.is_none());
        resolve(&rig, &intent).await;
        retired(&rig).await;
    }

    /// 3.17j5a: each pre-removal fence, and a refused cleanup snapshot.
    #[tokio::test]
    async fn rq10_j5a_each_pre_removal_fence_returns_stale_epoch_at_once_and_removes_nothing() {
        #[derive(Clone, Copy, Debug)]
        enum Fence {
            LeasePresent,
            TaskNotDone,
            BranchMismatch,
            IntentAlreadyDone,
        }
        for fence in [
            Fence::LeasePresent,
            Fence::TaskNotDone,
            Fence::BranchMismatch,
            Fence::IntentAlreadyDone,
        ] {
            let rig = Rig::new(None).await;
            let mut intent = staged(&rig, false).await;
            let mut fx = effects();
            match fence {
                Fence::LeasePresent => {
                    // The finish released the claim; another run now holds the task.
                    rig.tx(|u| {
                        let ClaimOutcome::Granted(_) = u.claim_lease(
                            &NewLease {
                                task: TASK.into(),
                                agent: "agent".into(),
                                run: OTHER_RUN.into(),
                            },
                            2_000,
                        )?
                        else {
                            panic!("lease refused")
                        };
                        Ok(())
                    })
                    .await;
                }
                Fence::TaskNotDone => {
                    rig.tx(|u| {
                        let row = u.get(EntityKind::Task, TASK)?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            panic!()
                        };
                        task.status = TaskStatus::Review;
                        u.update(Entity::Task(task), row.revision)?;
                        Ok(())
                    })
                    .await;
                }
                Fence::BranchMismatch => fx.branch = Some("synthetic/other-branch".into()),
                Fence::IntentAlreadyDone => {
                    let id = intent.id;
                    rig.tx(move |u| {
                        u.finish_intent(id, 9_000)?;
                        Ok(())
                    })
                    .await;
                    intent = rig.snap().await.removal.unwrap();
                    assert!(intent.done_at.is_some());
                }
            }
            let base = reads(&rig);
            let out = run(&rig, &intent, fx, false).await;
            assert!(
                matches!(&out, Err(Error::Store(StoreError::StaleEpoch))),
                "{fence:?}: {out:?}"
            );
            assert_eq!(
                reads(&rig) - base,
                2,
                "{fence:?}: one attempt: its intent read and the cleanup read"
            );
            untouched(&rig);
            assert!(
                rig.runtime
                    .continuations
                    .disposals
                    .holds(&rig.lease, &intent),
                "{fence:?}"
            );
        }
        // A refused cleanup snapshot is retried: the attempt's own read passes.
        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.wire.reads_as([true, false]);
        run(&rig, &intent, effects(), false).await.unwrap();
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 1);
        retired(&rig).await;
    }

    /// 3.17n (RQ-8): the retained-task flag, not the shape of the error, parks a
    /// worker. The same `Finish` and `Completion` errors are fatal without it.
    #[test]
    fn rq8_only_a_retained_disposal_classifies_a_worker_error_as_parked() {
        let finish = Error::Finish {
            failure: FinishFailure::Stopped,
            primary: None,
        };
        let completion = Error::Completion {
            primary: Box::new(Error::Store(StoreError::StaleEpoch)),
            finish: Disposition::Committed,
            cleanup: None,
        };
        for error in [finish, completion] {
            assert!(classify_worker_failure(&error, false) == WorkerFailure::Fatal);
            assert!(classify_worker_failure(&error, true) == WorkerFailure::ParkedDisposal);
        }
    }

    /// 3.17j8: three attempts at most, two waits at least a delay each.
    #[tokio::test]
    async fn rq10_j8_three_attempts_two_delays_then_the_error() {
        let rig = Rig::new(None).await;
        let intent = staged(&rig, false).await;
        rig.space
            .then([Clean::Fail, Clean::Fail, Clean::Fail, Clean::Fail]);
        let started = Instant::now();
        let out = run(&rig, &intent, effects(), false).await;
        assert!(
            started.elapsed() >= Duration::from_millis(190),
            "two delays"
        );
        assert!(
            parked_primary_of(&out)
                .to_string()
                .contains("synthetic cleanup refusal"),
            "{out:?}"
        );
        assert_eq!(
            rig.space.calls.load(Ordering::SeqCst),
            3,
            "exactly three attempts"
        );
        held(&rig, &intent).await;
        // The fourth planned refusal is still unspent.
        resolve_err(&rig, &intent).await;
        assert_eq!(rig.space.calls.load(Ordering::SeqCst), 4);
    }
    fn parked_primary_of(out: &Result<()>) -> &Error {
        out.as_ref().expect_err("an error")
    }
    async fn resolve_err(rig: &Rig, intent: &orch_core::store::intents::Intent) {
        assert!(
            rig.runtime
                .resolve_disposal(RUN, intent.id)
                .await
                .unwrap()
                .wait()
                .await
                .is_err()
        );
    }
}

#[derive(Clone, Copy, Debug)]
enum OriginalExitFault {
    Normal,
    MockAdvisory,
    InconclusiveWait,
    DroppedAdvisory,
    InjectedEarlyLoss,
}

macro_rules! original_exit_case {
    ($name:ident, $fault:ident, $code:expr, $signal:expr, $ack:expr) => {
        #[tokio::test]
        async fn $name() {
            x5_original_exit(OriginalExitFault::$fault, $code, $signal, false, $ack, None).await;
        }
    };
}

original_exit_case!(
    x5_mock_advisory_then_original_proof,
    MockAdvisory,
    Some(0),
    None,
    true
);
original_exit_case!(x5_normal_success, Normal, Some(0), None, false);
original_exit_case!(x5_normal_nonzero, Normal, Some(7), None, false);
original_exit_case!(x5_normal_signal, Normal, None, Some(15), false);
original_exit_case!(
    x5_inconclusive_success,
    InconclusiveWait,
    Some(0),
    None,
    true
);
original_exit_case!(
    x5_inconclusive_nonzero,
    InconclusiveWait,
    Some(7),
    None,
    false
);
original_exit_case!(
    x5_inconclusive_signal,
    InconclusiveWait,
    None,
    Some(15),
    false
);
original_exit_case!(x5_dropped_success, DroppedAdvisory, Some(0), None, true);
original_exit_case!(x5_dropped_nonzero, DroppedAdvisory, Some(7), None, false);
original_exit_case!(x5_dropped_signal, DroppedAdvisory, None, Some(15), false);
// Linux SIGRTMAX has no nix Signal name, so this real Unknown error has the
// same display text as the missing advisory. Its origin must still win.
original_exit_case!(
    x5_preserves_independent_unknown,
    Normal,
    None,
    Some(64),
    false
);

#[tokio::test]
async fn c2a1_bound_preserves_custody_and_lease_with_either_fault() {
    for fault in [
        OriginalExitFault::InconclusiveWait,
        OriginalExitFault::DroppedAdvisory,
    ] {
        x5_original_exit(fault, None, Some(15), true, false, None).await;
    }
}

macro_rules! bounded_consumed_advisory_case {
    ($name:ident, $fault:ident, $stop:ident) => {
        #[tokio::test]
        async fn $name() {
            x5_original_exit(
                OriginalExitFault::$fault,
                None,
                Some(15),
                true,
                false,
                Some(AdvisoryStop::$stop),
            )
            .await;
        }
    };
}

bounded_consumed_advisory_case!(c2a1_consumed_empty_before_cancel, InconclusiveWait, Cancel);
bounded_consumed_advisory_case!(
    c2a1_consumed_empty_before_deadline,
    InconclusiveWait,
    Deadline
);
bounded_consumed_advisory_case!(c2a1_consumed_empty_before_stall, InconclusiveWait, Stall);
bounded_consumed_advisory_case!(
    c2a1_consumed_early_loss_before_cancel,
    InjectedEarlyLoss,
    Cancel
);
bounded_consumed_advisory_case!(
    c2a1_consumed_early_loss_before_deadline,
    InjectedEarlyLoss,
    Deadline
);
bounded_consumed_advisory_case!(
    c2a1_consumed_early_loss_before_stall,
    InjectedEarlyLoss,
    Stall
);

async fn x5_original_exit(
    fault: OriginalExitFault,
    code: Option<i32>,
    signal: Option<i32>,
    withhold_through_bound: bool,
    fail_first_ack: bool,
    after_consumed: Option<AdvisoryStop>,
) {
    use crate::container::held_launch::{HoldGate, tests::real_returning};
    use crate::orchestrator::lifecycle_v2::finish::{CommitFault, synthetic_sqlite};
    use futures::FutureExt;
    use orch_core::process::{ExitOutcome, ExitState};
    use orch_infra::process::held::{Completion as ReapState, ReapUnresolved, SettleStage};
    use std::{panic::AssertUnwindSafe, time::Duration};
    use tokio::sync::oneshot::error::TryRecvError;

    const TASK: &str = "tsk_packet_b_original";
    const RUN: &str = "run_0000001";
    let expected_exit = ExitOutcome { code, signal };
    let succeeded = code == Some(0);
    let post_marker = after_consumed.is_some();
    let exit = match (code, signal) {
        (Some(code), None) => format!("exit {code}"),
        (None, Some(signal)) => format!(r#"kill -{signal} "$$""#),
        _ => unreachable!("a fixture needs exactly one exit code or signal"),
    };
    let fixture = Fixture::new("memory").await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    if !withhold_through_bound {
        git(root.path(), &["init", "-b", "main"]);
        git(root.path(), &["config", "user.name", "Synthetic"]);
        git(
            root.path(),
            &["config", "user.email", "synthetic@example.invalid"],
        );
        git(root.path(), &["commit", "--allow-empty", "-m", "base"]);
    }
    let canary = root.path().join("outside-workspace");
    std::fs::write(&canary, b"retained").unwrap();
    let (_data_root, _data, sql, commit) = synthetic_sqlite();
    let sql = Arc::new(sql);
    let lineage = sql
        .transaction(caller(), Lane::Entities, move |unit| {
            if !withhold_through_bound {
                unit.create(Entity::Config(orch_core::store::ConfigEntry {
                    key: "preapproval".into(),
                    value: "true".into(),
                }))?;
            }
            for (task_id, agent_id) in [(TASK, "original"), ("tsk_packet_b_other", "other")] {
                let mut task = orch_core::test_support::make_task();
                task.id = task_id.into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.workspace_mode = Some(if withhold_through_bound {
                    orch_domain::WorkspaceMode::Shared
                } else {
                    orch_domain::WorkspaceMode::Worktree
                });
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = agent_id.into();
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                agent.config.approval_policy = Some(ApprovalPolicy::Auto);
                // Both commands have an independent watchdog. The normal
                // exit's disposable sleep helper stays in its process group.
                agent.config.command = Some(if task_id != TASK {
                    "printf independent".into()
                } else if withhold_through_bound && !post_marker {
                    r#"printf ready > "$HOME/agent-ready"; exec /bin/sleep 30"#.into()
                } else {
                    format!(
                        r#"printf ready > "$HOME/agent-ready"
for i in $(/usr/bin/seq 1 500); do
    if [ -f "$HOME/exit" ]; then {exit}; fi
    /bin/sleep 0.05
done
exit 71"#
                    )
                });
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            let ClaimOutcome::Granted(probe) = unit.claim_lease(
                &NewLease {
                    task: "probe".into(),
                    agent: "probe".into(),
                    run: "probe".into(),
                },
                0,
            )?
            else {
                panic!("lineage probe was refused");
            };
            unit.release_lease(&probe.task, &probe.lineage, probe.epoch)?;
            Ok(probe.lineage)
        })
        .await
        .unwrap();
    let return_bound = if withhold_through_bound {
        Duration::from_millis(350)
    } else {
        Duration::from_secs(5)
    };
    let (manager, work, seal) = real_returning(root.path(), Some(return_bound));
    let faults = manager.reap_faults();
    let (holds, mut held) = HoldGate::new();
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let log = rq::Log::default();
    let wire = rq::Wire::new(sql.clone(), Some(commit), log.clone());
    let trace = X5Trace::default();
    let native_spool = ports.spool;
    let spool = rq::SpoolWire::new(native_spool.clone(), log.clone());
    *wire.finish_only.lock().unwrap() = Some(spool.clone());
    let runtime = Runtime::new(
        Dependencies {
            normal: None,
            inbound: None,
            storage: wire.clone(),
            caller: caller(),
            scratch: fixture.scratch.clone(),
            process: manager.clone(),
            factory: Arc::new(factory_for(ports.process, manager.clone(), 2).with_hold_gate(holds)),
            admission: Arc::new(orch_core::process::NoopSpawnAdmission),
            workspace: Arc::new(MergeGate {
                inner: ports.workspace,
                entered: Default::default(),
                release: Default::default(),
                gated: false,
                cleanup_fails: AtomicUsize::new(0),
                cleanups: AtomicUsize::new(0),
                block_admin_removal: None,
                cleanup_errors: Default::default(),
                finish_trace: Some(trace.clone()),
            }),
            config: orch_domain::default_config(),
            templates: ports.templates,
            skills: Arc::new(FakeSkillLoader::new()),
            clock: Arc::new(FixedClock::new()),
            ids: Arc::new(SeqIdGenerator::new()),
            events: Arc::new(crate::events::EventBus::new()),
            drop_completion_workspace: false,
        },
        Arc::new(rq::SpoolHandle(spool.clone())),
        lineage,
    )
    .unwrap();
    let finish_trace = trace.clone();
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
        finish_trace.lock().unwrap().push(X5Event::Finish(event));
    }));
    let held_readback = rq::Hold::new(0);
    let held_submission = rq::Hold::new(0);
    let held_ack_retry = rq::Hold::new(0);
    let scenario = async {
        let mut job = criterion_within(
            "X5 dispatch",
            runtime.dispatch(Dispatch {
                task: TASK.into(),
                agent: "original".into(),
                key: "packet-b-original".into(),
                explicit: false,
            }),
        )
        .await
        .unwrap();
        let child = criterion_within("X5 original held launch", held.recv())
            .await
            .unwrap();
        let control = runtime.cancels.lock().unwrap().get(TASK).unwrap().clone();
        let identity = child.identity.clone();
        let guard = manager.retain_child(&identity).unwrap();
        let proof = guard.completion().unwrap();
        guard.disarm();
        let observed = Arc::new(std::sync::Mutex::new(None));
        let consumed = Arc::new(tokio::sync::Notify::new());
        let record_observation = observed.clone();
        let notify = consumed.clone();
        let observed_proof = proof.clone();
        *control.seams.ordinary_unconfirmed_exit.lock().unwrap() =
            Some(Box::new(move |lease, identity, advisory| {
                *record_observation.lock().unwrap() = Some((
                    lease.clone(),
                    identity.clone(),
                    observed_proof.state(),
                    advisory,
                ));
                notify.notify_one();
            }));
        let advisory_stop = post_marker.then(|| {
            let (send, receive) = oneshot::channel();
            *control.seams.advisory_stop.lock().unwrap() = Some(send);
            let (trigger, barrier) = oneshot::channel();
            *control.seams.after_advisory.lock().unwrap() = Some(barrier);
            (trigger, receive)
        });
        let mock_observation = matches!(fault, OriginalExitFault::MockAdvisory).then(|| {
            let (send, receive) = oneshot::channel();
            *control.seams.ordinary_stream_failure.lock().unwrap() = Some(receive);
            send
        });
        child.proceed();
        appeared(&root.path().join("agent-ready")).await;
        let view = sql.read(caller()).await.unwrap();
        let before_run = view.get(EntityKind::Run, RUN).await.unwrap().unwrap();
        let before_task = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
        let lease = view.read_lease(TASK).await.unwrap().unwrap();
        drop(view);
        assert!(matches!(&before_run.entity, Entity::Run(run) if run.status == RunStatus::Running));
        assert_eq!(proof.identity(), &identity);
        assert_eq!(
            manager.held_advisory_state(&identity).unwrap(),
            ExitState::Pending
        );

        if !withhold_through_bound {
            *wire.before_unknown.lock().unwrap() = Some(held_submission.clone());
            if fail_first_ack {
                spool.ack_fail.store(1, Ordering::SeqCst);
            }
            if succeeded {
                *spool.ack_retry.lock().unwrap() = Some(held_ack_retry.clone());
            }
            wire.script([rq::Act::Unknown {
                fault: CommitFault::CommittedUnknown,
                hold: Some(held_readback.clone()),
            }]);
        }
        match fault {
            OriginalExitFault::Normal | OriginalExitFault::MockAdvisory => {
                faults.pause_settle(SettleStage::BeforeProof)
            }
            OriginalExitFault::InconclusiveWait => faults.inject_inconclusive_wait(),
            OriginalExitFault::DroppedAdvisory => {
                faults.pause_settle(SettleStage::BeforeProof);
                faults.drop_advisory_notifier();
            }
            OriginalExitFault::InjectedEarlyLoss => {
                faults.pause_settle(SettleStage::BeforeProof);
                faults.drop_advisory_notifier_before_proof();
            }
        }
        if withhold_through_bound && !post_marker {
            assert!(runtime.cancel(TASK).await);
        } else {
            std::fs::write(root.path().join("exit"), b"exit").unwrap();
        }
        criterion_within("X5 B1 reaper barrier", async {
            loop {
                let reached = match fault {
                    OriginalExitFault::InconclusiveWait => faults.inconclusive_wait_seen(),
                    OriginalExitFault::Normal
                    | OriginalExitFault::MockAdvisory
                    | OriginalExitFault::DroppedAdvisory
                    | OriginalExitFault::InjectedEarlyLoss => {
                        faults.settle_paused_at() == Some(SettleStage::BeforeProof)
                    }
                };
                if reached {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;

        if matches!(fault, OriginalExitFault::InconclusiveWait) {
            assert_eq!(
                manager.held_advisory_state(&identity).unwrap(),
                ExitState::Published(Default::default()),
            );
        } else {
            // The definitive reaper may already have removed the manager's
            // registry entry. The saved proof still identifies the original.
            if let Ok(advisory) = manager.held_advisory_state(&identity) {
                assert_eq!(advisory, ExitState::Pending);
            }
        }
        if let Some(mock) = mock_observation {
            mock.send(orch_core::adapter::AdapterError::unconfirmed_exit(
                "synthetic missing observation",
            ))
            .unwrap();
            criterion_within(
                "X5 mocked advisory entered real caller",
                consumed.notified(),
            )
            .await;
        }
        assert_eq!(proof.state(), ReapState::Pending);
        let view = sql.read(caller()).await.unwrap();
        assert_eq!(
            view.get(EntityKind::Run, RUN).await.unwrap(),
            Some(before_run.clone())
        );
        assert_eq!(
            view.get(EntityKind::Task, TASK).await.unwrap(),
            Some(before_task.clone())
        );
        assert_eq!(view.read_lease(TASK).await.unwrap(), Some(lease.clone()));
        drop(view);
        assert_eq!(
            wire.submissions.load(Ordering::SeqCst),
            0,
            "finish before original proof"
        );
        assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        assert_eq!(wire.callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(spool.persists.load(Ordering::SeqCst), 0);
        eprintln!(
            "X5 B1 {fault:?} original={identity:?} submissions=0 lease={}",
            lease.epoch
        );

        if withhold_through_bound {
            if let Some(stop) = after_consumed {
                criterion_within(
                    "C2a-1 caller consumed the real advisory",
                    consumed.notified(),
                )
                .await;
                let (observed_lease, observed_child, observed_proof, advisory) =
                    observed.lock().unwrap().clone().unwrap();
                assert_eq!(
                    (observed_lease, observed_child, observed_proof),
                    (lease.clone(), identity.clone(), ReapState::Pending)
                );
                assert_eq!(proof.state(), ReapState::Pending);
                let observation = match fault {
                    OriginalExitFault::InconclusiveWait => {
                        assert_eq!(advisory, Some(ExitOutcome::default()));
                        assert!(faults.advisory_dropped_before_proof().is_empty());
                        "published empty"
                    }
                    OriginalExitFault::InjectedEarlyLoss => {
                        // The manager unregisters the reaped child before entering settle.
                        // Its exact-child loss record is written only after dropping the
                        // notifier, and the real caller is parked after consuming the marker.
                        assert_eq!(
                            faults.advisory_dropped_before_proof().as_slice(),
                            std::slice::from_ref(&identity)
                        );
                        assert_eq!(faults.settle_paused_at(), Some(SettleStage::BeforeProof));
                        assert_eq!(advisory, None);
                        assert_eq!(
                            faults.unproved().as_slice(),
                            std::slice::from_ref(&identity)
                        );
                        "injected lost notifier"
                    }
                    _ => unreachable!("post-marker tests require a distinct advisory fault"),
                };
                assert!(matches!(job.response.try_recv(), Err(TryRecvError::Empty)));
                eprintln!(
                    "C2a-1 consumed {observation} original={identity:?} exact lease={lease:?} proof=pending"
                );
                if stop == AdvisoryStop::Cancel {
                    assert!(runtime.cancel(TASK).await);
                }
                // Only after consuming the marker can this test expire a
                // caller timer. The real select still chooses the branch.
                let (trigger, triggered) = advisory_stop.unwrap();
                trigger.send(stop).unwrap();
                let actual = criterion_within("C2a-1 trigger after consumed advisory", triggered)
                    .await
                    .unwrap();
                assert_eq!(actual, stop);
                eprintln!("C2a-1 post-marker {actual:?} original={identity:?}");
            }
            let result = criterion_within("C2a-1 bounded caller return", job.wait())
                .await
                .unwrap();
            let Err(Error::Reap { cleanup, .. }) = result.as_ref() else {
                panic!("bounded return lost the original capability: {result:?}");
            };
            let unresolved = ReapUnresolved::of(cleanup).unwrap();
            assert_eq!(unresolved.identity, identity);
            assert_eq!(unresolved.state, ReapState::Pending);
            assert_eq!(unresolved.completion().identity(), &identity);
            if matches!(fault, OriginalExitFault::InconclusiveWait) {
                assert!(manager.unresolved_reaps().contains(&identity));
            }
            // A real unrelated claim can enter while the original worker's native
            // reaper still owns the proof. Do not feed that claim into X5 counts.
            let admission =
                criterion_within("C2a-1 unrelated claim admission", runtime.admit_claim())
                    .await
                    .unwrap();
            let unrelated = criterion_within(
                "C2a-1 independent claim write",
                sql.transaction(caller(), Lane::Claims, |unit| {
                    unit.claim_lease(
                        &NewLease {
                            task: "tsk_packet_b_other".into(),
                            agent: "other".into(),
                            run: "unrelated".into(),
                        },
                        0,
                    )
                }),
            )
            .await
            .unwrap();
            assert!(matches!(unrelated, ClaimOutcome::Granted(_)));
            drop(admission);
            assert_eq!(proof.state(), ReapState::Pending);
            assert_eq!(wire.submissions.load(Ordering::SeqCst), 0);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            assert_eq!(wire.callbacks.load(Ordering::SeqCst), 0);
            assert_eq!(spool.persists.load(Ordering::SeqCst), 0);
            let view = sql.read(caller()).await.unwrap();
            assert_eq!(
                view.get(EntityKind::Run, RUN).await.unwrap().as_ref(),
                Some(&before_run)
            );
            assert_eq!(
                view.get(EntityKind::Task, TASK).await.unwrap().as_ref(),
                Some(&before_task)
            );
            assert_eq!(view.read_lease(TASK).await.unwrap().as_ref(), Some(&lease));
            drop(view);
            faults.resume_reap();
            let outcome = criterion_within(
                "C2a-1 proof on the returned capability",
                unresolved.prove_within(Duration::from_secs(5)),
            )
            .await
            .unwrap();
            if post_marker {
                assert_eq!(outcome, expected_exit);
            }
            assert_eq!(proof.state(), ReapState::Reaped(outcome));
            let view = sql.read(caller()).await.unwrap();
            assert_eq!(
                view.get(EntityKind::Run, RUN).await.unwrap(),
                Some(before_run)
            );
            assert_eq!(
                view.get(EntityKind::Task, TASK).await.unwrap(),
                Some(before_task)
            );
            assert_eq!(view.read_lease(TASK).await.unwrap(), Some(lease));
            assert_eq!(wire.submissions.load(Ordering::SeqCst), 0);
            eprintln!(
                "C2a-1 {fault:?} typed bounded return, independent claim, original proof={outcome:?}, initial lease retained"
            );
        } else {
            assert!(matches!(job.response.try_recv(), Err(TryRecvError::Empty)));
            faults.resume_reap();
            criterion_within("X5 B4 pre-commit submission", async {
                tokio::select! {
                    _ = held_submission.entered.notified() => {}
                    answer = &mut job.response => panic!("original proof reached no finish submission: {answer:?}"),
                }
            }).await;
            assert_eq!(
                proof.state(),
                ReapState::Reaped(expected_exit),
                "B4 same original"
            );
            assert_eq!(wire.submissions.load(Ordering::SeqCst), 1);
            assert_eq!(wire.callbacks.load(Ordering::SeqCst), 0);
            assert_eq!(spool.persists.load(Ordering::SeqCst), 1);
            assert_eq!(spool.ack_calls.load(Ordering::SeqCst), 0);
            let record = spool.last_persist.lock().unwrap().clone().unwrap();
            assert_eq!(record.project, caller().project);
            assert_eq!(record.task, lease.task);
            assert_eq!(record.agent, lease.agent);
            assert_eq!(record.run, lease.run);
            assert_eq!(record.lineage, lease.lineage);
            assert_eq!(record.epoch, lease.epoch);
            assert!(
                native_spool
                    .select_exact(record.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            let mut expected = vec![
                X5Event::Finish(FinishEvent::Published(record.clone())),
                X5Event::Submitted(record.clone()),
            ];
            trace
                .lock()
                .unwrap()
                .push(X5Event::Submitted(record.clone()));
            assert_eq!(*trace.lock().unwrap(), expected, "X5 B3 → B4");
            let view = sql.read(caller()).await.unwrap();
            // A successful worktree completion warns on the run before Git.
            let mut expected_run = before_run;
            if succeeded {
                let Entity::Task(task) = &before_task.entity else {
                    unreachable!()
                };
                let branch = task.proof.as_ref().unwrap().branch.as_deref().unwrap();
                let Entity::Run(run) = &mut expected_run.entity else {
                    unreachable!()
                };
                run.error =
                    Some(crate::orchestrator::lifecycle_v2::completion::merge_warning(branch));
                expected_run.revision = expected_run.revision.next().unwrap();
            }
            assert_eq!(
                view.get(EntityKind::Run, RUN).await.unwrap(),
                Some(expected_run)
            );
            assert_eq!(view.read_lease(TASK).await.unwrap(), Some(lease.clone()));
            drop(view);
            eprintln!(
                "X5 B4 {fault:?} proof={expected_exit:?} typed unconfirmed={} submissions=1 callbacks=0 lease held",
                observed.lock().unwrap().is_some()
            );
            held_submission.release.notify_one();
            criterion_within(
                "X5 B5 committed unknown reaches readback",
                held_readback.entered.notified(),
            )
            .await;
            assert!(
                matches!(proof.state(), ReapState::Reaped(_)),
                "finish before original proof"
            );
            assert_eq!(wire.submissions.load(Ordering::SeqCst), 1);
            assert_eq!(wire.callbacks.load(Ordering::SeqCst), 1);
            assert_eq!(spool.persists.load(Ordering::SeqCst), 1);
            assert_eq!(spool.ack_calls.load(Ordering::SeqCst), 0);
            assert!(
                matches!(job.response.try_recv(), Err(TryRecvError::Empty)),
                "settled before committed readback"
            );
            let view = sql.read(caller()).await.unwrap();
            let terminal = view.get(EntityKind::Run, RUN).await.unwrap().unwrap();
            let Entity::Run(run) = &terminal.entity else {
                unreachable!()
            };

            assert_eq!(
                run.status,
                if succeeded {
                    RunStatus::Succeeded
                } else {
                    RunStatus::Failed
                },
                "X5 terminal status for {fault:?} / {expected_exit:?}"
            );
            let (error, kind) = match (code, signal) {
                (Some(0), None) => (None, None),
                (Some(7), None) => (
                    Some("Shell command exited with code 7"),
                    Some(orch_domain::AdapterErrorKind::ProcessCrash),
                ),
                (None, Some(15)) => (
                    Some("Shell command terminated by signal SIGTERM"),
                    Some(orch_domain::AdapterErrorKind::Unknown),
                ),
                (None, Some(64)) => (
                    Some("Shell command terminated by signal unknown"),
                    Some(orch_domain::AdapterErrorKind::Unknown),
                ),
                _ => unreachable!(),
            };
            assert_eq!(
                run.error.as_deref(),
                error,
                "X5 definitive error for {fault:?} / {expected_exit:?}"
            );
            assert_eq!(run.error_kind, kind);
            let retry = view.read_retry(TASK).await.unwrap();
            assert_eq!(retry.is_none(), succeeded);
            let task = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
            assert!(task.revision.get() > before_task.revision.get());
            let Entity::Task(stored_task) = &task.entity else {
                unreachable!()
            };
            let branch = stored_task
                .proof
                .as_ref()
                .and_then(|proof| proof.branch.clone());
            if succeeded {
                assert!(
                    matches!(&task.entity, Entity::Task(task) if task.status == TaskStatus::Done)
                );
            }
            assert_eq!(view.read_lease(TASK).await.unwrap(), None);
            let workspace = root.path().join(".orchestry/workspaces").join(TASK);
            assert!(workspace.is_dir());
            let intents = view.read_pending_intents(0, 100).await.unwrap();
            let intent = intents.into_iter().find(|intent| {
                matches!(&intent.payload, orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == TASK)
            });
            assert_eq!(intent.is_some(), succeeded, "X5 durable removal custody");
            if let Some(intent) = &intent {
                assert_eq!(intent.done_at, None);
                *wire.completion_trace.lock().unwrap() = Some((trace.clone(), intent.clone()));
            }
            assert_eq!(record.policy.remove_workspace, succeeded);
            assert!(
                native_spool
                    .select_exact(record.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(runtime.finish.holds_unconfirmed_finish(&record).await);
            assert!(!runtime.continuations.disposals.contains_task(TASK));
            drop(view);
            trace
                .lock()
                .unwrap()
                .push(X5Event::Committed(record.clone()));
            expected.push(X5Event::Committed(record.clone()));
            assert_eq!(*trace.lock().unwrap(), expected, "X5 B5 while B6 is held");
            *held_readback.readback_trace.lock().unwrap() = Some((trace.clone(), record.clone()));
            eprintln!(
                "X5 B5 {fault:?} durable={:?} retry={retry:?} exact intent={intent:?} callbacks=1 delivery=0 ack=0",
                run.status
            );
            held_readback.release.notify_one();
            expected.extend([
                X5Event::Readback(record.clone()),
                X5Event::Finish(FinishEvent::SettlementConsumed(record.clone())),
            ]);
            if fail_first_ack {
                let intent = intent.as_ref().unwrap();
                criterion_within(
                    "X5 exact ack retry after failed ack",
                    held_ack_retry.entered.notified(),
                )
                .await;
                assert_eq!(spool.ack_calls.load(Ordering::SeqCst), 2);
                assert_eq!(spool.ack_ok.load(Ordering::SeqCst), 0);
                assert!(workspace.is_dir());
                assert_eq!(
                    runtime.finish.workspace_intent(RUN).await.as_ref(),
                    Some(intent)
                );
                assert!(runtime.continuations.disposals.holds(&lease, intent));
                assert_eq!(wire.submissions.load(Ordering::SeqCst), 1);
                assert_eq!(wire.callbacks.load(Ordering::SeqCst), 1);
                assert!(matches!(job.response.try_recv(), Err(TryRecvError::Empty)));
                assert!(
                    native_spool
                        .select_exact(record.clone())
                        .await
                        .unwrap()
                        .is_some()
                );
                let view = sql.read(caller()).await.unwrap();
                assert_eq!(
                    view.read_intent(intent.id).await.unwrap().as_ref(),
                    Some(intent)
                );
                let failure = FinishFailure::Spool(
                    crate::container::finish_spool::port::SpoolError::Unavailable,
                );
                expected.extend([
                    X5Event::Finish(FinishEvent::Ack(record.clone(), Err(failure))),
                    X5Event::Finish(FinishEvent::CoordinatorReturn(record.clone(), Err(failure))),
                    X5Event::Finish(FinishEvent::AckRetry(record.clone(), intent.id)),
                ]);
                assert_eq!(
                    *trace.lock().unwrap(),
                    expected,
                    "X5 exact ack retry before release"
                );
                eprintln!(
                    "X5 B11 first ack failed, retry held, exact intent={} retained, workspace present",
                    intent.id
                );
                held_ack_retry.release.notify_one();
            } else if succeeded {
                let intent = intent.as_ref().unwrap();
                criterion_within("X5 first exact ack held", held_ack_retry.entered.notified())
                    .await;
                assert_eq!(*trace.lock().unwrap(), expected, "X5 B7 before initial ack");
                assert_eq!(spool.ack_calls.load(Ordering::SeqCst), 1);
                assert_eq!(spool.ack_ok.load(Ordering::SeqCst), 0);
                assert!(workspace.is_dir());
                assert!(
                    native_spool
                        .select_exact(record.clone())
                        .await
                        .unwrap()
                        .is_some()
                );
                assert_eq!(
                    runtime.finish.workspace_intent(RUN).await.as_ref(),
                    Some(intent)
                );
                assert!(!runtime.continuations.disposals.contains_task(TASK));
                assert!(matches!(job.response.try_recv(), Err(TryRecvError::Empty)));
                held_ack_retry.release.notify_one();
            }
            let result = criterion_within("X5 settlement after committed evidence", job.wait())
                .await
                .unwrap();
            assert!(
                matches!(
                    result.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{result:?}"
            );
            assert_eq!(*held_readback.answers.lock().unwrap(), vec![true]);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            // A successful worktree run writes the intent completion after
            // the exact spool ack. It has no second terminal callback.
            let entity_writes = 1 + usize::from(succeeded);
            assert_eq!(wire.submissions.load(Ordering::SeqCst), entity_writes);
            assert_eq!(wire.callbacks.load(Ordering::SeqCst), entity_writes);
            assert_eq!(
                spool.ack_calls.load(Ordering::SeqCst),
                1 + usize::from(fail_first_ack)
            );
            assert_eq!(spool.ack_ok.load(Ordering::SeqCst), 1);
            expected.push(X5Event::Finish(FinishEvent::Ack(record.clone(), Ok(()))));
            expected.push(X5Event::Finish(if fail_first_ack {
                FinishEvent::AckRetryReturned(record.clone(), intent.as_ref().unwrap().id)
            } else {
                FinishEvent::CoordinatorReturn(record.clone(), Ok(Disposition::Committed))
            }));
            assert_eq!(workspace.exists(), !succeeded);
            assert!(runtime.finish.workspace_intent(RUN).await.is_none());
            assert!(!runtime.continuations.disposals.contains_task(TASK));
            assert_eq!(std::fs::read(&canary).unwrap(), b"retained");
            if let Some(intent) = intent {
                let view = sql.read(caller()).await.unwrap();
                let finished = view.read_intent(intent.id).await.unwrap().unwrap();
                assert_eq!(finished.payload, intent.payload);
                assert!(finished.done_at.is_some());
                expected.extend([
                    X5Event::Cleanup {
                        task: lease.task.clone(),
                        branch,
                    },
                    X5Event::Completed(finished),
                    X5Event::Finish(FinishEvent::Forgot(lease.run.clone(), intent.id)),
                ]);
            }
            assert!(native_spool.select_exact(record).await.unwrap().is_none());
            let view = sql.read(caller()).await.unwrap();
            assert_eq!(
                view.get(EntityKind::Run, RUN).await.unwrap(),
                Some(terminal)
            );
            assert_eq!(view.read_lease(TASK).await.unwrap(), None);
            assert_eq!(view.get(EntityKind::Task, TASK).await.unwrap(), Some(task));
            drop(view);
            if succeeded {
                let duplicate = criterion_within(
                    "X5 duplicate offer after retirement",
                    runtime.dispatch(Dispatch {
                        task: TASK.into(),
                        agent: "original".into(),
                        key: "packet-b-original".into(),
                        explicit: false,
                    }),
                )
                .await
                .unwrap();
                assert!(matches!(
                    criterion_within("X5 retired offer response", duplicate.wait())
                        .await
                        .unwrap()
                        .as_ref(),
                    Ok(Outcome::Replay(Some(run))) if run == RUN
                ));
                assert_eq!(wire.submissions.load(Ordering::SeqCst), entity_writes);
                assert_eq!(spool.ack_ok.load(Ordering::SeqCst), 1);
            }
            assert_eq!(
                observed.lock().unwrap().is_some(),
                !matches!(fault, OriginalExitFault::Normal),
            );
            if matches!(fault, OriginalExitFault::DroppedAdvisory) {
                let (observed_lease, observed_identity, observed_proof, advisory) =
                    observed.lock().unwrap().clone().unwrap();
                assert_eq!(observed_lease, lease);
                assert_eq!(observed_identity, identity);
                assert_eq!(observed_proof, ReapState::Reaped(expected_exit));
                assert_eq!(advisory, None);
                eprintln!(
                    "X5 native proof-before-drop {identity:?} proof={observed_proof:?} registry advisory={advisory:?}"
                );
            }
            let order = log.lock().unwrap();
            if succeeded {
                let last_ack = order.iter().rposition(|entry| *entry == "ack").unwrap();
                let completion = order.iter().rposition(|entry| *entry == "write").unwrap();
                assert!(last_ack < completion);
            }
            assert_eq!(
                *trace.lock().unwrap(),
                expected,
                "X5 ordered finish and disposal trace"
            );
            eprintln!("X5 G2 {fault:?} child={identity:?} trace={expected:?}");
            eprintln!(
                "X5 FINAL {fault:?} finish callbacks=1 completion callbacks={} one job response, exact ack=1, call order={order:?}",
                usize::from(succeeded),
            );
        }
    };
    let outcome = AssertUnwindSafe(scenario).catch_unwind().await;
    faults.resume_reap();
    held_submission.release.notify_one();
    held_ack_retry.release.notify_one();
    held_readback.release.notify_one();
    drop(held);
    let report = criterion_within("join X5 runtime", runtime.shutdown()).await;
    let native_is_idle = work.is_idle() && faults.unproved().is_empty();
    if outcome.is_ok() && !withhold_through_bound && succeeded {
        let database = criterion_within(
            "close X5 SQLite for durable readback",
            orch_infra::sqlite::test_support::OfflineDatabase::close(sql.as_ref().clone()),
        )
        .await
        .unwrap();
        let rows = criterion_within(
            "read X5 offline landing state",
            tokio::task::spawn_blocking(move || database.rows()),
        )
        .await
        .unwrap()
        .unwrap();
        let task = rows.tables()["tasks"]
            .iter()
            .find(|row| row.contains(&format!("Text({TASK:?})")))
            .expect("exact terminal task");
        assert!(
            task.contains(r#"Text("skipped")"#),
            "X5 SQLite landing state"
        );
        eprintln!("X5 SQLite terminal task {TASK} landing_state=skipped");
    } else {
        criterion_within("close X5 SQLite", sql.close())
            .await
            .unwrap();
    }
    drop(seal);
    if let Err(failure) = outcome {
        eprintln!(
            "X5 teardown after forced failure: joined runtime, closed SQLite, native seal completed"
        );
        std::panic::resume_unwind(failure);
    }
    assert_eq!(report.failed, 0, "{report:?}");
    assert!(native_is_idle);
}

pub(in crate::orchestrator::lifecycle_v2::coordinator) use orch_infra::process::held::OriginalCompletion as OriginalProof;
pub(super) use orch_infra::{
    blob::BlobHash,
    data_dir::spool::finish_file_name,
    process::held::{Completion as Proof, SettleStage},
};

#[tokio::test]
async fn original_exit_during_admitted_live_renewal_finishes_once() {
    exit_during_admitted_live_renewal(false).await;
}

#[tokio::test]
async fn original_exit_during_live_renewal_cannot_finish_a_replaced_lease() {
    exit_during_admitted_live_renewal(true).await;
}

async fn exit_during_admitted_live_renewal(replace: bool) {
    use crate::container::held_launch::HoldGate;
    use crate::orchestrator::lifecycle_v2::assembly::typed::{Failure, Finish, Settled, Store};
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let clock = Arc::new(FixedClock::new());
    let engine_clock = clock.clone();
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        deps.clock = engine_clock;
        spool
    }));
    let (owner, _) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let mut reap_faults = None;
    let scenario = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let control = child.control.await.unwrap();
        let (notify, mut events) = tokio::sync::mpsc::unbounded_channel();
        *control.seams.supervision_events.lock().unwrap() = Some(notify);
        let (first_tick, at_first_tick) = oneshot::channel();
        let (first_go, first_wait) = oneshot::channel();
        *control.seams.before_live_renewal.lock().unwrap() = Some((first_tick, first_wait));

        let launch = held.recv().await.unwrap();
        let signals = launch.reap_faults();
        reap_faults = Some(signals.clone());
        launch.proceed();
        let (lease, proof) = child.proof.await.unwrap();
        let proof = proof.unwrap();
        marker(root, "original.ready", b"ready").await;
        at_first_tick.await.unwrap();

        let (second_tick, at_second_tick) = oneshot::channel();
        let (second_go, second_wait) = oneshot::channel();
        *control.seams.before_live_renewal.lock().unwrap() = Some((second_tick, second_wait));
        let wake = clock.advance_ms(300_000);
        first_go.send(()).unwrap();
        at_second_tick.await.unwrap();

        let storage = owner.storage.as_ref();
        let view = storage.read(caller()).await.unwrap();
        let renewed = view.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
        assert!(lease.expires_at < wake);
        assert_eq!(
            renewed.expires_at,
            wake + orch_core::store::leases::LEASE_MS
        );
        assert!(start::same_lease(&lease, &renewed));
        drop(view);
        let before = running_footprint(storage, &lease, &proof).await;
        let restart_rows = || {
            storage.transaction(caller(), Lane::Entities, |unit| {
                Ok((
                    unit.get_restart_session()?,
                    unit.get_restart_binding(ORIGINAL_TASK)?,
                ))
            })
        };
        let (session, binding) = restart_rows().await.unwrap();
        let session = session.unwrap();
        let binding = binding.unwrap();
        assert_eq!(binding.lease, renewed);
        assert_eq!(binding.session, session.sequence);
        let pid = proof.identity().pid;
        assert_eq!(
            orch_infra::clock::observe_local_process(pid).unwrap(),
            binding.evidence
        );

        let replacement = if replace {
            let old = renewed.clone();
            let new = storage
                .transaction(caller(), Lane::Claims, move |unit| {
                    unit.release_lease(&old.task, &old.lineage, old.epoch)?;
                    let ClaimOutcome::Granted(new) = unit.claim_lease(
                        &NewLease {
                            task: old.task,
                            agent: old.agent,
                            run: "replacement-run".into(),
                        },
                        wake,
                    )?
                    else {
                        panic!("replacement claim refused");
                    };
                    Ok(new)
                })
                .await
                .unwrap();
            assert!(new.epoch > renewed.epoch);
            Some(new)
        } else {
            None
        };
        let restart_before = restart_rows().await.unwrap();
        let (at_writer, release_writer) = control.seams.renewal.hold_writer();
        second_go.send(()).unwrap();
        at_writer.await.unwrap();
        assert_eq!(proof.state(), Proof::Pending);
        // The original exits inside the writer callback, but its definitive
        // proof is withheld until the coordinator has received the refusal.
        signals.pause_settle(SettleStage::BeforeProof);
        drop(child.trigger);
        std::fs::write(root.join("original.exit"), []).unwrap();
        while signals.settle_paused_at() != Some(SettleStage::BeforeProof) {
            tokio::task::yield_now().await;
        }
        assert_ne!(
            orch_infra::clock::observe_local_process(pid).ok().as_ref(),
            Some(&binding.evidence)
        );
        release_writer.send(()).unwrap();

        let result = job.wait();
        tokio::pin!(result);
        loop {
            tokio::select! {
                observed = events.recv() => match observed.expect("supervision event") {
                    SupervisionEvent::AwaitingOriginalExit(_) => break,
                    SupervisionEvent::LiveTerminal(_) => panic!("renewal refusal was terminal before exit proof"),
                    _ => {}
                },
                ended = &mut result => panic!("settled before original exit proof: {:?}", ended.unwrap().typed()),
            }
        }
        assert_eq!(proof.state(), Proof::Pending);
        assert_eq!(signals.signals_sent(), 0);
        assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        signals.resume_reap();
        assert_eq!(
            proof.wait_within(HANG_GUARD).await,
            Proof::Reaped(orch_core::process::ExitOutcome {
                code: Some(0),
                signal: None,
            })
        );

        let result = result.await.unwrap();
        let witness = control.seams.renewal.snapshot();
        assert_eq!((witness.attempts, witness.entered), (2, 2));
        let [refusal] = witness.refusals.as_slice() else {
            panic!("expected only the second live renewal to refuse: {witness:?}");
        };
        assert_eq!(refusal.cause, Cause::OtherStore);
        assert!(refusal.callback_entered);
        assert_eq!(refusal.lease, lease);
        assert_eq!(refusal.evidence, binding.evidence);
        assert_eq!(signals.signals_sent(), 0);
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(view.read_lease(ORIGINAL_TASK).await.unwrap(), replacement);
        let run = view.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        if replace {
            assert_eq!(result.typed(), Settled::Failed(Failure::Store(Store::StaleEpoch)));
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            let task = view.get(EntityKind::Task, ORIGINAL_TASK).await.unwrap().unwrap();
            assert_eq!((run, task), before);
            drop(view);
            assert_eq!(restart_rows().await.unwrap(), restart_before);
        } else {
            assert_eq!(result.typed(), Settled::Finished(Finish::Committed));
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            assert!(matches!(run.entity, Entity::Run(row) if row.status == RunStatus::Succeeded));
        }
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, scenario).await;
    if let Some(reap_faults) = reap_faults {
        reap_faults.resume_reap();
    }
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    outcome
        .expect("admitted renewal scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

pub(crate) async fn held_durable_eof(
    capture_error: Option<&'static str>,
    prepare: impl FnOnce(&mut crate::container::assembly::Inactive),
) -> (
    tempfile::TempDir,
    crate::container::assembly::Inactive,
    crate::orchestrator::lifecycle_v2::assembly::Job,
    std::sync::mpsc::Sender<()>,
) {
    use tokio::time::timeout;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let (mut owner, _) = fixture.build(None).await;
    prepare(&mut owner);
    let storage = &owner.storage;
    let lifecycle = &owner.lifecycle;
    seed_bound_children(storage.as_ref()).await;
    if let Some(message) = capture_error {
        fixture
            .probe
            .controls
            .lock()
            .expect("install capture fault")
            .insert(
                ORIGINAL_TASK.into(),
                Box::new(move |control| {
                    *control
                        .seams
                        .criterion_capture_error
                        .lock()
                        .expect("inject capture refusal") =
                        Some(StoreError::Backend(orch_core::Error::other(message)));
                }),
            );
    }
    let finish = at_bound_runtime(lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            assert!(send.send(runtime.finish.clone()).is_ok());
        })
    })
    .await;
    let (committed, held) = oneshot::channel();
    let (resume, release) = std::sync::mpsc::channel();
    let committed = std::sync::Mutex::new(Some(committed));
    *finish.finish_observer.lock().expect("observe finish") = Some(Box::new(move |event| {
        if let FinishEvent::SettlementConsumed(record) = event
            && let Some(committed) = committed.lock().expect("finish probe").take()
        {
            committed
                .send((
                    record.run,
                    record.last_event_number.expect("EOF has numbered output"),
                ))
                .expect("report committed finish");
            release.recv_timeout(HANG_GUARD).expect("resume finish");
        }
    }));

    let job = lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("start synthetic child");
    marker(fixture.root.path(), "original.ready", b"ready").await;
    std::fs::write(fixture.root.path().join("original.exit"), []).expect("let child reach EOF");
    let (run, high) = timeout(HANG_GUARD, held)
        .await
        .expect("finish reaches its committed step")
        .expect("finish remains held before acknowledgement");
    let view = storage.read(caller()).await.expect("read durable output");
    let rows = view.read_events(&run, 0, 100).await.expect("stored rows");
    assert_eq!(
        rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        (1..=high).collect::<Vec<_>>()
    );
    assert!(
        rows.iter()
            .any(|row| row.event.data.to_string().contains("finished"))
    );
    assert!(
        view.read_event_gaps(&run)
            .await
            .expect("stored gaps")
            .is_empty()
    );
    drop(view);
    assert!(
        lifecycle
            .runtime()
            .retained_runs()
            .iter()
            .any(|(lease, _)| lease.run == run)
    );
    let BoundFixture { root, data, .. } = fixture;
    drop(data);
    (root, owner, job, resume)
}

pub(super) struct BoundFixture {
    pub(super) root: tempfile::TempDir,
    data: Arc<orch_infra::data_dir::DataDir>,
    holder: orch_infra::data_dir::Holder,
    pub(super) probe: Arc<BoundProbe>,
}

impl BoundFixture {
    pub(super) fn new() -> Self {
        use orch_infra::data_dir::{DataDir, Holder, LockKind};
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        std::fs::write(
            root.path().join(".orchestry/config.yml"),
            "scheduling:\n  max_concurrent_agents: 2\n",
        )
        .unwrap();
        let bash = root.path().join("bash");
        std::fs::write(&bash, b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").unwrap();
        std::fs::set_permissions(&bash, std::fs::Permissions::from_mode(0o700)).unwrap();

        crate::container::held_image::place(&root.path().join("held-image"));
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic".into(),
        };
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder).unwrap());
        Self {
            root,
            data,
            holder,
            probe: Arc::new(BoundProbe::default()),
        }
    }

    pub(super) fn init_git(&self) {
        for args in [
            &["init", "-b", "main"][..],
            &["config", "--local", "user.name", "Synthetic"][..],
            &[
                "config",
                "--local",
                "user.email",
                "synthetic@example.invalid",
            ][..],
            &["commit", "--allow-empty", "-m", "base"][..],
        ] {
            git(self.root.path(), args);
        }
    }

    pub(super) async fn build(
        &self,
        gate: Option<Arc<crate::container::held_launch::HoldGate>>,
    ) -> (
        crate::container::assembly::Inactive,
        crate::container::assembly::CommitControl,
    ) {
        self.build_with_elapsed(gate, crate::container::assembly::ElapsedSeam::default())
            .await
    }

    pub(super) async fn build_with_elapsed(
        &self,
        gate: Option<Arc<crate::container::held_launch::HoldGate>>,
        elapsed: crate::container::assembly::ElapsedSeam,
    ) -> (
        crate::container::assembly::Inactive,
        crate::container::assembly::CommitControl,
    ) {
        let (send, faults) = std::sync::mpsc::channel();
        let owner = self.build_with_fault_sender(gate, elapsed, send).await;
        (owner, faults.try_recv().unwrap())
    }

    pub(super) async fn build_with_fault_sender(
        &self,
        gate: Option<Arc<crate::container::held_launch::HoldGate>>,
        elapsed: crate::container::assembly::ElapsedSeam,
        send: std::sync::mpsc::Sender<crate::container::assembly::CommitControl>,
    ) -> crate::container::assembly::Inactive {
        use crate::container::assembly::{TestSeam, build_with_seam};

        let root = self.root.path();
        let path = std::env::join_paths([root, std::path::Path::new("/usr/bin")]).unwrap();
        let environment = orch_infra::process::EnvSnapshot {
            base: vec![
                ("HOME".into(), root.as_os_str().into()),
                ("PATH".into(), path),
                ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
            ],
            forced: Vec::new(),
        };
        BOUND_TEST
            .scope(
                self.probe.clone(),
                build_with_seam(
                    root.into(),
                    self.data.clone(),
                    caller(),
                    root.join("held-image"),
                    environment,
                    crate::container::EngineSeams {
                        clock: Arc::new(FixedClock::new()),
                        ids: Arc::new(SeqIdGenerator::new()),
                        global_config_path: Some(root.join("global.yml")),
                        claude_prompt_directory: Some(root.join("claude-prompts")),
                    },
                    elapsed,
                    TestSeam {
                        gate,
                        faults: Some(send),
                    },
                ),
            )
            .await
            .unwrap()
    }

    pub(super) async fn close(self, owner: crate::container::assembly::Inactive) {
        let storage = owner.storage.clone();
        drop(owner);
        storage.close().await.unwrap();
        drop(storage);
        let Self {
            root,
            holder,
            data,
            probe,
        } = self;
        drop(probe);
        drop(data);
        let _reacquired =
            orch_infra::data_dir::DataDir::acquire(&root.path().join("data"), &holder)
                .expect("fixture released all data directory custody");
    }

    pub(super) fn reacquire_for_restart(self) -> Self {
        let Self {
            root,
            data,
            holder,
            probe,
        } = self;
        drop(data);
        let data = Arc::new(
            orch_infra::data_dir::DataDir::acquire(&root.path().join("data"), &holder)
                .expect("a restart needs a newly acquired data-directory lock"),
        );
        Self {
            root,
            data,
            holder,
            probe,
        }
    }
}

/// Read the private fixture's checked content-addressed object independently
/// of the Run snapshot used by the X6 observer.
pub(super) fn read_bound_prompt_blob(root: &Path, hash: &BlobHash) -> Vec<u8> {
    let confined = orch_infra::data_dir::confined::ConfinedDir::open(&root.join("data")).unwrap();
    orch_infra::blob::DiskBlobStore::open(&confined)
        .unwrap()
        .get(hash)
        .unwrap()
}

pub(super) struct BoundPeerDirectory {
    store: orch_infra::storage::remote::FileRemoteStore,
    paths: orch_infra::storage::paths::Paths,
}

impl BoundPeerDirectory {
    pub(in crate::orchestrator::lifecycle_v2::coordinator::tests) async fn publish(
        root: &Path,
        alias: &str,
        worker: &str,
        agent_id: &str,
    ) -> Self {
        use orch_infra::storage::{
            paths::Paths,
            remote::{FileRemoteStore, RemoteAgentDirectory},
        };
        let paths = Paths::new(root);
        // The directory projects a live advertisement only while the
        // synthetic project holds both its owner marker and alias health.
        assert!(
            orch_infra::storage::lock::acquire_lock(&paths.lock_path())
                .await
                .unwrap()
                .acquired
        );
        let store = FileRemoteStore::new(paths.clone());
        let addr = "127.0.0.1:7690";
        store
            .add(orch_domain::RemoteConfig {
                alias: alias.into(),
                addr: addr.into(),
                added_at: "2026-01-01T00:00:00Z".into(),
            })
            .await
            .unwrap();
        let mut agent = orch_core::test_support::make_agent();
        agent.id = agent_id.into();
        store
            .write_status(&orch_domain::RemoteStatus {
                alias: alias.into(),
                addr: addr.into(),
                online: true,
                last_seen: None,
                last_error: None,
                peer_name: Some("worker".into()),
                instance_id: Some(worker.into()),
                os: Some("linux".into()),
                agents: vec![agent],
                peer_version: None,
                link_state: orch_domain::LinkState::Online,
                next_retry_at: None,
                attempts: 0,
            })
            .await
            .unwrap();
        let projected = RemoteAgentDirectory::new(paths.clone())
            .observe()
            .await
            .unwrap();
        assert!(
            matches!(projected.as_slice(), [(agent, Some(instance))] if agent.id == format!("{agent_id}@{alias}")
            && instance == worker && agent.remote.as_ref().is_some_and(|reference| reference.online && reference.alias == alias))
        );
        Self { store, paths }
    }

    pub(super) async fn peer_id(&self) -> String {
        self.store.peer_id().await.unwrap()
    }

    pub(super) async fn close(self) {
        drop(self.store);
        orch_infra::storage::lock::release_lock(&self.paths.lock_path()).await;
    }
}

/// K1/K2 (D9): the task is reassigned while one real worktree run completes.
/// Launches agent and criterion processes, so hosted CI runs these.
mod reassigned_completion {
    use super::*;
    use orch_core::workspace::{LocalWorkspace, MergeResult, TaskWorkspaceManager};
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::AtomicBool;

    const TASK: &str = "tsk_reassigned1";
    const TITLE: &str = "edited while completing";

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Point {
        Never,
        /// Before the finish has begun.
        WhileRunning,
        /// Criteria observed, the workspace check still ahead.
        AfterCriteria,
        /// Between the completion's read and its file-list write.
        DuringFileList,
        /// The merge happened, the finish is not yet written.
        AfterMerge,
    }

    struct Reassignment {
        storage: Arc<dyn Storage>,
        point: Point,
        done: AtomicBool,
    }

    impl Reassignment {
        /// Assigns the task to the second agent, once, at the chosen point.
        async fn at(&self, point: Point) {
            if self.point != point || self.done.swap(true, Ordering::SeqCst) {
                return;
            }
            self.storage
                .transaction(caller(), Lane::Entities, |unit| {
                    let row = unit.get(EntityKind::Task, TASK)?.expect("claimed task");
                    let Entity::Task(mut task) = row.entity else {
                        panic!("expected task");
                    };
                    task.assignee = Some("replacement".into());
                    task.title = TITLE.into();
                    unit.update(Entity::Task(task), row.revision)?;
                    Ok(())
                })
                .await
                .expect("reassign the claimed task");
        }
    }

    /// Sees the write that leaves criterion results on the task.
    struct Observed(Arc<Reassignment>);

    #[async_trait::async_trait]
    impl Storage for Observed {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.0.storage.read(caller).await
        }
        async fn write(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            self.0.storage.write(caller, lane, work).await
        }
        async fn write_daemon_owned(
            &self,
            owner: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            self.0
                .storage
                .write_daemon_owned(owner, lane, work, evidence)
                .await?;
            let row = self
                .0
                .storage
                .read(caller())
                .await?
                .get(EntityKind::Task, TASK)
                .await?;
            if matches!(row, Some(Record { entity: Entity::Task(task), .. })
                if task.review_results.is_some())
            {
                self.0.at(Point::AfterCriteria).await;
            }
            Ok(())
        }
    }

    struct Workspace {
        inner: Arc<dyn TaskWorkspaceManager>,
        reassignment: Arc<Reassignment>,
        merges: AtomicUsize,
        cleanups: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl TaskWorkspaceManager for Workspace {
        async fn prepare_for_task(
            &self,
            task: &Task,
            agent: &Agent,
            config: &OrchestratorConfig,
        ) -> orch_core::Result<LocalWorkspace> {
            self.inner.prepare_for_task(task, agent, config).await
        }
        async fn changed_files_for_task(
            &self,
            task: &str,
            branch: &str,
        ) -> orch_core::Result<Vec<String>> {
            let files = self.inner.changed_files_for_task(task, branch).await?;
            self.reassignment.at(Point::DuringFileList).await;
            Ok(files)
        }
        async fn merge_back_for_task(
            &self,
            task: &str,
            branch: &str,
        ) -> orch_core::Result<MergeResult> {
            self.merges.fetch_add(1, Ordering::SeqCst);
            let merged = self.inner.merge_back_for_task(task, branch).await?;
            self.reassignment.at(Point::AfterMerge).await;
            Ok(merged)
        }
        async fn cleanup_for_task(
            &self,
            task: &str,
            branch: Option<&str>,
        ) -> orch_core::Result<()> {
            self.cleanups.fetch_add(1, Ordering::SeqCst);
            self.inner.cleanup_for_task(task, branch).await
        }
    }

    /// An Auto agent with preapproval on and one passing criterion: the finish
    /// that would be Done and merged without the reassignment.
    async fn complete(point: Point, kind: &str) {
        let case = format!("{point:?}/{kind}");
        let fixture = Fixture::new(kind).await;
        let root = tempfile::tempdir().expect("temporary project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create state directory");
        std::fs::write(root.path().join("base"), b"synthetic").expect("write base file");
        git(root.path(), &["init", "-b", "main"]);
        git(root.path(), &["config", "user.name", "Synthetic"]);
        git(
            root.path(),
            &["config", "user.email", "synthetic@example.invalid"],
        );
        git(root.path(), &["add", "base"]);
        git(root.path(), &["commit", "-m", "base"]);
        let npm = root.path().join("npm");
        std::fs::write(&npm, "#!/bin/sh\nexit 0\n").expect("write fake npm");
        std::fs::set_permissions(npm, std::fs::Permissions::from_mode(0o700))
            .expect("make fake npm executable");
        // The agent waits for the test, bounded by its own watchdog.
        let command = r#"printf ready > "$HOME/agent-ready"
for i in $(/usr/bin/seq 1 500); do
    [ -f "$HOME/agent-go" ] && break
    /bin/sleep 0.02
done
printf x > marker; /usr/bin/git add marker; /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m agent >/dev/null; printf actual-output"#;
        let lineage = fixture
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.create(Entity::Config(orch_core::store::ConfigEntry {
                    key: "preapproval".into(),
                    value: "true".into(),
                }))?;
                let mut task = orch_core::test_support::make_task();
                task.id = TASK.into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
                task.review_criteria = Some(vec![orch_domain::ReviewCriterion::Lint]);
                unit.create(Entity::Task(Box::new(task)))?;
                for id in ["agent", "replacement"] {
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = id.into();
                    agent.adapter = "shell".into();
                    agent.status = orch_domain::AgentStatus::Idle;
                    agent.current_task = None;
                    agent.config.approval_policy = Some(ApprovalPolicy::Auto);
                    agent.config.command = Some(command.into());
                    unit.create(Entity::Agent(Box::new(agent)))?;
                }
                let ClaimOutcome::Granted(probe) = unit.claim_lease(
                    &NewLease {
                        task: "probe".into(),
                        agent: "probe".into(),
                        run: "probe".into(),
                    },
                    0,
                )?
                else {
                    panic!("lineage probe was refused");
                };
                unit.release_lease(&probe.task, &probe.lineage, probe.epoch)?;
                Ok(probe.lineage)
            })
            .await
            .expect("configure invented project");
        let replacement = fixture
            .storage
            .read(caller())
            .await
            .expect("read snapshot")
            .get(EntityKind::Agent, "replacement")
            .await
            .expect("read replacement");
        let reassignment = Arc::new(Reassignment {
            storage: fixture.storage.clone(),
            point,
            done: AtomicBool::new(false),
        });
        let (manager, work, _seal) = real(root.path());
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
        let workspace = Arc::new(Workspace {
            inner: ports.workspace,
            reassignment: reassignment.clone(),
            merges: AtomicUsize::new(0),
            cleanups: AtomicUsize::new(0),
        });
        let runtime = Arc::new(
            Runtime::new(
                Dependencies {
                    normal: None,
                    inbound: None,
                    storage: Arc::new(Observed(reassignment.clone())),
                    caller: caller(),
                    scratch: fixture.scratch.clone(),
                    process: manager.clone(),
                    factory: Arc::new(factory_for(ports.process, manager, 2)),
                    admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                    workspace: workspace.clone(),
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
            .expect("build runtime"),
        );
        let job = runtime
            .dispatch(Dispatch {
                task: TASK.into(),
                agent: "agent".into(),
                key: "synthetic-reassigned-1".into(),
                explicit: false,
            })
            .await
            .expect("dispatch the invented task");
        appeared(&root.path().join("agent-ready")).await;
        let run_id = fixture
            .storage
            .read(caller())
            .await
            .expect("read snapshot")
            .read_lease(TASK)
            .await
            .expect("read lease")
            .expect("live lease")
            .run;
        reassignment.at(Point::WhileRunning).await;
        std::fs::write(root.path().join("agent-go"), b"go").expect("release the agent");
        // A refused effect answers the job with an error; the rows below are
        // the oracle for every point.
        let outcome = tokio::time::timeout(super::HANG_GUARD, job.wait())
            .await
            .expect("completion settles");
        assert!(point != Point::Never || outcome.is_ok(), "{case}");

        let reassigned = point != Point::Never;
        let merged = matches!(point, Point::Never | Point::AfterMerge);
        assert_eq!(
            reassignment.done.load(Ordering::SeqCst),
            reassigned,
            "{case}: the reassignment point was reached"
        );
        let view = fixture.storage.read(caller()).await.expect("read snapshot");
        let Entity::Task(task) = view
            .get(EntityKind::Task, TASK)
            .await
            .expect("read task")
            .expect("task row")
            .entity
        else {
            panic!("expected task");
        };
        let Entity::Run(run) = view
            .get(EntityKind::Run, &run_id)
            .await
            .expect("read run")
            .expect("run row")
            .entity
        else {
            panic!("expected run");
        };
        let Entity::Agent(agent) = view
            .get(EntityKind::Agent, "agent")
            .await
            .expect("read agent")
            .expect("agent row")
            .entity
        else {
            panic!("expected agent");
        };
        assert_eq!(run.status, RunStatus::Succeeded, "{case}");
        assert_eq!(
            task.status,
            if reassigned {
                TaskStatus::Review
            } else {
                TaskStatus::Done
            },
            "{case}"
        );
        assert_eq!(
            task.assignee.as_deref(),
            Some(if reassigned { "replacement" } else { "agent" }),
            "{case}"
        );
        assert_eq!(task.title == TITLE, reassigned, "{case}");
        if matches!(
            point,
            Point::Never | Point::DuringFileList | Point::AfterMerge
        ) {
            assert_eq!(
                task.proof.map(|proof| proof.files_changed),
                Some(vec!["marker".to_owned()]),
                "{case}"
            );
        }
        assert_eq!(
            (agent.status, agent.current_task),
            (orch_domain::AgentStatus::Idle, None),
            "{case}"
        );
        assert_eq!(
            view.get(EntityKind::Agent, "replacement")
                .await
                .expect("read replacement"),
            replacement,
            "{case}"
        );
        assert!(
            view.read_leases().await.expect("read leases").is_empty(),
            "{case}"
        );
        assert_eq!(
            view.read_totals().await.expect("read totals").runs,
            1,
            "{case}"
        );
        assert!(
            view.read_pending_intents(0, 100)
                .await
                .expect("read intents")
                .iter()
                .all(|intent| !matches!(
                    intent.payload,
                    orch_core::store::intents::IntentPayload::WorkspaceRemove { .. }
                )),
            "{case}"
        );
        assert_eq!(
            workspace.merges.load(Ordering::SeqCst),
            usize::from(merged),
            "{case}"
        );
        assert_eq!(root.path().join("marker").exists(), merged, "{case}");
        assert_eq!(
            workspace.cleanups.load(Ordering::SeqCst),
            usize::from(!reassigned),
            "{case}"
        );
        drop(view);
        assert!(work.is_idle(), "{case}: native work leaked");
        runtime.shutdown().await;
        if let Some(sqlite) = &fixture.sqlite {
            sqlite.close().await.expect("close storage");
        }
    }

    #[tokio::test]
    async fn k1_reassigned_after_observed_criteria_is_review_without_merge() {
        for kind in ["file", "sqlite"] {
            complete(Point::Never, kind).await;
            complete(Point::AfterCriteria, kind).await;
        }
    }

    #[tokio::test]
    async fn k2_assignment_before_the_finish_settles_review_once() {
        for kind in ["file", "sqlite"] {
            complete(Point::WhileRunning, kind).await;
            complete(Point::DuringFileList, kind).await;
        }
    }

    #[tokio::test]
    async fn k2_assignment_after_the_merge_holds_approval_and_removal() {
        for kind in ["file", "sqlite"] {
            complete(Point::AfterMerge, kind).await;
        }
    }
}

/// Lose the first Claims answer after the real writer has entered its unit.
struct LostPlannedClaim {
    inner: Arc<dyn Storage>,
    committed: bool,
    claims: AtomicUsize,
}

#[async_trait::async_trait]
impl Storage for LostPlannedClaim {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        if lane != Lane::Claims || self.claims.fetch_add(1, Ordering::SeqCst) != 0 {
            return self.inner.write(caller, lane, work).await;
        }
        if self.committed {
            self.inner.write(caller.clone(), lane, work).await?;
            self.inner
                .transaction(caller, Lane::Entities, |unit| {
                    assert_eq!(unit.delete_expired_request_keys(i64::MAX, 10)?, 1);
                    Ok(())
                })
                .await?;
        } else {
            let answer = self
                .inner
                .write(
                    caller,
                    lane,
                    Box::new(move |unit| {
                        work(unit)?;
                        Err(StoreError::InvalidCursor)
                    }),
                )
                .await;
            assert!(matches!(answer, Err(StoreError::InvalidCursor)));
        }
        Err(StoreError::Backend(orch_core::Error::other(
            "synthetic lost reservation answer",
        )))
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

#[tokio::test]
async fn a_lost_planned_commit_with_an_expired_key_fences_the_next_tick() {
    lost_planned_claim_fences_the_next_tick(true).await;
}

#[tokio::test]
async fn a_lost_planned_rollback_fences_the_next_tick() {
    lost_planned_claim_fences_the_next_tick(false).await;
}

struct PlannedTickFixture {
    fixture: Fixture,
    provider: Arc<crate::scheduler::stored::Provider<Arc<SqliteStorage>>>,
    controls: Arc<crate::joined_controls::Controls>,
}

impl PlannedTickFixture {
    async fn new(exhausted: bool) -> Self {
        use crate::scheduler::stored::{AdmissionPolicy, Provider};
        use orch_core::test_support::{make_agent, make_task};

        let fixture = Fixture::new("sqlite").await;
        fixture
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                for (task, agent, priority) in
                    [("tsk_first", "agt_first", 1), ("tsk_next", "agt_next", 2)]
                {
                    unit.create(Entity::Agent(Box::new(Agent {
                        id: agent.into(),
                        name: agent.into(),
                        ..make_agent()
                    })))?;
                    let mut selected = Task {
                        id: task.into(),
                        priority,
                        assignee: Some(agent.into()),
                        ..make_task()
                    };
                    if exhausted {
                        selected.status = TaskStatus::Retrying;
                        selected.attempts = selected.max_attempts;
                    }
                    let next_attempt = selected.attempts + 1;
                    unit.create(Entity::Task(Box::new(selected)))?;
                    if exhausted {
                        unit.put_retry(&orch_core::store::retries::Retry {
                            task: task.into(),
                            attempt: next_attempt,
                            due_at: 0,
                            error: "synthetic failure before the tick".into(),
                        })?;
                    }
                }
                if exhausted {
                    unit.create(Entity::Config(orch_core::store::ConfigEntry {
                        key: crate::run_cap::KEY.into(),
                        value: "1".into(),
                    }))?;
                }
                Ok(())
            })
            .await
            .expect("seed two independent pairs for one seat");
        let provider = Arc::new(
            Provider::bind(
                Arc::new(fixture.sqlite.clone().expect("SQLite planner")),
                caller(),
                AdmissionPolicy::new(),
            )
            .expect("the fixture owner"),
        );
        let controls = Arc::new(crate::joined_controls::Controls::new(
            std::time::Instant::now,
        ));
        controls.step(|book, seen| book.activate(seen));
        Self {
            fixture,
            provider,
            controls,
        }
    }

    async fn plan(&self, skip_first: bool) -> (Dispatch, start::PlanFence) {
        use crate::scheduler::{
            LegacyScheduler,
            stored::{AdmittedPlan, Pass, PlanInput},
        };
        use orch_core::scheduler::Request;

        let mut skipped = BTreeSet::new();
        if skip_first {
            skipped.insert("tsk_first".into());
        }
        let AdmittedPlan::Proposed(evidence) = self
            .provider
            .plan_admitted(
                LegacyScheduler,
                PlanInput {
                    caller: &caller(),
                    request: Request::Tick,
                    pass: &Pass {
                        origin: Origin::Owner,
                        controller: None,
                        below_disk_floor: false,
                        skip_tasks: &skipped,
                        skip_agents: &BTreeSet::new(),
                    },
                    remote: &[],
                    page_limit: 1,
                    now_ms: 10_000,
                },
            )
            .await
            .expect("read tick input")
        else {
            panic!("an eligible pair must be present, skip first: {skip_first}");
        };
        let request = Dispatch {
            task: evidence.pair.task_id.clone(),
            agent: evidence.pair.agent_id.clone(),
            key: if skip_first {
                "synthetic-next-start"
            } else {
                "synthetic-first-start"
            }
            .into(),
            explicit: false,
        };
        let provider = self.provider.clone();
        (
            request,
            start::PlanFence::new(evidence, move |evidence| {
                provider.plan_context_is_current(evidence)
            }),
        )
    }

    fn open_ticket(&self) -> Arc<Launch> {
        Arc::new(
            Launch::open(
                self.controls.clone(),
                Origin::Owner,
                crate::joined_controls::Row::Off,
            )
            .expect("owner admission"),
        )
    }

    async fn close(&self) {
        self.fixture
            .sqlite
            .as_ref()
            .expect("SQLite fixture")
            .close()
            .await
            .expect("close synthetic store");
    }
}

async fn lost_planned_claim_fences_the_next_tick(committed: bool) {
    use crate::joined_controls::Certainty;
    use crate::orchestrator::lifecycle_v2::finish::disposal_test_spool;

    let proof = PlannedTickFixture::new(false).await;
    let fixture = &proof.fixture;
    let faults = Arc::new(LostPlannedClaim {
        inner: fixture.storage.clone(),
        committed,
        claims: AtomicUsize::new(0),
    });
    let mut deps = cascade_dependencies(fixture, fixture.root.path()).await;
    deps.storage = faults.clone();
    let runtime = Runtime::new(deps, disposal_test_spool(fixture).await, "synthetic".into())
        .expect("in-process claim coordinator");
    let first = proof.open_ticket();
    let (request, evidence) = proof.plan(false).await;
    assert_eq!(request.task, "tsk_first");
    let (send, receive) = oneshot::channel();
    let abandoned = criterion_within(
        "admit first tick",
        runtime.start_planned(request, first.clone(), send, evidence),
    )
    .await
    .expect("first worker admitted");
    drop(receive);
    drop(abandoned);

    // Join the original worker, independently of either dropped reply.
    criterion_within("original admission drains", runtime.drain()).await;
    assert!(runtime.continuations.claims_held());
    assert_eq!(
        first.sample().certainty(Certainty::NotExecuted),
        Certainty::Unknown
    );
    assert!(first.sample().runs.is_empty());
    let view = fixture
        .storage
        .read(caller())
        .await
        .expect("durable reservation snapshot");
    let lease = view
        .read_lease("tsk_first")
        .await
        .expect("first lease lookup");
    assert_eq!(lease.is_some(), committed);
    let intents = view
        .read_pending_intents(0, 16)
        .await
        .expect("pending intents");
    assert_eq!(intents.len(), usize::from(committed));
    if let Some(lease) = &lease {
        let stored = view
            .get(EntityKind::Run, &lease.run)
            .await
            .expect("run lookup")
            .expect("owned run");
        assert!(
            matches!(stored.entity, Entity::Run(run) if run.status == RunStatus::Preparing && run.attempt == 1)
        );
        assert!(
            matches!(&intents[0].payload, orch_core::store::intents::IntentPayload::ProcessStart { run } if run == &lease.run)
        );
    }
    drop(view);

    let follow = proof.open_ticket();
    let (request, evidence) = proof.plan(true).await;
    assert_eq!(request.task, "tsk_next");
    let (send, _) = oneshot::channel();
    let next = criterion_within(
        "fresh tick at the original reservation fence",
        runtime.start_planned(request, follow.clone(), send, evidence),
    )
    .await;
    assert!(matches!(next, Err(Error::WorkerLost)));
    assert_eq!(
        follow.sample().certainty(Certainty::NotExecuted),
        Certainty::NotExecuted
    );
    assert_eq!(faults.claims.load(Ordering::SeqCst), 1);
    let _ = criterion_within("stop the coordinator", runtime.shutdown()).await;
    let view = fixture
        .storage
        .read(caller())
        .await
        .expect("read after Stop");
    assert_eq!(
        view.read_lease("tsk_first")
            .await
            .expect("first lease after Stop"),
        lease
    );
    assert!(
        view.read_lease("tsk_next")
            .await
            .expect("next lease after Stop")
            .is_none()
    );
    assert_eq!(
        view.read_pending_intents(0, 16)
            .await
            .expect("intents after Stop"),
        intents
    );
    drop(view);
    proof.close().await;
}

#[tokio::test]
async fn an_overloaded_tick_cannot_spend_retry_and_only_the_current_plan_can_exhaust() {
    use crate::orchestrator::lifecycle_v2::finish::disposal_test_spool;
    use crate::scheduler::stored::{AdmissionPolicy, Refresh};

    let proof = PlannedTickFixture::new(true).await;
    let fixture = &proof.fixture;
    let footprint = || async {
        let view = fixture
            .storage
            .read(caller())
            .await
            .expect("claim snapshot");
        (
            view.get(EntityKind::Task, "tsk_first")
                .await
                .expect("first task"),
            view.get(EntityKind::Task, "tsk_next")
                .await
                .expect("second task"),
            view.read_retry("tsk_first").await.expect("first retry"),
            view.read_retry("tsk_next").await.expect("second retry"),
            view.read_leases().await.expect("leases"),
            view.read_pending_intents(0, 16).await.expect("intents"),
        )
    };
    let before = footprint().await;
    assert!(before.2.is_some() && before.3.is_some());
    let runtime = Runtime::new(
        cascade_dependencies(fixture, fixture.root.path()).await,
        disposal_test_spool(fixture).await,
        "synthetic".into(),
    )
    .expect("in-process claim coordinator");
    let gate = runtime.serial.lock().await;
    let (request, evidence) = proof.plan(false).await;
    let original = proof.open_ticket();
    let (send, _began) = oneshot::channel();
    let pending = criterion_within(
        "register the original proposal",
        runtime.start_planned(request, original.clone(), send, evidence),
    )
    .await
    .expect("first worker owns the sole reservation");
    let (request, evidence) = proof.plan(true).await;
    assert_eq!(request.task, "tsk_next");
    let competitor = proof.open_ticket();
    let (send, _began) = oneshot::channel();
    let refused = criterion_within(
        "refuse the overloaded proposal",
        runtime.start_planned(request, competitor.clone(), send, evidence),
    )
    .await;
    assert!(matches!(refused, Err(Error::Full)));
    assert!(!competitor.sample().effect_possible);
    assert_eq!(footprint().await, before);

    assert_eq!(
        proof
            .provider
            .refresh(&caller(), AdmissionPolicy::new())
            .await
            .expect("refresh admitted context"),
        Refresh::Fenced,
    );
    drop(gate);
    let stale = criterion_within("the queued proposal sees the new context", pending.wait())
        .await
        .expect("typed stale result");
    assert!(
        matches!(stale.as_ref(), Ok(Outcome::Blocked(Blocked::Unavailable))),
        "{stale:?}"
    );
    assert!(!original.sample().effect_possible);
    assert_eq!(footprint().await, before);

    let (request, evidence) = proof.plan(false).await;
    let current = proof.open_ticket();
    let (send, _began) = oneshot::channel();
    let winner = criterion_within(
        "admit the fresh proposal",
        runtime.start_planned(request, current.clone(), send, evidence),
    )
    .await
    .expect("fresh worker can use the seat");
    let settled = criterion_within("commit only the fresh exhaustion", winner.wait())
        .await
        .expect("typed exhaustion result");
    assert!(
        matches!(settled.as_ref(), Ok(Outcome::Exhausted(1))),
        "{settled:?}"
    );
    assert!(current.sample().effect_possible);
    assert!(current.sample().runs.is_empty());
    let after = footprint().await;
    assert!(
        matches!(after.0, Some(Record { entity: Entity::Task(task), .. }) if task.status == TaskStatus::Failed)
    );
    assert_eq!(after.1, before.1);
    assert_eq!(after.2, None);
    assert_eq!(after.3, before.3);
    assert_eq!(after.4, before.4);
    assert_eq!(after.5, before.5);
    assert_eq!(runtime.shutdown().await.failed, 0);
    proof.close().await;
}

/// #1591: the warning is written only while the exact claim still holds. Every
/// refusal is stale, stores nothing and so admits no Git.
#[tokio::test]
async fn the_merge_warning_is_refused_when_the_claim_has_moved() {
    use crate::orchestrator::lifecycle_v2::completion::{mark_merge, merge_warning};
    use rq::*;

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Moved {
        Lineage,
        Epoch,
        Attempt,
        TaskStatus,
        Agent,
        Run,
        Nothing,
    }
    for moved in [
        Moved::Lineage,
        Moved::Epoch,
        Moved::Attempt,
        Moved::TaskStatus,
        Moved::Agent,
        Moved::Run,
        Moved::Nothing,
    ] {
        let rig = Rig::new(None).await;
        let mut lease = rig.lease.clone();
        match moved {
            Moved::Lineage => lease.lineage = "synthetic-other-lineage".into(),
            Moved::Epoch => lease.epoch += 1,
            _ => {}
        }
        rig.sql
            .transaction(caller(), Lane::Entities, move |unit| {
                match moved {
                    Moved::Attempt | Moved::TaskStatus => {
                        let row = unit.get(EntityKind::Task, TASK)?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            unreachable!()
                        };
                        if moved == Moved::Attempt {
                            task.attempts += 1;
                        } else {
                            task.status = TaskStatus::Review;
                        }
                        unit.update(Entity::Task(task), row.revision)?;
                    }
                    Moved::Agent => {
                        let row = unit.get(EntityKind::Agent, "agent")?.unwrap();
                        let Entity::Agent(mut agent) = row.entity else {
                            unreachable!()
                        };
                        agent.current_task = None;
                        unit.update(Entity::Agent(agent), row.revision)?;
                    }
                    Moved::Run => {
                        let row = unit.get(EntityKind::Run, RUN)?.unwrap();
                        unit.update(row.entity, row.revision)?;
                    }
                    Moved::Lineage | Moved::Epoch | Moved::Nothing => {}
                }
                Ok(())
            })
            .await
            .unwrap();
        let view = rig.sql.read(caller()).await.unwrap();
        let before = view.get(EntityKind::Run, RUN).await.unwrap().unwrap();
        drop(view);
        let observed = rig.run.clone();
        let written = mark_merge(
            &rig.runtime.deps,
            rig.sql.as_ref(),
            &observed,
            &lease,
            "synthetic",
        )
        .await;
        let view = rig.sql.read(caller()).await.unwrap();
        let after = view.get(EntityKind::Run, RUN).await.unwrap().unwrap();
        drop(view);
        if moved == Moved::Nothing {
            written.expect("the unchanged claim is marked");
            let Entity::Run(run) = after.entity else {
                unreachable!()
            };
            assert_eq!(run.error, Some(merge_warning("synthetic")));
        } else {
            assert!(
                matches!(written, Err(Error::Store(StoreError::StaleEpoch))),
                "{moved:?}: {written:?}"
            );
            assert_eq!(after, before, "{moved:?}");
        }
    }
}
