//! An unavailable acknowledgement and a publication that cannot happen are
//! independent holds: each closes admission until it is cleared itself, and
//! neither finish is written twice.

use super::*;
use orch_core::store::intents::IntentPayload;
use orch_domain::OrchestratorEvent;

/// Sorts before `LOST`, as the recovery pass visits retained finishes by run.
const HELD: Ids = Ids {
    run: "run_held",
    task: "tsk_held",
    agent: "agt_held",
    dependent: Some("tsk_held_next"),
};
const LOST: Ids = Ids {
    run: "run_lost",
    task: "tsk_lost",
    agent: "agt_lost",
    dependent: Some("tsk_lost_next"),
};
const HELD_ERROR: &str = "synthetic failure of the held run";
const LOST_ERROR: &str = "synthetic failure of the unpublished run";
/// A removal an earlier process left pending (#834).
const LEFTOVER: &str = "tsk_leftover";
/// Room for several publication retries before the finish is parked.
const BUDGET: Duration = Duration::from_millis(750);

struct Scene {
    f: Fixture,
    _workspace: tempfile::TempDir,
    deps: Dependencies,
    faults: Arc<Faults>,
    writer: Arc<FaultWriter>,
    spool: Arc<ControlledSpool>,
    spool_data: PathBuf,
    notices: Arc<StdMutex<Vec<OrchestratorEvent>>>,
}

impl Scene {
    async fn new(kind: &str) -> Self {
        let f = Fixture::new(kind).await;
        let workspace = tempfile::tempdir().unwrap();
        std::fs::create_dir(workspace.path().join(".orchestry")).unwrap();
        let deps = cascade_dependencies(&f, workspace.path()).await;
        let notices = Arc::new(StdMutex::new(Vec::new()));
        let collected = notices.clone();
        let _ = deps.events.on_any(move |event| {
            if matches!(
                event,
                OrchestratorEvent::TaskStatusChanged { .. }
                    | OrchestratorEvent::TaskCascadeFailed { .. }
            ) {
                collected.lock().unwrap().push(event.clone());
            }
        });
        let faults = Arc::new(Faults::default());
        let writer = FaultWriter::new(f.storage.clone(), faults.clone());
        let spool = ControlledSpool::new(disposal_test_spool(&f).await);
        let spool_data = f.root.path().join("finish-data");
        Self {
            f,
            _workspace: workspace,
            deps,
            faults,
            writer,
            spool,
            spool_data,
            notices,
        }
    }

    fn runtime(&self, lineage: &str) -> Runtime {
        let runtime = Runtime::new(
            self.deps.rebound(self.writer.clone()),
            self.spool.clone(),
            lineage.into(),
        )
        .unwrap();
        *runtime.finish.retry_budget.lock().unwrap() = Some(BUDGET);
        runtime
    }

    fn storage(&self) -> &dyn Storage {
        self.f.storage.as_ref()
    }

    fn notices(&self) -> Vec<OrchestratorEvent> {
        self.notices.lock().unwrap().clone()
    }

    fn hold_ack(&self, run: &str) {
        self.spool.controls.held.lock().unwrap().insert(run.into());
    }

    fn release_ack(&self, run: &str) {
        self.spool.controls.held.lock().unwrap().remove(run);
    }
}

/// What one permanent failure announces for its single dependent.
fn cascade_notices(ids: Ids) -> [OrchestratorEvent; 2] {
    let dependent = ids.dependent.unwrap();
    [
        OrchestratorEvent::TaskStatusChanged {
            task_id: dependent.into(),
            from: TaskStatus::Todo,
            to: TaskStatus::Failed,
        },
        OrchestratorEvent::TaskCascadeFailed {
            task_id: dependent.into(),
            failed_dependency_id: ids.task.into(),
            reason: "dependency failed permanently".into(),
        },
    ]
}

fn awaiting_ack(error: &Error) -> bool {
    matches!(
        error,
        Error::Finish {
            failure: FinishFailure::Spool(SpoolError::Unavailable),
            ..
        }
    )
}

async fn each_store<F: std::future::Future<Output = ()>>(scenario: fn(&'static str) -> F) {
    for kind in ["file", "sqlite"] {
        tokio::time::timeout(Duration::from_secs(60), scenario(kind))
            .await
            .unwrap_or_else(|_| panic!("{kind}: the scenario did not finish"));
    }
}

#[tokio::test]
async fn a_second_run_that_cannot_publish_keeps_both_gates_shut_after_the_first_hold_clears() {
    each_store(second_hold).await;
}

async fn second_hold(kind: &'static str) {
    let scene = Scene::new(kind).await;
    let held = seed_run(scene.storage(), HELD, HELD_ERROR).await;
    let lost = seed_run(scene.storage(), LOST, LOST_ERROR).await;
    seed_candidates(scene.storage()).await;
    scene
        .storage()
        .transaction(caller(), Lane::Entities, |unit| {
            let removal = IntentPayload::WorkspaceRemove {
                task: LEFTOVER.into(),
            };
            unit.add_intent(&removal, 1).map(|_| ())
        })
        .await
        .unwrap();
    let leftover = scene
        .storage()
        .read(caller())
        .await
        .unwrap()
        .read_pending_intents(0, 20)
        .await
        .unwrap();
    assert_eq!(leftover.len(), 1);
    let held_before = owned(scene.storage(), HELD).await;
    let lost_before = owned(scene.storage(), LOST).await;
    let runtime = scene.runtime(&held.lineage);

    scene.hold_ack(HELD.run);
    assert_eq!(
        runtime.finish.submit(held.clone()).await,
        Err(FinishFailure::Spool(SpoolError::Unavailable))
    );
    let held_settled = owned(scene.storage(), HELD).await;
    assert_settled_once(&held_before, &held_settled, &held);
    assert_eq!(scene.notices(), cascade_notices(HELD));

    let obstacle = obstruct(&scene.spool_data, LOST_ERROR);
    scene.faults.fail_finish(LOST.run);
    assert_eq!(
        runtime.finish.submit(lost.clone()).await,
        Err(FinishFailure::RetrySpent)
    );
    assert_eq!(owned(scene.storage(), LOST).await, lost_before);
    let submissions = scene.faults.submitted(LOST.run);
    assert!(submissions >= 1);
    let attempts = scene.spool.controls.attempts(LOST.run);
    assert!(attempts.len() >= 2 && attempts.iter().all(|published| !published));
    let report = runtime.finish.report().await;
    assert_eq!(
        (report.unspooled, report.retry_spent, report.last_error),
        (1, 1, Some(FinishFailure::RetrySpent))
    );
    let diagnostic = format!("{report:?}");
    for private in [LOST.run, LOST.task, LOST.agent, LOST_ERROR] {
        assert!(!diagnostic.contains(private), "{private} in {diagnostic}");
    }
    assert_eq!(runtime.finish.unsafe_finishes().await, [LOST.run]);
    assert_eq!(
        finish_names(&scene.spool_data),
        [finish_file_name("p", HELD.run)]
    );
    let other = runtime.admit_claim().await;
    assert!(matches!(&other, Err(error) if awaiting_ack(error)));

    // The first hold clears. The second still closes both gates.
    scene.release_ack(HELD.run);
    assert_both_gates_closed(&runtime, "second-hold").await;
    assert!(finish_names(&scene.spool_data).is_empty());
    let report = runtime.finish.report().await;
    assert_eq!(
        (
            report.unspooled,
            report.retry_spent,
            report.unowned_removals
        ),
        (1, 1, 1)
    );
    assert!(scene.spool.controls.attempts(LOST.run).len() > attempts.len());
    assert_eq!(scene.faults.submitted(HELD.run), 1);
    assert_eq!(scene.faults.submitted(LOST.run), submissions);
    assert_eq!(owned(scene.storage(), LOST).await, lost_before);
    assert_eq!(scene.notices(), cascade_notices(HELD));

    std::fs::remove_dir(obstacle).unwrap();
    assert!(runtime.admit_claim().await.unwrap().is_ok());
    assert_eq!(
        finish_names(&scene.spool_data),
        [finish_file_name("p", LOST.run)]
    );
    let report = runtime.finish.report().await;
    assert_eq!((report.unspooled, report.retry_spent), (0, 1));
    assert!(runtime.finish.unsafe_finishes().await.is_empty());
    assert_eq!(scene.faults.submitted(LOST.run), submissions);
    assert_eq!(owned(scene.storage(), LOST).await, lost_before);
    // The leftover removal holds its own task only, apart from the finish holds.
    assert!(matches!(
        runtime.admit_task_claim(LEFTOVER).await.unwrap(),
        Err(Blocked::Recovery)
    ));
    assert!(runtime.admit_task_claim(ORDINARY.0).await.unwrap().is_ok());
    let stopped = runtime.shutdown().await;
    assert_eq!(
        (
            stopped.failed,
            stopped.finish.unspooled,
            stopped.finish.retry_spent
        ),
        (0, 0, 1)
    );
    drop(runtime);

    // A new owner reads the published file and applies it once.
    scene.faults.repair_finish(LOST.run);
    let totals_before = totals(scene.storage()).await;
    let runtime = scene.runtime(&held.lineage);
    let report = runtime.recover_startup().await.unwrap().finish;
    assert!(report.claims_allowed());
    assert_eq!(report.removed, 1);
    let lost_settled = owned(scene.storage(), LOST).await;
    assert_settled_once(&lost_before, &lost_settled, &lost);
    let totals_after = totals(scene.storage()).await;
    assert_eq!(
        (totals_after.runs, totals_after.tasks_failed),
        (totals_before.runs + 1, totals_before.tasks_failed + 1)
    );
    let notices = [cascade_notices(HELD), cascade_notices(LOST)].concat();
    assert_eq!(scene.notices(), notices);
    assert!(finish_names(&scene.spool_data).is_empty());

    assert!(runtime.admit_claim().await.unwrap().is_ok());
    assert_eq!(scene.faults.submitted(LOST.run), submissions + 1);
    assert_eq!(owned(scene.storage(), HELD).await, held_settled);
    assert_eq!(owned(scene.storage(), LOST).await, lost_settled);
    assert_eq!(totals(scene.storage()).await, totals_after);
    assert_eq!(scene.notices(), notices);
    let pending = scene
        .storage()
        .read(caller())
        .await
        .unwrap()
        .read_pending_intents(0, 20)
        .await
        .unwrap();
    assert_eq!(pending, leftover);
    assert_eligible_claims_commit(&runtime, scene.storage()).await;
    assert_eq!(runtime.shutdown().await.failed, 0);
}

#[tokio::test]
async fn an_independent_run_retries_publication_and_commits_while_an_acknowledgement_is_held() {
    each_store(independent_progress).await;
}

async fn independent_progress(kind: &'static str) {
    let scene = Scene::new(kind).await;
    let held = seed_run(scene.storage(), HELD, HELD_ERROR).await;
    let lost = seed_run(scene.storage(), LOST, LOST_ERROR).await;
    let held_before = owned(scene.storage(), HELD).await;
    let lost_before = owned(scene.storage(), LOST).await;
    let runtime = scene.runtime(&held.lineage);
    *runtime.finish.retry_budget.lock().unwrap() = Some(Duration::from_secs(10));
    scene.hold_ack(HELD.run);
    assert_eq!(
        runtime.finish.submit(held.clone()).await,
        Err(FinishFailure::Spool(SpoolError::Unavailable))
    );
    let held_settled = owned(scene.storage(), HELD).await;
    assert_settled_once(&held_before, &held_settled, &held);

    // The first attempt fails on the real obstacle, which then goes away. The
    // writer answers only after a publication has succeeded.
    let obstacle = obstruct(&scene.spool_data, LOST_ERROR);
    scene.faults.fail_finish(LOST.run);
    let faults = scene.faults.clone();
    *scene.spool.controls.after_publication.lock().unwrap() =
        Some(Box::new(move |run: &str, published: bool| {
            if run != LOST.run {
                return;
            }
            if published {
                faults.repair_finish(run);
            } else {
                std::fs::remove_dir(&obstacle).unwrap();
            }
        }));

    assert_eq!(
        runtime.finish.submit(lost.clone()).await,
        Ok(Disposition::Committed)
    );

    assert_eq!(scene.spool.controls.attempts(LOST.run), [false, true]);
    assert_eq!(scene.faults.submitted(LOST.run), 2);
    assert_settled_once(&lost_before, &owned(scene.storage(), LOST).await, &lost);
    assert_eq!(owned(scene.storage(), HELD).await, held_settled);
    assert_eq!(
        finish_names(&scene.spool_data),
        [finish_file_name("p", HELD.run)]
    );
    assert_eq!(
        scene.notices(),
        [cascade_notices(HELD), cascade_notices(LOST)].concat()
    );
    let other = runtime.admit_claim().await;
    assert!(matches!(&other, Err(error) if awaiting_ack(error)));

    scene.release_ack(HELD.run);
    assert!(runtime.admit_claim().await.unwrap().is_ok());
    assert!(finish_names(&scene.spool_data).is_empty());
    assert_eq!(scene.faults.submitted(HELD.run), 1);
    assert_eq!(runtime.shutdown().await.failed, 0);
}

#[tokio::test]
async fn an_unpublished_finish_is_retried_without_the_writer_and_later_applied_once() {
    each_store(unpublished).await;
}

async fn unpublished(kind: &'static str) {
    let scene = Scene::new(kind).await;
    let lost = seed_run(scene.storage(), LOST, LOST_ERROR).await;
    seed_candidates(scene.storage()).await;
    let before = owned(scene.storage(), LOST).await;
    let totals_before = totals(scene.storage()).await;
    let obstacle = obstruct(&scene.spool_data, LOST_ERROR);
    scene.faults.fail_finish(LOST.run);
    let runtime = scene.runtime(&lost.lineage);

    assert_eq!(
        runtime.finish.submit(lost.clone()).await,
        Err(FinishFailure::RetrySpent)
    );

    let report = runtime.finish.report().await;
    assert_eq!(
        (report.unspooled, report.retry_spent, report.last_error),
        (1, 1, Some(FinishFailure::RetrySpent))
    );
    assert_eq!(runtime.finish.unsafe_finishes().await, [LOST.run]);
    assert!(finish_names(&scene.spool_data).is_empty());
    assert_eq!(owned(scene.storage(), LOST).await, before);
    assert_eq!(totals(scene.storage()).await, totals_before);
    assert!(scene.notices().is_empty());

    // Each claim pass tries the publication again and leaves the writer alone.
    let submissions = scene.faults.submitted(LOST.run);
    let attempts = scene.spool.controls.attempts(LOST.run).len();
    assert_both_gates_closed(&runtime, "unpublished").await;
    assert!(scene.spool.controls.attempts(LOST.run).len() > attempts);
    assert_eq!(scene.faults.submitted(LOST.run), submissions);

    std::fs::remove_dir(obstacle).unwrap();
    assert!(runtime.admit_claim().await.unwrap().is_ok());
    assert_eq!(scene.spool.controls.attempts(LOST.run).last(), Some(&true));
    assert_eq!(
        finish_names(&scene.spool_data),
        [finish_file_name("p", LOST.run)]
    );
    assert_eq!(runtime.finish.report().await.unspooled, 0);
    assert!(runtime.finish.unsafe_finishes().await.is_empty());
    assert_eq!(scene.faults.submitted(LOST.run), submissions);

    // A repaired writer changes nothing here: this owner parked the finish.
    scene.faults.repair_finish(LOST.run);
    assert!(runtime.admit_claim().await.unwrap().is_ok());
    assert_eq!(scene.faults.submitted(LOST.run), submissions);
    assert_eq!(owned(scene.storage(), LOST).await, before);
    assert_eq!(runtime.shutdown().await.finish.unspooled, 0);
    drop(runtime);

    let runtime = scene.runtime(&lost.lineage);
    let report = runtime.recover_startup().await.unwrap().finish;
    assert!(report.claims_allowed());
    assert_eq!(report.removed, 1);
    let settled = owned(scene.storage(), LOST).await;
    assert_settled_once(&before, &settled, &lost);
    let totals_after = totals(scene.storage()).await;
    assert_eq!(
        (totals_after.runs, totals_after.tasks_failed),
        (totals_before.runs + 1, totals_before.tasks_failed + 1)
    );
    assert_eq!(scene.notices(), cascade_notices(LOST));
    assert_eq!(scene.faults.submitted(LOST.run), submissions + 1);
    assert!(finish_names(&scene.spool_data).is_empty());
    assert_eq!(runtime.shutdown().await.failed, 0);
    drop(runtime);

    let runtime = scene.runtime(&lost.lineage);
    let report = runtime.recover_startup().await.unwrap().finish;
    assert_eq!(report.removed, 0);
    assert_eq!(scene.faults.submitted(LOST.run), submissions + 1);
    assert_eq!(owned(scene.storage(), LOST).await, settled);
    assert_eq!(totals(scene.storage()).await, totals_after);
    assert_eq!(scene.notices(), cascade_notices(LOST));
    assert_eligible_claims_commit(&runtime, scene.storage()).await;
    assert_eq!(runtime.shutdown().await.failed, 0);
}
