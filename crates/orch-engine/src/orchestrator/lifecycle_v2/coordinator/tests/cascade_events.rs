//! The runtime's event bus hears what a finish's R39 cascade committed.

use super::*;
mod protected_recovery;
mod replay;
use crate::orchestrator::lifecycle_v2::finish::{
    disposal_record_for, disposal_test_spool, owner::Disposition,
};

#[tokio::test]
async fn the_runtime_announces_a_finish_cascade_on_its_event_bus() {
    let f = Fixture::new("file").await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let deps = cascade_dependencies(&f, root.path()).await;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let collected = seen.clone();
    let _ = deps
        .events
        .on_any(move |event| collected.lock().unwrap().push(event.clone()));
    let mut record =
        disposal_record_for(f.storage.as_ref(), "p", "run_last", "tsk_root", "agt_last").await;
    record.policy.max_attempts = record.policy.attempt;
    record.policy.retry = None;
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_next".into();
            task.depends_on = vec!["tsk_root".into()];
            u.create(Entity::Task(Box::new(task))).map(|_| ())
        })
        .await
        .unwrap();
    let spool = disposal_test_spool(&f).await;
    let runtime = Runtime::new(deps, spool, record.lineage.clone()).unwrap();

    assert_eq!(
        runtime.finish.submit(record).await,
        Ok(Disposition::Committed)
    );

    assert!(matches!(
        seen.lock().unwrap().as_slice(),
        [
            orch_domain::OrchestratorEvent::TaskStatusChanged { task_id: failed, .. },
            orch_domain::OrchestratorEvent::TaskCascadeFailed {
                task_id: cascaded,
                failed_dependency_id: cause,
                ..
            },
        ] if failed == "tsk_next" && cascaded == "tsk_next" && cause == "tsk_root"
    ));
    runtime.shutdown().await;
}
