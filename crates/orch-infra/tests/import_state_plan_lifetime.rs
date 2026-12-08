//! Public state-plan custody across ordinary release and prepared-import teardown.
use orch_infra::import::{
    memory::Budget,
    preflight::{self, Options, PreflightError, PreparedImport, ProcessProbe},
};
use std::sync::Arc;

const LIMIT: u64 = 1 << 30;

struct NoProcesses;
impl ProcessProbe for NoProcesses {
    fn process_exists(&self, _: i32) -> bool {
        panic!("the synthetic source contains no processes")
    }
    fn group_has_member(&self, _: i32) -> bool {
        panic!("the synthetic source contains no process groups")
    }
}

async fn prepared() -> (tempfile::TempDir, Budget, PreparedImport) {
    let source = tempfile::tempdir().unwrap();
    let legacy = source.path().join(".orchestry");
    std::fs::create_dir(&legacy).unwrap();
    std::fs::write(legacy.join("state.json"), b"{}").unwrap();
    let budget = Budget::new(Default::default());
    assert_eq!(budget.remaining().unwrap(), LIMIT);
    let prepared = preflight::prepare(
        source.path().to_owned(),
        Options::new(budget.clone()),
        Arc::new(NoProcesses),
    )
    .await
    .unwrap();
    assert!(!prepared.report.refused());
    (source, budget, prepared)
}

#[tokio::test]
async fn ordinary_release_waits_for_every_handle_and_is_idempotent() {
    let (_source, budget, prepared) = prepared().await;
    let settled = budget.remaining().unwrap();
    let first = prepared.state_plan();
    let last = prepared.state_plan();
    let weak = Arc::downgrade(&last);
    assert!(Arc::ptr_eq(&first, &last));
    assert!(!prepared.release_state_plan());
    assert_eq!(budget.remaining().unwrap(), settled);
    drop(first);
    assert!(!prepared.release_state_plan());
    assert_eq!(budget.remaining().unwrap(), settled);
    assert_eq!(last.groups(), 0);
    assert_eq!(last.retries(), 0);
    drop(last);
    assert_eq!(budget.remaining().unwrap(), settled);
    assert!(prepared.release_state_plan());
    assert!(weak.upgrade().is_none());
    let released = budget.remaining().unwrap();
    assert!(released > settled);
    assert!(prepared.release_state_plan());
    assert_eq!(budget.remaining().unwrap(), released);
    assert!(matches!(
        prepared.verify_state_identity(),
        Err(PreflightError::Source(why)) if why == "state plan released"
    ));
    assert!(matches!(
        prepared.load_state_group(0),
        Err(PreflightError::Source(_))
    ));
    drop(prepared);
    assert_eq!(budget.remaining().unwrap(), LIMIT);
}

#[tokio::test]
async fn teardown_keeps_the_full_plan_charge_until_the_last_handle_drops() {
    // Learn the complete plan charge through public ordinary-release behavior;
    // no private layout constant or unrelated prepared-import charge is assumed.
    let (_control_source, control_budget, control) = prepared().await;
    let before = control_budget.remaining().unwrap();
    assert!(control.release_state_plan());
    let plan_charge = control_budget.remaining().unwrap() - before;
    assert!(plan_charge > 0);
    drop(control);
    assert_eq!(control_budget.remaining().unwrap(), LIMIT);

    let (_source, budget, prepared) = prepared().await;
    let first = prepared.state_plan();
    let last = first.clone();
    let weak = Arc::downgrade(&last);
    drop(prepared);
    assert_eq!(last.groups(), 0, "the plan remains usable after teardown");
    assert_eq!(last.retries(), 0);
    let after_teardown = LIMIT - budget.remaining().unwrap();
    drop(first);
    let after_one_handle = LIMIT - budget.remaining().unwrap();
    drop(last);
    assert!(weak.upgrade().is_none());
    assert_eq!(budget.remaining().unwrap(), LIMIT);
    assert_eq!(after_one_handle, after_teardown);
    assert_eq!(
        after_teardown, plan_charge,
        "all plan allocations must remain charged after PreparedImport drops"
    );
}
