use super::*;
use crate::store::finish::*;
use crate::store::leases::{ClaimedRunOutcome, LeaseWrite};
use orch_domain::RunStatus;

fn fixture() -> (View, RunFinish) {
    let mut view = View {
        caller: Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        },
        lineage: "current".into(),
        project: Project::default(),
        bookmarks: Arc::default(),
    };
    let run = crate::test_support::make_run();
    let ClaimedRunOutcome::Granted { lease, .. } =
        view.allocate_claimed_run(run.clone(), 0).unwrap()
    else {
        panic!("held")
    };
    let finish = RunFinish {
        run: run.id,
        lineage: lease.lineage,
        epoch: lease.epoch,
        outcome: RunOutcome {
            status: RunStatus::Succeeded,
            finished_at: "finished".into(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        usage: crate::RunUsage {
            tokens_input: Some(0),
            tokens_output: Some(7),
            ..Default::default()
        },
        result: Some(RunResult {
            summary: "result".into(),
        }),
        task: None,
        agent: None,
        retry: None,
        totals: TotalsDelta {
            runs: 1,
            ..Default::default()
        },
        remove_workspace: false,
    };
    (view, finish)
}

#[test]
fn finish_current_and_replay_preserve_unknown_and_zero() {
    let (mut view, finish) = fixture();
    assert!(matches!(
        view.finish_run(&finish, 1).unwrap(),
        FinishOutcome::Finished(_)
    ));
    assert_eq!(
        view.get_run_usage(&finish.run).unwrap(),
        Some(finish.usage.clone())
    );
    assert_eq!(view.get_totals().unwrap().runs, 1);
    let before = view.get_row(EntityKind::Run, &finish.run).unwrap();
    assert!(matches!(
        view.finish_run(&finish, 2).unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Nothing,
            ..
        }
    ));
    assert_eq!(view.get_row(EntityKind::Run, &finish.run).unwrap(), before);
    assert_eq!(view.get_totals().unwrap().runs, 1);
}

#[test]
fn finish_refuses_a_lease_of_another_lineage() {
    let (mut view, finish) = fixture();
    view.lineage = "restored".into();
    let mut finish = finish;
    finish.lineage = view.lineage.clone();
    assert_eq!(
        view.finish_run(&finish, 1).unwrap(),
        FinishOutcome::Refused(FinishRefusal::EarlierLineage)
    );
    assert_eq!(view.get_totals().unwrap().runs, 0);
    assert!(
        view.get_lease(&view.project.bindings[&finish.run].task)
            .unwrap()
            .is_some()
    );
}

#[test]
fn finish_caught_late_overflow_restores_partial_writes() {
    let (mut view, mut finish) = fixture();
    finish.totals.runs = i64::MAX as u64 + 1;
    let before = view.get_row(EntityKind::Run, &finish.run).unwrap();
    assert!(matches!(
        view.finish_run(&finish, 1),
        Err(StoreError::CounterExhausted)
    ));
    assert_eq!(view.get_row(EntityKind::Run, &finish.run).unwrap(), before);
    assert_eq!(
        view.get_run_usage(&finish.run).unwrap(),
        Some(crate::RunUsage::default())
    );
    assert_eq!(view.get_run_result(&finish.run).unwrap(), None);
    assert!(
        view.get_lease(&view.project.bindings[&finish.run].task)
            .unwrap()
            .is_some()
    );
}
