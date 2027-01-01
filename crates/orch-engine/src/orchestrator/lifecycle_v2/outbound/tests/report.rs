//! What the stop's report makes of the phases `shutdown` joins, over the
//! real claim on real SQLite: the one refusal whose claim is on record is
//! kept and counted apart, and every other way the claim can end still
//! fails the report. Each case checks the durable rows too.
use super::*;
use crate::orchestrator::lifecycle_v2::assembly::Report;
use std::sync::atomic::Ordering::Release;

/// The task, Run and lease the committed claim holds, and its one reservation
/// left Uncertain (no worker evidence has bound it).
async fn assert_held(f: &Fixture, run: &str) {
    let durable = f.durable().await;
    assert_eq!(durable.runs.len(), 1);
    assert!(matches!(durable.leases.as_slice(), [lease] if lease.run == run));
    assert!(matches!(durable.reservations.as_slice(),
        [PeerDiscovery::Uncertain(held)] if held.execution_key == run));
    assert_eq!(durable.agents, 0, "no controller Agent row exists");
}

/// The claim through the production reservation body, as the caller sees it.
async fn production_claim(f: &Fixture, task: &Record, run: &str, key: &str) -> runtime::Job {
    let input = f.input(task, run, key);
    f.runs
        .claim(
            f.submit(run),
            0,
            INSTANCE.into(),
            Box::new(move |unit, session| reserve_remote_start(unit, session, input)),
        )
        .unwrap()
}

/// The transport refuses the enqueue after the commit. The report keeps the
/// typed Unsent, with the committed claim's lease, counts it apart and shows
/// no failure; the claim itself stays held exactly as `stop.rs` proves.
#[tokio::test]
async fn the_report_keeps_an_unsent_claim_on_record_and_counts_it_apart_from_failures() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    f.link.fail_submit.store(true, Release);
    let phase = production_claim(&f, &task, "run_a", "key-a")
        .await
        .wait()
        .await
        .unwrap();
    assert!(
        matches!(phase.as_ref(),
            Err(runtime::Error::Unsent { lease, reason })
                if lease.run == "run_a" && lease.epoch >= 1 && reason.contains("enqueue failed")),
        "{phase:?}"
    );
    let joined = f.runs.shutdown().await;
    let mut report = Report::workspace_pending(vec![]);
    report.include_peer(joined);
    assert_eq!((report.failed(), report.refused_sends()), (0, 1));
    assert!(
        matches!(report.peer_phases(), [Ok(p)] if Arc::ptr_eq(p, &phase)),
        "the refusal stays in the report: {:?}",
        report.peer_phases()
    );
    assert!(!report.runs_unsettled() && !report.finishes_unsettled());
    assert!(f.link.sent.lock().unwrap().is_empty(), "nothing was sent");
    assert_held(&f, "run_a").await;
    assert!(!matches!(f.key("key-a").await, KeyCheck::New));
}

/// A claims transaction that answers `Created` with a reservation that is
/// not valid commits, but the runtime does not put that claim on record as
/// intended: the phase ends in `Association`, never `Unsent`. The report
/// counts it as a failure.
#[tokio::test]
async fn a_committed_claim_whose_reservation_is_not_on_record_fails_the_report() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    let input = f.input(&task, "run_a", "key-a");
    let job = f
        .runs
        .claim(
            f.submit("run_a"),
            0,
            INSTANCE.into(),
            Box::new(move |unit, session| {
                let mut created = match reserve_remote_start(unit, session, input)? {
                    Claimed::Created(created) => created,
                    other => panic!("the seeded task is claimable: {other:?}"),
                };
                created.reservation.execution_key.clear();
                Ok(Claimed::Created(created))
            }),
        )
        .unwrap();
    let phase = job.wait().await.unwrap();
    assert!(
        matches!(phase.as_ref(), Err(runtime::Error::Association)),
        "{phase:?}"
    );
    let joined = f.runs.shutdown().await;
    let mut report = Report::workspace_pending(vec![]);
    report.include_peer(joined);
    assert_eq!((report.failed(), report.refused_sends()), (1, 0));
    assert!(f.link.sent.lock().unwrap().is_empty(), "nothing was sent");
    // The rows did commit; what is not on record is a reservation the
    // runtime accepts, so the key stays closed and the claim is not a refusal.
    assert_eq!(f.durable().await.runs.len(), 1);
    assert_eq!(
        runtime::test_support::retained(&f.runs, ALIAS, "run_a"),
        (false, true, false)
    );
}

/// The transport unwinds at the enqueue after the commit: the joined phase
/// is the panic, not a typed result. The claim is on record, but no refusal
/// was ever typed, so the report counts the lost join as a failure.
#[tokio::test]
async fn an_unwind_at_the_enqueue_after_the_commit_is_a_lost_join_that_fails_the_report() {
    let f = fixture().await;
    let task = f.seed("tsk_a", |_| {}).await;
    f.link.panic_submit.store(true, Release);
    let job = production_claim(&f, &task, "run_a", "key-a").await;
    assert!(matches!(job.wait().await, Err(runtime::Error::Stopped)));
    let joined = f.runs.shutdown().await;
    assert!(
        matches!(joined.as_slice(), [Err(join)] if join.is_panic()),
        "{joined:?}"
    );
    let mut report = Report::workspace_pending(vec![]);
    report.include_peer(joined);
    assert_eq!((report.failed(), report.refused_sends()), (1, 0));
    assert!(f.link.sent.lock().unwrap().is_empty());
    assert_held(&f, "run_a").await;
}
