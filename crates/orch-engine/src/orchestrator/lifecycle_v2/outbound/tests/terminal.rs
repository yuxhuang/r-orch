//! The worker's terminal outcome delivered to a claim-made row: a failure with
//! budget left schedules exactly one retry, an exhausted or review outcome
//! schedules none, and each closes the lease once, acknowledges once and counts
//! one finish. Real SQLite, a scripted trusted observation.
use super::*;

/// Claim `tsk_a`, take its hint, script the worker's trusted outcome and settle
/// with a record carrying the given attempt budget. Returns the fixture.
async fn delivered(outcome: RemoteOutcome, attempt: u32, max_attempts: u32) -> Fixture {
    let f = fixture().await;
    // The claim makes attempt `attempts + 1`, which the finish must agree with.
    let task = f
        .seed("tsk_a", move |t| {
            t.max_attempts = max_attempts;
            t.attempts = attempt - 1;
        })
        .await;
    let phase = f.claim(f.input(&task, "run_a", "key-a")).await;
    let reservation = created(&phase).reservation.clone();
    bind(&f, &reservation).await;
    let mut record = finish_record(&reservation, false);
    record.policy.attempt = attempt;
    record.policy.max_attempts = max_attempts;
    hint(&f, "run_a").await;
    f.link.terminal.lock().unwrap().replace(outcome);
    let done = settle(&f, &reservation, &record).await;
    assert!(matches!(done.as_ref(), Ok(Phase::Settled)), "{done:?}");
    // One close, one acknowledgement, one finish, no lease and no Agent row.
    assert_eq!(f.link.count("closed-ack"), 1);
    assert_eq!(finished_runs(&f).await, 1);
    assert!(f.durable().await.leases.is_empty());
    assert_eq!(f.agents().await, 0);
    assert_eq!(
        reservation_state(&f, "run_a").await,
        orch_core::store::leases::restart::PeerReservationState::Closed
    );
    f
}

async fn task_status(f: &Fixture) -> TaskStatus {
    match f.task("tsk_a").await.entity {
        Entity::Task(task) => task.status,
        other => panic!("not a task: {other:?}"),
    }
}

fn failed() -> RemoteOutcome {
    RemoteOutcome::Failed {
        error: "worker agent failed".into(),
        error_kind: None,
    }
}

#[tokio::test]
async fn a_failed_terminal_with_budget_left_schedules_exactly_one_retry() {
    let f = delivered(failed(), 1, 3).await;
    assert_eq!(task_status(&f).await, TaskStatus::Retrying);
    let retries = f.durable().await.retries;
    assert!(
        matches!(retries.as_slice(), [retry]
            if retry.task == "tsk_a" && retry.attempt == 2 && retry.due_at > 1_796_000_000_000),
        "{retries:?}"
    );
}

#[tokio::test]
async fn a_failed_terminal_on_the_last_attempt_fails_the_task_with_no_retry() {
    let f = delivered(failed(), 3, 3).await;
    assert_eq!(task_status(&f).await, TaskStatus::Failed);
    assert!(f.durable().await.retries.is_empty());
}

#[tokio::test]
async fn a_review_failure_is_delivered_as_review_with_no_retry() {
    let f = delivered(
        RemoteOutcome::ReviewFailed {
            summary: "criteria not met".into(),
            review_results: vec![],
        },
        1,
        3,
    )
    .await;
    assert_eq!(task_status(&f).await, TaskStatus::Review);
    assert!(f.durable().await.retries.is_empty());
}

#[tokio::test]
async fn a_cancelled_terminal_ends_the_task_cancelled_with_no_retry() {
    let f = delivered(
        RemoteOutcome::Cancelled {
            reason: "stopped by the worker's owner".into(),
        },
        1,
        3,
    )
    .await;
    assert_eq!(task_status(&f).await, TaskStatus::Cancelled);
    assert!(f.durable().await.retries.is_empty());
}
