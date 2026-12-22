use async_trait::async_trait;
use orch_core::store::{
    Caller, Lane, Principal, Storage, StorageExt, StoreError,
    events::{EventGap, EventRead, SequencedEvent},
    fake::FakeStorage,
    leases::{ClaimOutcome, NewLease},
};
use orch_domain::{RunEvent, RunEventType};

use super::RunEventSequence;
use crate::orchestrator::lifecycle_v2::outbound::tests::fixture_open;

const MAX: u64 = i64::MAX as u64;

fn event() -> RunEvent {
    RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: RunEventType::AgentOutput,
        data: serde_json::json!({ "text": "synthetic" }),
    }
}

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

/// On the memory reference and on SQLite: `write` commits rows, and `check`
/// reads them back from later snapshots. SQLite comes from the outbound
/// fixture, since crate-graph keeps this file from naming the adapter's crate.
async fn on_both(write: impl AsyncFn(&dyn Storage), check: impl AsyncFn(&dyn Storage)) {
    let memory = FakeStorage::default();
    write(&memory).await;
    check(&memory).await;

    let fixture = fixture_open(None).await;
    write(&*fixture.storage).await;
    check(&*fixture.storage).await;
}

/// Claims `run` and appends one event at each of `seqs` under its lease.
async fn append(storage: &dyn Storage, run: &'static str, seqs: &[u64]) {
    let batch: Vec<_> = seqs
        .iter()
        .map(|&seq| SequencedEvent {
            seq,
            event: event(),
        })
        .collect();
    storage
        .transaction(owner(), Lane::Claims, move |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: format!("task-{run}"),
                    agent: format!("agent-{run}"),
                    run: run.into(),
                },
                0,
            )?
            else {
                panic!("fresh fixture claim is blocked");
            };
            unit.append_events(run, &lease.lineage, lease.epoch, &batch)
        })
        .await
        .unwrap();
}

async fn gap(storage: &dyn Storage, run: &'static str, after_seq: u64, dropped: u64) {
    storage
        .transaction(owner(), Lane::Events, move |unit| {
            unit.record_event_gap(run, after_seq, dropped)
        })
        .await
        .unwrap();
}

async fn restart(
    storage: &dyn Storage,
    run: &str,
    stop_high: u64,
) -> Result<RunEventSequence, StoreError> {
    let snapshot = storage.read(owner()).await.unwrap();
    RunEventSequence::restart(snapshot.as_ref(), run, stop_high).await
}

async fn next(storage: &dyn Storage, run: &str, stop_high: u64) -> u64 {
    let mut sequence = restart(storage, run, stop_high).await.unwrap();
    sequence.handover(event()).unwrap().seq
}

/// The one number left is given once, or none is when `left` is false.
fn assert_exhausts(mut sequence: RunEventSequence, left: bool) {
    if left {
        assert_eq!(sequence.handover(event()).unwrap().seq, MAX);
    }
    assert_eq!(sequence.handover(event()), Err(event()));
    assert_eq!(sequence.handover(event()), Err(event()));
}

fn assert_invalid<T: std::fmt::Debug>(result: Result<T, StoreError>, expected: &str) {
    assert!(
        matches!(&result, Err(StoreError::InvalidEvents(reason)) if reason == expected),
        "expected {expected:?}, got {result:?}"
    );
}

#[tokio::test]
async fn restart_continues_above_the_last_persisted_event() {
    on_both(
        async |storage| append(storage, "run", &[1, 2, 9]).await,
        async |storage| {
            assert_eq!(next(storage, "run", 0).await, 10);
            assert_eq!(next(storage, "run", 4).await, 10);
        },
    )
    .await;
}

#[tokio::test]
async fn restart_continues_above_the_greatest_inclusive_gap_end() {
    on_both(
        async |storage| {
            append(storage, "run", &[1, 2]).await;
            // The greatest end is neither the first nor the last row by start.
            gap(storage, "run", 5, 1).await;
            gap(storage, "run", 3, 20).await;
            gap(storage, "run", 2, 1).await;
        },
        async |storage| {
            assert_eq!(next(storage, "run", 0).await, 24);
            assert_eq!(next(storage, "run", 23).await, 24);
        },
    )
    .await;
}

#[tokio::test]
async fn restart_continues_above_a_greater_recorded_stop_high() {
    on_both(
        async |storage| {
            append(storage, "run", &[1]).await;
            gap(storage, "run", 1, 4).await;
        },
        async |storage| assert_eq!(next(storage, "run", 100).await, 101),
    )
    .await;
}

#[tokio::test]
async fn restart_takes_nothing_from_another_run() {
    on_both(
        async |storage| {
            append(storage, "run", &[1, 2]).await;
            append(storage, "other", &[50]).await;
            gap(storage, "other", 100, 5).await;
        },
        async |storage| {
            assert_eq!(next(storage, "run", 0).await, 3);
            assert_eq!(next(storage, "other", 0).await, 106);
            assert_eq!(next(storage, "absent", 0).await, 1);
            assert_eq!(next(storage, "absent", 9).await, 10);
        },
    )
    .await;
}

#[tokio::test]
async fn restart_exhausts_at_the_largest_sequence_without_wrapping() {
    on_both(
        async |storage| {
            gap(storage, "one-left", MAX - 6, 5).await;
            gap(storage, "full-gap", MAX - 5, 5).await;
            append(storage, "full-event", &[MAX]).await;
        },
        async |storage| {
            for (run, stop_high, left) in [
                ("one-left", 0, true),
                ("full-gap", 0, false),
                ("full-event", 0, false),
                ("absent", MAX - 1, true),
                ("absent", MAX, false),
            ] {
                assert_exhausts(restart(storage, run, stop_high).await.unwrap(), left);
            }
        },
    )
    .await;
}

#[tokio::test]
async fn restart_refuses_a_stop_high_above_the_largest_sequence() {
    on_both(
        async |_| {},
        async |storage| {
            for stop_high in [MAX + 1, u64::MAX] {
                assert_invalid(
                    restart(storage, "run", stop_high).await,
                    "recorded stop high is out of range",
                );
            }
        },
    )
    .await;
}

/// The memory reference keeps a range that SQLite cannot hold, so this stored
/// row exists there only.
#[tokio::test]
async fn restart_refuses_a_stored_gap_end_above_the_largest_sequence() {
    let storage = FakeStorage::default();
    gap(&storage, "run", MAX, 1).await;
    assert_invalid(restart(&storage, "run", 0).await, "gap end is out of range");
}

/// Answers that the stores refuse to persist. `None` is a failed read.
struct Answers {
    tail: Option<Vec<u64>>,
    gaps: Option<Vec<(u64, u64)>>,
}

#[async_trait]
impl EventRead for Answers {
    async fn read_events(
        &self,
        _: &str,
        _: u64,
        _: usize,
    ) -> Result<Vec<SequencedEvent>, StoreError> {
        unreachable!("a restart does not page the run's events")
    }

    async fn read_events_tail(
        &self,
        _: &str,
        count: usize,
    ) -> Result<Vec<SequencedEvent>, StoreError> {
        assert_eq!(count, 1);
        let Some(tail) = &self.tail else {
            return Err(StoreError::InvalidEvents("tail read failed".into()));
        };
        Ok(tail
            .iter()
            .map(|&seq| SequencedEvent {
                seq,
                event: event(),
            })
            .collect())
    }

    async fn read_event_gaps(&self, _: &str) -> Result<Vec<EventGap>, StoreError> {
        let Some(gaps) = &self.gaps else {
            return Err(StoreError::InvalidEvents("gap read failed".into()));
        };
        Ok(gaps
            .iter()
            .map(|&(after_seq, dropped)| EventGap { after_seq, dropped })
            .collect())
    }
}

#[tokio::test]
async fn restart_takes_the_greatest_end_of_unsorted_gaps() {
    let answers = Answers {
        tail: Some(vec![2]),
        gaps: Some(vec![(30, 1), (3, 40), (5, 1)]),
    };
    let mut sequence = RunEventSequence::restart(&answers, "run", 0).await.unwrap();
    assert_eq!(sequence.handover(event()).unwrap().seq, 44);
}

#[tokio::test]
async fn restart_refuses_rows_outside_their_bounds() {
    for seq in [0, MAX + 1] {
        let answers = Answers {
            tail: Some(vec![seq]),
            gaps: Some(Vec::new()),
        };
        assert_invalid(
            RunEventSequence::restart(&answers, "run", 0).await,
            "last event sequence is out of range",
        );
    }
    for (bad, reason) in [
        ((7, 0), "gap is empty"),
        ((MAX, 1), "gap end is out of range"),
        ((u64::MAX, 1), "gap end is out of range"),
        ((1, u64::MAX), "gap end is out of range"),
    ] {
        // A good row first: nothing is kept from a partly read set.
        let answers = Answers {
            tail: Some(vec![2]),
            gaps: Some(vec![(2, 3), bad]),
        };
        assert_invalid(RunEventSequence::restart(&answers, "run", 0).await, reason);
    }
}

#[tokio::test]
async fn restart_returns_the_error_of_a_failed_read() {
    for (tail, gaps, reason) in [
        (None, Some(Vec::new()), "tail read failed"),
        (Some(Vec::new()), None, "gap read failed"),
        (Some(vec![8]), None, "gap read failed"),
    ] {
        let answers = Answers { tail, gaps };
        assert_invalid(RunEventSequence::restart(&answers, "run", 50).await, reason);
    }
}
