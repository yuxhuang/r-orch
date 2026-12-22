use std::{path::Path, sync::Arc};

use orch_core::store::{
    Caller, Lane, Principal, Storage, StorageExt, StoreError,
    events::{AppendResult, EventGap, SequencedEvent},
    leases::{ClaimOutcome, NewLease},
};
use orch_domain::{RunEvent, RunEventType};
use orch_engine::run_events::RunEventSequence;
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
    storage::v2::FileStorage,
};

const MAX_SEQUENCE: u64 = i64::MAX as u64;

fn event(text: &str) -> RunEvent {
    RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: RunEventType::AgentOutput,
        data: serde_json::json!({ "text": text }),
    }
}

#[test]
fn interleaved_runs_each_start_at_one() {
    let mut first = RunEventSequence::resume(0, 0, 0);
    let mut second = RunEventSequence::resume(0, 0, 0);
    for (counter, text, seq) in [(&mut first, "first", 1), (&mut second, "second", 1)] {
        assert_eq!(
            counter.handover(event(text)).unwrap(),
            SequencedEvent {
                seq,
                event: event(text)
            }
        );
    }
    assert_eq!(first.handover(event("third")).unwrap().seq, 2);
    assert_eq!(first.handover(event("fourth")).unwrap().seq, 3);
    assert_eq!(second.handover(event("fifth")).unwrap().seq, 2);
}

#[test]
fn restart_uses_the_highest_of_all_three_sources() {
    for (event_high, gap_end, stop_high, next) in [
        (10, 4, 6, 11),
        (4, 10, 6, 11),
        (4, 6, 10, 11),
        (10, 10, 10, 11),
    ] {
        let mut counter = RunEventSequence::resume(event_high, gap_end, stop_high);
        assert_eq!(counter.handover(event("resumed")).unwrap().seq, next);
        assert_eq!(counter.handover(event("following")).unwrap().seq, next + 1);
    }
}

#[test]
fn exhaustion_preserves_the_event_without_reusing_a_sequence() {
    for (event_high, gap_end, stop_high) in [
        (MAX_SEQUENCE - 1, 0, 0),
        (0, MAX_SEQUENCE - 1, 0),
        (0, 0, MAX_SEQUENCE - 1),
    ] {
        let mut counter = RunEventSequence::resume(event_high, gap_end, stop_high);
        assert_eq!(
            counter.handover(event("last")).unwrap().seq,
            i64::MAX as u64
        );
        assert_eq!(counter.handover(event("refused")), Err(event("refused")));
        assert_eq!(
            counter.handover(event("still full")),
            Err(event("still full"))
        );
    }
    for (event_high, gap_end, stop_high) in [
        (MAX_SEQUENCE, 0, 0),
        (0, MAX_SEQUENCE, 0),
        (0, 0, MAX_SEQUENCE),
        (0, 0, u64::MAX),
    ] {
        let mut counter = RunEventSequence::resume(event_high, gap_end, stop_high);
        assert_eq!(
            counter.handover(event("full on restart")),
            Err(event("full on restart"))
        );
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

fn sqlite(path: &Path) -> SqliteStorage {
    let data = DataDir::acquire(
        &path.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
}

async fn append_and_retry(storage: &dyn Storage) {
    let lease = storage
        .transaction(owner(), Lane::Claims, |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "task".into(),
                    agent: "agent".into(),
                    run: "run".into(),
                },
                0,
            )?
            else {
                panic!("fresh fixture claim is blocked");
            };
            Ok(lease)
        })
        .await
        .unwrap();

    let mut sequence = RunEventSequence::resume(0, 0, 0);
    let first = sequence.handover(event("first")).unwrap();
    let second = sequence.handover(event("second")).unwrap();
    assert_eq!((first.seq, second.seq), (1, 2));
    let batch = vec![first, second];

    for attempt in 0..3 {
        let pending = batch.clone();
        let lineage = lease.lineage.clone();
        let result = storage
            .transaction(owner(), Lane::Events, move |unit| {
                let result = unit.append_events("run", &lineage, lease.epoch, &pending)?;
                if attempt == 0 {
                    assert_eq!(
                        result,
                        AppendResult {
                            stored: 2,
                            skipped: 0
                        }
                    );
                    return Err(StoreError::InvalidEvents("fixture rollback".into()));
                }
                Ok(result)
            })
            .await;
        let snapshot = storage.read(owner()).await.unwrap();
        let rows = snapshot.read_events_tail("run", 10).await.unwrap();
        match attempt {
            0 => {
                assert!(matches!(
                    result,
                    Err(StoreError::InvalidEvents(reason)) if reason == "fixture rollback"
                ));
                assert!(rows.is_empty());
            }
            1 => {
                assert_eq!(
                    result.unwrap(),
                    AppendResult {
                        stored: 2,
                        skipped: 0
                    }
                );
                assert_eq!(rows, batch);
            }
            _ => {
                assert_eq!(
                    result.unwrap(),
                    AppendResult {
                        stored: 0,
                        skipped: 2
                    }
                );
                assert_eq!(rows, batch);
            }
        }
    }
    assert_eq!(sequence.handover(event("third")).unwrap().seq, 3);
    storage
        .transaction(owner(), Lane::Events, |unit| {
            unit.record_event_gap("run", 2, 4)
        })
        .await
        .unwrap();
}

async fn resume_from_stored_gap(storage: &dyn Storage) {
    let snapshot = storage.read(owner()).await.unwrap();
    let tail = snapshot.read_events_tail("run", 1).await.unwrap();
    assert_eq!(
        tail,
        [SequencedEvent {
            seq: 2,
            event: event("second")
        }]
    );
    let gaps = snapshot.read_event_gaps("run").await.unwrap();
    assert_eq!(
        gaps,
        [EventGap {
            after_seq: 2,
            dropped: 4
        }]
    );
    let gap_end = gaps[0].after_seq + gaps[0].dropped;
    let mut sequence = RunEventSequence::resume(tail[0].seq, gap_end, 0);
    assert_eq!(sequence.handover(event("after gap")).unwrap().seq, 7);
}

#[tokio::test]
async fn numbers_survive_rollback_retry_and_restart_on_file() {
    let root = tempfile::tempdir().unwrap();
    append_and_retry(&FileStorage::new(root.path())).await;
    resume_from_stored_gap(&FileStorage::new(root.path())).await;
}

#[tokio::test]
async fn numbers_survive_rollback_retry_and_restart_on_sqlite() {
    let root = tempfile::tempdir().unwrap();
    let storage = sqlite(root.path());
    append_and_retry(&storage).await;
    storage.close().await.unwrap();

    let storage = sqlite(root.path());
    resume_from_stored_gap(&storage).await;
    storage.close().await.unwrap();
}
