use std::{path::Path, sync::Arc};

use orch_core::store::{
    Caller, Lane, Principal, Storage, StorageExt, StoreError,
    events::{
        AppendResult, EventGap, EventTail, PruneResult, SequencedEvent, read_event_tail_with_gaps,
    },
    leases::{ClaimOutcome, NewLease},
};
use orch_domain::{RunEvent, RunEventType};
use orch_engine::run_events::RunEventSequence;
use orch_infra::{
    blob::{BlobHash, DiskBlobStore},
    data_dir::{
        DataDir, Holder, LockKind,
        stop_record::{self, StopRange},
    },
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

fn data_dir(path: &Path) -> DataDir {
    DataDir::acquire(
        &path.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap()
}

fn sqlite(path: &Path) -> SqliteStorage {
    SqliteStorage::open(Arc::new(data_dir(path)), StorageOptions::default()).unwrap()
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

async fn persist_tail_fixture(
    storage: &SqliteStorage,
    caller: Caller,
    run: &'static str,
    events: Vec<SequencedEvent>,
    gaps: &'static [(u64, u64)],
) {
    let lease = storage
        .transaction(caller.clone(), Lane::Claims, move |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: run.into(),
                    agent: run.into(),
                    run: run.into(),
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
    let lineage = lease.lineage.clone();
    storage
        .transaction(caller.clone(), Lane::Events, move |unit| {
            let result = unit.append_events(run, &lineage, lease.epoch, &events)?;
            assert_eq!(result.stored, events.len());
            for &(after_seq, dropped) in gaps {
                unit.record_event_gap(run, after_seq, dropped)?;
            }
            Ok(())
        })
        .await
        .unwrap();
    storage
        .transaction(caller, Lane::Claims, move |unit| {
            unit.release_lease(run, &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await
        .unwrap();
}

fn row(seq: u64, text: &str) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: event(text),
    }
}

#[tokio::test]
async fn persisted_event_tail_and_range_respect_row_bounds() {
    let root = tempfile::tempdir().unwrap();
    let storage = sqlite(root.path());
    let events = (1..=1_001)
        .map(|seq| row(seq, "bounded"))
        .collect::<Vec<_>>();
    persist_tail_fixture(&storage, owner(), "run", events.clone(), &[]).await;

    let snapshot = storage.read(owner()).await.unwrap();
    // The upper bound accepts 1,000 rows even though another row exists.
    let page = snapshot.read_events("run", 0, 1_000).await.unwrap();
    assert_eq!(page, events[..1_000]);
    assert_eq!(
        snapshot
            .read_events("run", page.last().unwrap().seq, 1_000)
            .await
            .unwrap(),
        events[1_000..],
    );
    assert!(
        snapshot
            .read_events("run", 1_001, 1)
            .await
            .unwrap()
            .is_empty()
    );
    let tail = read_event_tail_with_gaps(snapshot.as_ref(), "run", 1_000)
        .await
        .unwrap();
    assert_eq!(tail.events, events[1..]);
    assert!(tail.gaps.is_empty());

    for invalid in [0, 1_001] {
        assert!(matches!(
            snapshot.read_events("run", 0, invalid).await,
            Err(StoreError::InvalidEvents(_)),
        ));
    }
    assert!(matches!(
        read_event_tail_with_gaps(snapshot.as_ref(), "run", 1_001).await,
        Err(StoreError::InvalidEvents(_)),
    ));
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn persisted_tail_and_gaps_share_a_snapshot_through_prune_and_reopen() {
    let root = tempfile::tempdir().unwrap();
    let storage = sqlite(root.path());
    let other = Caller {
        project: "other".into(),
        ..owner()
    };
    let last = row(7, "target");
    persist_tail_fixture(
        &storage,
        owner(),
        "run",
        vec![
            last.clone(),
            row(1, "target"),
            row(4, "target"),
            row(5, "target"),
        ],
        &[(5, 1), (1, 2)],
    )
    .await;
    persist_tail_fixture(
        &storage,
        other.clone(),
        "run",
        vec![row(7, "other project")],
        &[(2, 4)],
    )
    .await;
    persist_tail_fixture(
        &storage,
        owner(),
        "another",
        vec![row(7, "other run")],
        &[(4, 2)],
    )
    .await;

    let original_gaps = vec![
        EventGap {
            after_seq: 1,
            dropped: 2,
        },
        EventGap {
            after_seq: 5,
            dropped: 1,
        },
    ];
    let mut final_gaps = original_gaps.clone();
    final_gaps.push(EventGap {
        after_seq: 7,
        dropped: 3,
    });
    let before = storage.read(owner()).await.unwrap();
    let original_tail = [row(4, "target"), row(5, "target"), last.clone()];
    let first = read_event_tail_with_gaps(before.as_ref(), "run", 3)
        .await
        .unwrap();
    assert_eq!(first.events, original_tail);
    assert_eq!(first.gaps, original_gaps);

    let partial = storage
        .transaction(owner(), Lane::Maintenance, |unit| {
            let pruned = unit.prune_events("run", 3)?;
            unit.record_event_gap("run", 7, 3)?;
            Ok(pruned)
        })
        .await
        .unwrap();
    assert_eq!(
        partial,
        PruneResult {
            deleted: 3,
            complete: false
        }
    );

    let pinned = read_event_tail_with_gaps(before.as_ref(), "run", 3)
        .await
        .unwrap();
    assert_eq!(pinned, first);
    drop(before);

    let snapshot = storage.read(owner()).await.unwrap();
    let partial = read_event_tail_with_gaps(snapshot.as_ref(), "run", 3)
        .await
        .unwrap();
    assert_eq!(partial.events, [last]);
    assert_eq!(partial.gaps, final_gaps);
    let zero = read_event_tail_with_gaps(snapshot.as_ref(), "run", 0)
        .await
        .unwrap();
    assert!(zero.events.is_empty());
    assert_eq!(zero.gaps, final_gaps);
    let absent = read_event_tail_with_gaps(snapshot.as_ref(), "absent", 3)
        .await
        .unwrap();
    assert!(absent.events.is_empty());
    assert!(absent.gaps.is_empty());
    drop(snapshot);

    let pruned = storage
        .transaction(owner(), Lane::Maintenance, |unit| {
            unit.prune_events("run", 3)
        })
        .await
        .unwrap();
    assert_eq!(
        pruned,
        PruneResult {
            deleted: 1,
            complete: true
        }
    );
    let snapshot = storage.read(owner()).await.unwrap();
    let empty = read_event_tail_with_gaps(snapshot.as_ref(), "run", 3)
        .await
        .unwrap();
    assert!(empty.events.is_empty());
    assert_eq!(empty.gaps, final_gaps);
    drop(snapshot);
    storage.close().await.unwrap();

    let storage = sqlite(root.path());
    for (caller, run, expected) in [
        (owner(), "run", empty),
        (
            owner(),
            "another",
            EventTail {
                events: vec![row(7, "other run")],
                gaps: vec![EventGap {
                    after_seq: 4,
                    dropped: 2,
                }],
            },
        ),
        (
            other,
            "run",
            EventTail {
                events: vec![row(7, "other project")],
                gaps: vec![EventGap {
                    after_seq: 2,
                    dropped: 4,
                }],
            },
        ),
    ] {
        let snapshot = storage.read(caller).await.unwrap();
        assert_eq!(
            read_event_tail_with_gaps(snapshot.as_ref(), run, 3)
                .await
                .unwrap(),
            expected
        );
    }
    storage.close().await.unwrap();
}

/// An event serialized well past the 64 KiB inline limit. Every line carries its
/// position and a two-byte character, so shortened or reordered bytes differ.
fn blob_row(seq: u64, label: &str) -> SequencedEvent {
    let text: String = (0..6_000)
        .map(|line| format!("{label} {line:05} \u{e9}\n"))
        .collect();
    row(seq, &text)
}

/// Inline and blob-backed events on both sides of the loss `(3, 5]`. Pruning
/// three rows removes the first blob and leaves the second one as the survivor.
fn mixed_events() -> Vec<SequencedEvent> {
    vec![
        row(1, "first"),
        blob_row(2, "pruned"),
        row(3, "third"),
        blob_row(6, "kept"),
        row(7, "seventh"),
    ]
}

const MIXED_GAP: EventGap = EventGap {
    after_seq: 3,
    dropped: 2,
};

/// Stores `events` out of order and proves that both large ones reached the blob store.
async fn persist_mixed_events(root: &Path, events: &[SequencedEvent]) {
    let storage = sqlite(root);
    let appended = [4, 1, 3, 0, 2].map(|index| events[index].clone());
    persist_tail_fixture(&storage, owner(), "run", appended.into(), &[(3, 2)]).await;
    storage.close().await.unwrap();

    let data = data_dir(root);
    let blobs = DiskBlobStore::open(data.root()).unwrap();
    for large in [&events[1], &events[3]] {
        let bytes = serde_json::to_vec(&large.event).unwrap();
        assert_eq!(blobs.get(&BlobHash::of(&bytes)).unwrap(), bytes);
    }
}

async fn prune_three_rows(storage: &SqliteStorage) {
    let pruned = storage
        .transaction(owner(), Lane::Maintenance, |unit| {
            unit.prune_events("run", 3)
        })
        .await
        .unwrap();
    assert_eq!(
        pruned,
        PruneResult {
            deleted: 3,
            complete: false
        }
    );
}

#[tokio::test]
async fn pinned_read_keeps_pruned_payloads_and_release_leaves_only_the_blob_survivor() {
    let root = tempfile::tempdir().unwrap();
    let events = mixed_events();
    persist_mixed_events(root.path(), &events).await;
    let storage = sqlite(root.path());

    let before = storage.read(owner()).await.unwrap();
    // Fix the snapshot without loading any payload before the prune.
    assert_eq!(before.read_event_gaps("run").await.unwrap(), [MIXED_GAP]);
    prune_three_rows(&storage).await;
    assert_eq!(
        before.read_events("run", 0, 1_000).await.unwrap(),
        events,
        "pinned read after the prune committed"
    );
    assert_eq!(
        before.read_events("run", 2, 2).await.unwrap(),
        events[2..4],
        "pinned range across the gap"
    );
    assert_eq!(before.read_event_gaps("run").await.unwrap(), [MIXED_GAP]);
    drop(before);

    let retained = EventTail {
        events: events[3..].to_vec(),
        gaps: vec![MIXED_GAP],
    };
    let released = storage.read(owner()).await.unwrap();
    assert_eq!(
        read_event_tail_with_gaps(released.as_ref(), "run", 1_000)
            .await
            .unwrap(),
        retained,
        "new read after release"
    );
    drop(released);
    storage.close().await.unwrap();

    let storage = sqlite(root.path());
    let reopened = storage.read(owner()).await.unwrap();
    assert_eq!(
        read_event_tail_with_gaps(reopened.as_ref(), "run", 1_000)
            .await
            .unwrap(),
        retained,
        "read after reopen"
    );
    drop(reopened);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn resume_after_prune_and_reopen_neither_repeats_nor_loses_the_blob_survivor() {
    let root = tempfile::tempdir().unwrap();
    let events = mixed_events();
    persist_mixed_events(root.path(), &events).await;
    let storage = sqlite(root.path());
    prune_three_rows(&storage).await;
    storage.close().await.unwrap();

    let storage = sqlite(root.path());
    let snapshot = storage.read(owner()).await.unwrap();
    // A reader that stopped before, on or inside the pruned range and the gap.
    for cursor in [0, 2, 3, 4, 5] {
        assert_eq!(
            snapshot.read_events("run", cursor, 1_000).await.unwrap(),
            events[3..],
            "resume after {cursor}"
        );
    }
    assert_eq!(
        snapshot.read_events("run", 6, 1_000).await.unwrap(),
        events[4..],
        "resume after the blob survivor"
    );
    let first = snapshot.read_events("run", 0, 1).await.unwrap();
    assert_eq!(
        first,
        events[3..4],
        "first page contains only the blob survivor"
    );

    let second = snapshot.read_events("run", first[0].seq, 1).await.unwrap();
    assert_eq!(
        second,
        events[4..5],
        "second page contains only the inline survivor"
    );

    let end = snapshot.read_events("run", second[0].seq, 1).await.unwrap();
    assert!(end.is_empty(), "no events after the second page");
    assert_eq!(snapshot.read_event_gaps("run").await.unwrap(), [MIXED_GAP]);
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn numbers_resume_above_the_highs_of_a_stop_record_after_reopen() {
    let root = tempfile::tempdir().unwrap();
    let storage = sqlite(root.path());
    append_and_retry(&storage).await;
    // Another claim of the same project reports the database's lineage.
    let lineage = storage
        .transaction(owner(), Lane::Claims, |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "other".into(),
                    agent: "other".into(),
                    run: "other".into(),
                },
                0,
            )?
            else {
                panic!("fresh fixture claim is blocked");
            };
            Ok(lease.lineage)
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
    drop(storage);

    // Numbers 7 to 9 were given and left only in the stop record.
    let data = data_dir(root.path());
    stop_record::publish(
        data.root(),
        &lineage,
        vec![StopRange {
            project: "p".into(),
            run: "run".into(),
            first: 7,
            last: 9,
        }],
    )
    .unwrap();
    drop(data);

    let data = data_dir(root.path());
    let record = stop_record::load(data.root(), &lineage)
        .unwrap()
        .record
        .expect("the published record");
    drop(data);
    let storage = sqlite(root.path());
    let snapshot = storage.read(owner()).await.unwrap();
    for (stop_high, next) in [(record.recorded_high("p", "run"), 10), (0, 7)] {
        let mut sequence = RunEventSequence::restart(snapshot.as_ref(), "run", stop_high)
            .await
            .unwrap();
        assert_eq!(sequence.handover(event("resumed")).unwrap().seq, next);
    }
    drop(snapshot);
    storage.close().await.unwrap();
}
