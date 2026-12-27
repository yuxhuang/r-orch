//! The first production event submission through the public API only: what the
//! collector of T16 calls. Faults and the exact transaction shapes are proved in
//! the crate's own tests (`sqlite::events::tests::producer`), which can reach the
//! writer's fault seams; this file proves the path is reachable and exact from
//! outside the crate, on a real private database.
use orch_core::store::events::{AppendResult, SequencedEvent};
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{Caller, Lane, Principal, Storage, StorageExt};
use orch_domain::{RunEvent, RunEventType};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    CustodyRefused, EventBatch, EventProducer, EventProducerOptions, MaskedEvent, ProducerHeld,
    SqliteStorage, StorageOptions, TransactionReport,
};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

fn owner() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    }
}

fn event(seq: u64) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: "2026-01-01T00:00:00.000Z".into(),
            event_type: RunEventType::AgentOutput,
            data: serde_json::json!({ "seq": seq }),
        },
    }
}

/// A real private database with nothing on it yet.
fn storage() -> (tempfile::TempDir, SqliteStorage) {
    let root = tempfile::tempdir().unwrap();
    let data = Arc::new(
        DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap(),
    );
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    (root, storage)
}

struct Fixture {
    _root: tempfile::TempDir,
    storage: SqliteStorage,
    reports: Arc<Mutex<Vec<TransactionReport>>>,
    producer: EventProducer,
}

impl Fixture {
    fn new() -> Self {
        let (root, storage) = storage();
        let reports = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&reports);
        // A clock that never moves leaves the 1,000 rows as the only cut; the 20 ms
        // cut has its own tests, and a slow build must not change where this ends.
        let frozen = Instant::now();
        let producer = EventProducer::try_new(
            storage.clone(),
            EventProducerOptions {
                now: Arc::new(move || frozen),
                observer: Some(Arc::new(move |report| {
                    sink.lock().unwrap().push(report.clone());
                })),
                ..EventProducerOptions::default()
            },
        )
        .unwrap();
        Self {
            _root: root,
            storage,
            reports,
            producer,
        }
    }

    async fn batch(&self, run: &str, seqs: std::ops::RangeInclusive<u64>) -> EventBatch {
        let (task, agent, name) = (format!("t-{run}"), format!("a-{run}"), run.to_owned());
        let (lineage, epoch) = self
            .storage
            .transaction(owner(), Lane::Claims, move |unit| {
                match unit.claim_lease(
                    &NewLease {
                        task,
                        agent,
                        run: name,
                    },
                    0,
                )? {
                    ClaimOutcome::Granted(lease) => Ok((lease.lineage, lease.epoch)),
                    ClaimOutcome::Held(lease) => panic!("held: {lease:?}"),
                }
            })
            .await
            .unwrap();
        EventBatch {
            caller: owner(),
            run: run.into(),
            lineage,
            epoch,
            events: seqs.map(event).map(MaskedEvent::mask).collect(),
        }
    }
}

#[tokio::test]
async fn collector_batches_of_several_runs_reach_storage_exactly_once_and_in_order() {
    let fx = Fixture::new();
    let batches = [
        fx.batch("run-a", 1..=300).await,
        fx.batch("run-b", 1..=300).await,
        fx.batch("run-c", 1..=500).await,
    ];
    let submissions: Vec<_> = batches
        .into_iter()
        .map(|batch| fx.producer.submit(batch).unwrap())
        .collect();
    let mut answers = Vec::new();
    for submission in submissions {
        answers.push(submission.await.unwrap());
    }
    let whole = |n| AppendResult {
        stored: n,
        skipped: 0,
    };
    assert_eq!(answers, [whole(300), whole(300), whole(500)]);
    let snapshot = fx.storage.read(owner()).await.unwrap();
    for (run, n) in [("run-a", 300), ("run-b", 300), ("run-c", 500)] {
        let stored = snapshot.read_events(run, 0, 1000).await.unwrap();
        assert_eq!(stored, (1..=n).map(event).collect::<Vec<_>>(), "{run}");
    }
    let reports = fx.reports.lock().unwrap().clone();
    let rows: u64 = reports.iter().map(|r| r.accounting.rows).sum();
    assert_eq!(
        rows, 1100,
        "every event is one row, and none is written twice"
    );
    assert!(reports.iter().all(|r| r.accounting.rows <= 1000));
    fx.producer.flush().await;
}

#[tokio::test]
async fn a_batch_over_the_row_bound_commits_in_order_with_its_tail_in_the_next_transaction() {
    let fx = Fixture::new();
    let batch = fx.batch("run", 1..=1001).await;
    let answer = fx.producer.submit(batch).unwrap().await.unwrap();
    assert_eq!(
        answer,
        AppendResult {
            stored: 1001,
            skipped: 0
        }
    );
    let shape: Vec<_> = fx
        .reports
        .lock()
        .unwrap()
        .iter()
        .map(|r| (r.events, r.accounting.rows))
        .collect();
    assert_eq!(shape, [(1000, 1000), (1, 1)]);
    let snapshot = fx.storage.read(owner()).await.unwrap();
    assert_eq!(
        snapshot.read_events("run", 1000, 10).await.unwrap(),
        vec![event(1001)]
    );
}

fn another(storage: &SqliteStorage) -> Result<EventProducer, ProducerHeld> {
    EventProducer::try_new(storage.clone(), EventProducerOptions::default())
}

/// The writer has one producer, whichever handle and whichever constructor
/// asks, and no other once that one has stopped.
#[tokio::test]
async fn a_second_producer_is_refused_in_either_construction_order() {
    let fx = Fixture::new();
    let handle = fx.storage.clone();
    for storage in [&fx.storage, &handle] {
        assert_eq!(another(storage).err(), Some(ProducerHeld));
        assert!(matches!(
            storage.custody_owner(),
            Err(CustodyRefused::ProducerHeld(ProducerHeld))
        ));
    }
    // The refusals started nothing and left the first one as it was.
    let batch = fx.batch("run", 1..=1).await;
    let answer = fx.producer.submit(batch).unwrap().await.unwrap();
    assert_eq!((answer.stored, answer.skipped), (1, 0));

    let Fixture {
        _root,
        storage: used,
        producer,
        ..
    } = fx;
    producer.close().await;
    for storage in [&used, &handle] {
        assert_eq!(another(storage).err(), Some(ProducerHeld));
        assert!(matches!(
            storage.custody_owner(),
            Err(CustodyRefused::ProducerHeld(ProducerHeld))
        ));
    }

    // The other order, on a storage of its own: the storage's owner first.
    let (_second_root, second) = storage();
    let handle = second.clone();
    let owner = second.custody_owner().unwrap();
    assert!(std::ptr::eq(owner, handle.custody_owner().unwrap()));
    assert_eq!(another(&second).err(), Some(ProducerHeld));
    assert_eq!(another(&handle).err(), Some(ProducerHeld));

    assert!(owner.close(Instant::now() + Duration::from_secs(30)).await);
    assert_eq!(another(&second).err(), Some(ProducerHeld));
    assert_eq!(another(&handle).err(), Some(ProducerHeld));
}

/// Dropping a producer stops it. Its task still answers what waited, and the
/// place stays taken.
#[tokio::test]
async fn a_dropped_producer_drains_and_keeps_its_place() {
    let fx = Fixture::new();
    let batch = fx.batch("run", 1..=3).await;
    let Fixture {
        _root,
        storage,
        producer,
        ..
    } = fx;
    let submission = producer.submit(batch).unwrap();
    drop(producer);
    // This runtime has one thread, so the task has not run since the drop.
    assert_eq!(another(&storage).err(), Some(ProducerHeld));

    let answer = tokio::time::timeout(Duration::from_secs(30), submission)
        .await
        .expect("the dropped producer never answered");
    assert_eq!(answer.unwrap().stored, 3);
    assert_eq!(another(&storage).err(), Some(ProducerHeld));
}

/// A producer whose runtime goes away has not drained: the writer takes no
/// other one, then or after it is closed. A storage opened anew does.
#[test]
fn a_producer_dropped_with_its_runtime_keeps_its_place() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let (_root, storage) = storage();
    let first = runtime();
    let producer = {
        let _inside = first.enter();
        another(&storage).unwrap()
    };
    drop(first);

    let second = runtime();
    let _inside = second.enter();
    assert_eq!(another(&storage).err(), Some(ProducerHeld));
    second.block_on(producer.close());
    assert_eq!(another(&storage).err(), Some(ProducerHeld));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_attempts_leave_one_producer() {
    let runtime = tokio::runtime::Handle::current();
    for _ in 0..8 {
        let (_root, storage) = storage();
        let barrier = Arc::new(Barrier::new(8));
        let attempts: Vec<_> = (0..8)
            .map(|turn| {
                let (storage, barrier) = (storage.clone(), barrier.clone());
                let runtime = runtime.clone();
                std::thread::spawn(move || {
                    let _inside = runtime.enter();
                    barrier.wait();
                    if turn % 2 == 0 {
                        (another(&storage).ok(), None)
                    } else {
                        let owner = storage.custody_owner().ok();
                        (None, owner.map(|owner| std::ptr::from_ref(owner).addr()))
                    }
                })
            })
            .collect();
        let (producers, owners): (Vec<_>, Vec<_>) = attempts
            .into_iter()
            .map(|attempt| attempt.join().unwrap())
            .unzip();
        let producers: Vec<_> = producers.into_iter().flatten().collect();
        let owners: Vec<_> = owners.into_iter().flatten().collect();
        // One standalone producer and no owner, or the one owner for all who
        // asked for it and no standalone producer.
        match producers.len() {
            1 => assert!(owners.is_empty()),
            0 => {
                assert_eq!(owners.len(), 4);
                assert!(owners.windows(2).all(|pair| pair[0] == pair[1]));
            }
            many => panic!("{many} producers on one writer"),
        }
        for producer in producers {
            producer.close().await;
        }
    }
}
