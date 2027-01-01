use super::*;
use orch_core::store::{CommitEvidence, ConfigEntry, Principal};
use std::sync::atomic::AtomicUsize;

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn entity(id: &str) -> Entity {
    Entity::Config(ConfigEntry {
        key: id.into(),
        value: "value".into(),
    })
}
struct RowEvidence {
    key: &'static str,
    calls: AtomicUsize,
}
#[async_trait]
impl CommitEvidence for RowEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(snapshot.caller(), &caller());
        Ok(snapshot.get(EntityKind::Config, self.key).await?.is_some())
    }
}
fn evidence(key: &'static str) -> Arc<RowEvidence> {
    Arc::new(RowEvidence {
        key,
        calls: AtomicUsize::new(0),
    })
}
fn sql(code: i32) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(code), None)
}
fn unknown_options(committed: bool, code: i32) -> StorageOptions {
    let mut once = true;
    StorageOptions {
        writer_setup: Some(Box::new(|conn| {
            conn.rollback_hook(None::<fn()>).unwrap();
        })),
        writer_commit_probe: Some(Box::new(move |tx| {
            if !once {
                return None;
            }
            once = false;
            tx.execute_batch(if committed { "COMMIT" } else { "ROLLBACK" })
                .unwrap();
            Some(Err(sql(code)))
        })),
        snapshot_idle: Duration::from_secs(3600),
        ..Default::default()
    }
}

#[tokio::test]
async fn sqlite_daemon_write_unknown_commit_that_did_not_happen_returns_a_known_noncommit() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), unknown_options(false, 10)).unwrap();
    let proof = evidence("first");
    let calls = Arc::new(AtomicUsize::new(0));
    for (id, should_commit) in [("first", false), ("second", true)] {
        let count = calls.clone();
        let result = storage
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(move |unit| {
                    count.fetch_add(1, Ordering::SeqCst);
                    unit.create(entity(id)).map(|_| ())
                }),
                proof.clone(),
            )
            .await;
        assert_eq!(result.is_ok(), should_commit);
        if !should_commit {
            assert!(matches!(result, Err(StoreError::Backend(_))));
        }
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .get(EntityKind::Config, id)
                .await
                .unwrap()
                .is_some(),
            should_commit
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(proof.calls.load(Ordering::SeqCst), 1);
    assert!(!storage.failure_state().claims_suppressed());
    storage.close().await.unwrap();
}

struct BlockEvidence {
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Notify,
    released: AtomicBool,
    calls: AtomicUsize,
    key: &'static str,
    kind: EntityKind,
    staged_revision: Mutex<Option<Revision>>,
}
impl BlockEvidence {
    fn new(key: &'static str) -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Notify::new(),
            released: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            key,
            kind: EntityKind::Config,
            staged_revision: Mutex::new(None),
        })
    }
    fn run(key: &'static str) -> Arc<Self> {
        Arc::new(Self {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Notify::new(),
            released: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            key,
            kind: EntityKind::Run,
            staged_revision: Mutex::new(None),
        })
    }
    async fn entered(&self) {
        self.entered.acquire().await.unwrap().forget();
    }
    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }
}
#[async_trait]
impl CommitEvidence for BlockEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.add_permits(1);
        loop {
            let ready = self.release.notified();
            if self.released.load(Ordering::SeqCst) {
                break;
            }
            ready.await;
        }
        let row = snapshot.get(self.kind, self.key).await?;
        if let Some(staged) = *self.staged_revision.lock().unwrap() {
            assert_eq!(
                row.as_ref().map(|row| row.revision),
                Some(staged),
                "the evidence must read the callback's final staged Run revision"
            );
        }
        Ok(row.is_some())
    }
}
fn spawn_write(
    storage: &SqliteStorage,
    id: &'static str,
    proof: Arc<dyn CommitEvidence>,
    calls: Arc<AtomicUsize>,
) -> tokio::task::JoinHandle<store::Result<()>> {
    let storage = storage.clone();
    tokio::spawn(async move {
        storage
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(move |unit| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    unit.create(entity(id)).map(|_| ())
                }),
                proof,
            )
            .await
    })
}
async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("test barrier or operation did not finish")
}

async fn parked(storage: &SqliteStorage) {
    let owner = storage.owner.clone();
    bounded(tokio::task::spawn_blocking(move || {
        owner.writer.wait_for_park_test()
    }))
    .await
    .unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_unknown_commit_that_happened_is_settled_past_the_ordinary_deadline() {
    let (_root, data) = crate::sqlite::test_data();
    let (admitted, mut admissions) = tokio::sync::mpsc::unbounded_channel();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            write_submitted_probe: Some(Arc::new(move || {
                admitted.send(()).unwrap();
            })),
            write_admission: Some(Arc::new(|now, _| Some(now - Duration::from_secs(1)))),
            ..unknown_options(true, 10)
        },
    )
    .unwrap();
    let proof = BlockEvidence::new("unknown");
    let calls = Arc::new(AtomicUsize::new(0));
    let first = spawn_write(&storage, "unknown", proof.clone(), calls.clone());
    bounded(proof.entered()).await;
    bounded(admissions.recv()).await.unwrap();
    assert!(storage.failure_state().claims_suppressed());
    assert!(!first.is_finished());
    let ordinary_calls = Arc::new(AtomicUsize::new(0));
    let ordinary_count = ordinary_calls.clone();
    let mut ordinary = Box::pin(storage.write(
        caller(),
        store::Lane::Entities,
        Box::new(move |_| {
            ordinary_count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    ));
    assert!(futures::poll!(&mut ordinary).is_pending());
    let next = spawn_write(&storage, "next", evidence("unused"), calls.clone());
    bounded(admissions.recv()).await.unwrap();
    bounded(admissions.recv()).await.unwrap();
    parked(&storage).await;
    assert!(!next.is_finished());
    proof.release();
    bounded(first).await.unwrap().unwrap();
    assert!(
        matches!(bounded(ordinary).await, Err(StoreError::Backend(e)) if e.to_string() == "overloaded")
    );
    bounded(next).await.unwrap().unwrap();
    assert_eq!(ordinary_calls.load(Ordering::SeqCst), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(proof.calls.load(Ordering::SeqCst), 1);
    assert!(!storage.failure_state().claims_suppressed());
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "unknown")
            .await
            .unwrap()
            .unwrap()
            .revision,
        Revision::ONE
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_unknown_commit_without_a_retry_code_holds_every_lane() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), unknown_options(false, 1)).unwrap();
    let proof = BlockEvidence::new("unknown");
    let calls = Arc::new(AtomicUsize::new(0));
    let first = spawn_write(&storage, "unknown", proof.clone(), calls.clone());
    bounded(proof.entered()).await;
    assert!(
        storage.failure_state().claims_suppressed(),
        "S3b: codeless unknown must register before its receipt"
    );
    let mut waiting = Vec::new();
    let queued_calls = Arc::new(AtomicUsize::new(0));
    for (lane, id) in [
        (store::Lane::Claims, "claim"),
        (store::Lane::Entities, "entity"),
        (store::Lane::Events, "event"),
        (store::Lane::Maintenance, "maintenance"),
    ] {
        let count = queued_calls.clone();
        let mut write = storage.retained_write(caller(), lane, None);
        let mut task = Box::pin(async move {
            write
                .attempt(Box::new(move |unit| {
                    count.fetch_add(1, Ordering::SeqCst);
                    unit.create(entity(id)).map(|_| ())
                }))
                .await
                .unwrap()
                .result
        });
        assert!(futures::poll!(&mut task).is_pending());
        waiting.push(task);
    }
    parked(&storage).await;
    assert_eq!(queued_calls.load(Ordering::SeqCst), 0);
    proof.release();
    assert!(matches!(
        bounded(first).await.unwrap(),
        Err(StoreError::Backend(_))
    ));
    for task in waiting {
        bounded(task).await.unwrap();
    }
    assert_eq!(queued_calls.load(Ordering::SeqCst), 4);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!storage.failure_state().claims_suppressed());
    assert!(storage.failure_state().failure().is_none());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_never_asks_evidence_when_commit_was_not_attempted() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_setup: Some(Box::new(|conn| {
                conn.rollback_hook(None::<fn()>).unwrap();
            })),
            write_completion_probe: Some(Arc::new(|tx| {
                tx.execute_batch("ROLLBACK").unwrap();
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let proof = evidence("would-match");
    let result = storage
        .write_daemon_owned(
            caller(),
            store::Lane::Entities,
            Box::new(|unit| {
                unit.create(entity("would-match"))?;
                Err(StoreError::InvalidFinish("callback refusal".into()))
            }),
            proof.clone(),
        )
        .await;
    assert!(matches!(result, Err(StoreError::InvalidFinish(_))));
    assert_eq!(proof.calls.load(Ordering::SeqCst), 0);
    assert!(
        storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "would-match")
            .await
            .unwrap()
            .is_none()
    );
    storage.close().await.unwrap();
}

struct RetryEvidence {
    calls: AtomicUsize,
}
#[async_trait]
impl CommitEvidence for RetryEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        assert_eq!(snapshot.caller(), &caller());
        if self.calls.fetch_add(1, Ordering::SeqCst) < 2 {
            return Err(backend("undecided"));
        }
        Ok(snapshot.get(EntityKind::Config, "retry").await?.is_some())
    }
}
#[tokio::test]
async fn sqlite_daemon_write_asks_again_with_a_new_snapshot_after_a_failed_read() {
    let (_root, data) = crate::sqlite::test_data();
    let pins = Arc::new(AtomicUsize::new(0));
    let count = pins.clone();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            pin_now: Some(Arc::new(move || {
                count.fetch_add(1, Ordering::SeqCst);
                Instant::now()
            })),
            ..unknown_options(true, 10)
        },
    )
    .unwrap();
    let proof = Arc::new(RetryEvidence {
        calls: AtomicUsize::new(0),
    });
    let calls = Arc::new(AtomicUsize::new(0));
    bounded(spawn_write(&storage, "retry", proof.clone(), calls.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(proof.calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        pins.load(Ordering::SeqCst),
        3,
        "each ask must pin a fresh read transaction"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!storage.failure_state().claims_suppressed());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_a_dropped_caller_does_not_end_the_fence() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), unknown_options(true, 10)).unwrap();
    let proof = BlockEvidence::new("dropped");
    let calls = Arc::new(AtomicUsize::new(0));
    let caller_task = spawn_write(&storage, "dropped", proof.clone(), calls.clone());
    bounded(proof.entered()).await;
    caller_task.abort();
    assert!(caller_task.await.unwrap_err().is_cancelled());
    assert!(storage.failure_state().claims_suppressed());
    let next = spawn_write(&storage, "after-drop", evidence("unused"), calls.clone());
    proof.release();
    bounded(next).await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(proof.calls.load(Ordering::SeqCst), 1);
    assert!(
        storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "dropped")
            .await
            .unwrap()
            .is_some()
    );
    assert!(!storage.failure_state().claims_suppressed());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_a_writer_that_fails_while_unknown_returns_and_admits_nothing() {
    failed_writer_case(false).await;
}
#[tokio::test]
async fn sqlite_daemon_write_a_failed_writer_still_settles_a_commit_that_happened() {
    failed_writer_case(true).await;
}
async fn failed_writer_case(committed: bool) {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), unknown_options(committed, 10)).unwrap();
    let proof = BlockEvidence::new("failed-writer");
    let calls = Arc::new(AtomicUsize::new(0));
    let writing = spawn_write(&storage, "failed-writer", proof.clone(), calls.clone());
    bounded(proof.entered()).await;
    storage.failure_state().latch(
        FailureSource::Writer,
        crate::sqlite::FatalCause::RetryWithoutCommit,
    );
    // Failure interrupts the first blocked ask, then a fresh bounded final ask.
    bounded(proof.entered()).await;
    proof.release();
    let result = bounded(writing).await.unwrap();
    assert_eq!(result.is_ok(), committed);
    if !committed {
        assert!(
            matches!(result, Err(StoreError::Backend(e)) if e.to_string() == "storage_unavailable")
        );
    }
    assert_eq!(proof.calls.load(Ordering::SeqCst), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let result = bounded(spawn_write(
        &storage,
        "refused",
        evidence("unused"),
        calls.clone(),
    ))
    .await
    .unwrap();
    assert!(matches!(result, Err(StoreError::Backend(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "failed-writer")
            .await
            .unwrap()
            .is_some(),
        committed
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_final_evidence_has_a_two_second_bound() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), unknown_options(true, 10)).unwrap();
    let proof = BlockEvidence::new("bounded");
    let calls = Arc::new(AtomicUsize::new(0));
    let writing = spawn_write(&storage, "bounded", proof.clone(), calls);
    bounded(proof.entered()).await;
    storage.failure_state().latch(
        FailureSource::Writer,
        crate::sqlite::FatalCause::RetryWithoutCommit,
    );
    bounded(proof.entered()).await;
    tokio::time::pause();
    tokio::time::advance(FINAL_EVIDENCE_BOUND - Duration::from_millis(1)).await;
    assert!(!writing.is_finished());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(
        matches!(bounded(writing).await.unwrap(), Err(StoreError::Backend(e)) if e.to_string() == "storage_unavailable")
    );
    tokio::time::resume();
    storage.close().await.unwrap();
}

struct CallerEvidence {
    expected: Caller,
    calls: AtomicUsize,
}
#[async_trait]
impl CommitEvidence for CallerEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(snapshot.caller(), &self.expected);
        assert!(
            snapshot
                .get(EntityKind::Config, "other-only")
                .await?
                .is_none()
        );
        Ok(snapshot.get(EntityKind::Config, "scoped").await?.is_some())
    }
}
#[tokio::test]
async fn sqlite_daemon_write_evidence_reads_as_the_same_caller() {
    let (_root, data) = crate::sqlite::test_data();
    // Commit the other project's row before arming the commit fault.
    let mut n = 0;
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_commit_probe: Some(Box::new(move |tx| {
                n += 1;
                if n == 2 {
                    tx.execute_batch("COMMIT").unwrap();
                    Some(Err(sql(10)))
                } else {
                    None
                }
            })),
            ..Default::default()
        },
    )
    .unwrap();
    storage
        .write(
            Caller {
                project: "other".into(),
                ..caller()
            },
            store::Lane::Entities,
            Box::new(|unit| unit.create(entity("other-only")).map(|_| ())),
        )
        .await
        .unwrap();
    let scoped = Caller {
        principal: Principal::Task {
            identity: "worker".into(),
            task: "t".into(),
            run: "r".into(),
            lineage: "lineage".into(),
            epoch: 9,
        },
        ..caller()
    };
    let proof = Arc::new(CallerEvidence {
        expected: scoped.clone(),
        calls: AtomicUsize::new(0),
    });
    storage
        .write_daemon_owned(
            scoped,
            store::Lane::Entities,
            Box::new(|unit| unit.create(entity("scoped")).map(|_| ())),
            proof.clone(),
        )
        .await
        .unwrap();
    assert_eq!(proof.calls.load(Ordering::SeqCst), 1);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_full_queue_refuses_before_the_callback_runs() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_capacity: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let (entered, running) = oneshot::channel();
    let (release, blocked) = mpsc::sync_channel(1);
    let first = storage.clone();
    let writing = tokio::spawn(async move {
        first
            .write(
                caller(),
                store::Lane::Entities,
                Box::new(move |_| {
                    entered.send(()).unwrap();
                    blocked.recv().unwrap();
                    Ok(())
                }),
            )
            .await
    });
    bounded(running).await.unwrap();
    let mut queued =
        Box::pin(storage.write(caller(), store::Lane::Maintenance, Box::new(|_| Ok(()))));
    assert!(futures::poll!(&mut queued).is_pending());
    let calls = Arc::new(AtomicUsize::new(0));
    let proof = evidence("unused");
    let result = bounded(spawn_write(&storage, "full", proof.clone(), calls.clone()))
        .await
        .unwrap();
    assert!(matches!(result, Err(StoreError::Backend(e)) if e.to_string() == "overloaded"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(proof.calls.load(Ordering::SeqCst), 0);
    release.send(()).unwrap();
    bounded(writing).await.unwrap().unwrap();
    bounded(queued).await.unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_the_second_unit_waits_for_the_first_settlement() {
    let (_root, data) = crate::sqlite::test_data();
    let (admitted, mut admissions) = tokio::sync::mpsc::unbounded_channel();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            write_submitted_probe: Some(Arc::new(move || {
                admitted.send(()).unwrap();
            })),
            ..unknown_options(true, 10)
        },
    )
    .unwrap();
    let proof = BlockEvidence::new("first");
    let calls = Arc::new(AtomicUsize::new(0));
    let writing = spawn_write(&storage, "first", proof.clone(), calls.clone());
    bounded(proof.entered()).await;
    bounded(admissions.recv()).await.unwrap();
    let second = storage.clone();
    let count = calls.clone();
    let later = tokio::spawn(async move {
        second
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(move |unit| {
                    count.fetch_add(1, Ordering::SeqCst);
                    assert!(unit.get(EntityKind::Config, "first")?.is_some());
                    unit.create(entity("second")).map(|_| ())
                }),
                evidence("unused"),
            )
            .await
    });
    bounded(admissions.recv()).await.unwrap();
    parked(&storage).await;
    assert!(!later.is_finished());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(storage.failure_state().claims_suppressed());
    proof.release();
    bounded(writing).await.unwrap().unwrap();
    bounded(later).await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_no_retained_producer_writes_during_a_settlement() {
    for retained_first in [false, true] {
        let (_root, data) = crate::sqlite::test_data();
        let mut commits = 0;
        let (admitted, mut admissions) = tokio::sync::mpsc::unbounded_channel();
        let clock = Arc::new(Mutex::new(Instant::now()));
        let now = clock.clone();
        let wait = clock.clone();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_clock_wait: Some((
                    Arc::new(move || *now.lock().unwrap()),
                    Arc::new(move |d| *wait.lock().unwrap() += d),
                )),
                write_submitted_probe: Some(Arc::new(move || {
                    admitted.send(()).unwrap();
                })),
                writer_commit_probe: Some(Box::new(move |tx| {
                    commits += 1;
                    if retained_first && commits == 1 {
                        return Some(Err(sql(13)));
                    }
                    if commits == if retained_first { 3 } else { 1 } {
                        tx.execute_batch("COMMIT").unwrap();
                        return Some(Err(sql(10)));
                    }
                    None
                })),
                snapshot_idle: Duration::from_secs(3600),
                ..Default::default()
            },
        )
        .unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut old = storage.retained_write(caller(), store::Lane::Events, None);
        if retained_first {
            let sequence = order.clone();
            let answer = old
                .attempt(Box::new(move |unit| {
                    sequence.lock().unwrap().push("old-first");
                    unit.create(entity("old-rolled-back")).map(|_| ())
                }))
                .await
                .unwrap();
            bounded(admissions.recv()).await.unwrap();
            assert!(answer.retryable());
            assert_eq!(answer.outcome, crate::sqlite::WriteOutcome::RolledBack);
            assert!(storage.failure_state().claims_suppressed());
        }
        let proof = BlockEvidence::run("daemon");
        let first = storage.clone();
        let at_start = storage.failure_state();
        let sequence = order.clone();
        let evidence = proof.clone();
        let staged = proof.clone();
        let daemon = tokio::spawn(async move {
            first
                .write_daemon_owned(
                    caller(),
                    store::Lane::Entities,
                    Box::new(move |unit| {
                        assert!(
                            !at_start.claims_suppressed(),
                            "the previous Events episode must retire before this new unit runs"
                        );
                        sequence.lock().unwrap().push("daemon");
                        unit.create(run_entity("daemon"))?;
                        *staged.staged_revision.lock().unwrap() =
                            Some(unit.get(EntityKind::Run, "daemon")?.unwrap().revision);
                        Ok(())
                    }),
                    evidence,
                )
                .await
        });
        bounded(admissions.recv()).await.unwrap();
        if retained_first {
            // The only legal continuation belongs to the already-open Events
            // token; the new daemon unit must still be queued behind it.
            assert_eq!(*order.lock().unwrap(), ["old-first"]);
            let sequence = order.clone();
            let answer = old
                .attempt(Box::new(move |unit| {
                    sequence.lock().unwrap().push("old-rebuilt");
                    unit.create(entity("old-committed")).map(|_| ())
                }))
                .await
                .unwrap();
            bounded(admissions.recv()).await.unwrap();
            assert!(answer.result.is_ok());
            assert_eq!(
                old.episode.snapshot().0,
                crate::sqlite::WriteOutcome::Committed
            );
        }
        bounded(proof.entered()).await;
        assert!(storage.failure_state().claims_suppressed());
        let mut late = storage.retained_write(caller(), store::Lane::Events, None);
        let sequence = order.clone();
        let mut next = Box::pin(late.attempt(Box::new(move |unit| {
            sequence.lock().unwrap().push("late-events");
            let row = unit.get(EntityKind::Run, "daemon")?.unwrap();
            unit.update(run_entity("daemon"), row.revision)?;
            Ok(())
        })));
        assert!(futures::poll!(&mut next).is_pending());
        parked(&storage).await;
        assert_eq!(order.lock().unwrap().last(), Some(&"daemon"));
        let row = storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Run, "daemon")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.revision,
            Revision::ONE,
            "hold preserves the staged revision"
        );
        proof.release();
        bounded(daemon).await.unwrap().unwrap();
        assert!(bounded(&mut next).await.unwrap().result.is_ok());
        drop(next);
        assert_eq!(
            *order.lock().unwrap(),
            if retained_first {
                vec!["old-first", "old-rebuilt", "daemon", "late-events"]
            } else {
                vec!["daemon", "late-events"]
            }
        );
        assert!(!storage.failure_state().claims_suppressed());
        drop(old);
        drop(late);
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_daemon_write_a_codeless_retained_events_token_gains_no_rebuild() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), unknown_options(false, 1)).unwrap();
    let mut events = storage.retained_write(caller(), store::Lane::Events, None);
    let answer = events
        .attempt(Box::new(|unit| {
            unit.create(entity("events-absent")).map(|_| ())
        }))
        .await
        .unwrap();
    assert_eq!(answer.outcome, crate::sqlite::WriteOutcome::Unknown);
    assert_eq!(answer.retry_code, None);
    assert!(!answer.retryable());
    assert!(storage.failure_state().claims_suppressed());
    let calls = Arc::new(AtomicUsize::new(0));
    let queued = spawn_write(&storage, "after-events", evidence("unused"), calls.clone());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(
        !events
            .reconcile(|snapshot| async move {
                Ok(snapshot
                    .get(EntityKind::Config, "events-absent")
                    .await?
                    .is_some())
            })
            .await
            .unwrap()
    );
    assert!(
        events
            .attempt(Box::new(|_| panic!(
                "codeless absent outcome must not gain rebuild credit"
            )))
            .await
            .is_err()
    );
    bounded(queued).await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!storage.failure_state().claims_suppressed());
    assert!(storage.failure_state().failure().is_none());
    drop(events);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_a_codeless_unknown_of_the_event_producer_is_answered_as_before() {
    use crate::sqlite::MaskedEvent;
    use crate::sqlite::events::producer::{EventBatch, EventProducer, EventProducerOptions};
    use orch_core::store::{
        StorageExt,
        events::SequencedEvent,
        leases::{ClaimOutcome, NewLease},
    };
    let (_root, data) = crate::sqlite::test_data();
    let commits = Arc::new(AtomicUsize::new(0));
    let count = commits.clone();
    let (entered, pinned) = oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let (release, blocked) = mpsc::sync_channel(1);
    let blocked = Mutex::new(blocked);
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_setup: Some(Box::new(|conn| {
                conn.rollback_hook(None::<fn()>).unwrap();
            })),
            writer_commit_probe: Some(Box::new(move |tx| {
                if count.fetch_add(1, Ordering::SeqCst) == 1 {
                    tx.execute_batch("ROLLBACK").unwrap();
                    Some(Err(sql(1)))
                } else {
                    None
                }
            })),
            pin_now: Some(Arc::new(move || {
                if let Some(entered) = entered.lock().unwrap().take() {
                    entered.send(()).unwrap();
                    blocked.lock().unwrap().recv().unwrap();
                }
                Instant::now()
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let lease = storage
        .transaction(caller(), store::Lane::Claims, |unit| {
            match unit.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )? {
                ClaimOutcome::Granted(lease) => Ok(lease),
                ClaimOutcome::Held(_) => panic!("fresh fixture"),
            }
        })
        .await
        .unwrap();
    let producer = EventProducer::new(storage.clone(), EventProducerOptions::default());
    let answer = producer
        .submit(EventBatch {
            caller: caller(),
            run: "r".into(),
            lineage: lease.lineage,
            epoch: lease.epoch,
            events: vec![MaskedEvent::mask(SequencedEvent {
                seq: 1,
                event: orch_domain::RunEvent {
                    timestamp: "2026-01-01T00:00:00Z".into(),
                    event_type: orch_domain::RunEventType::AgentOutput,
                    data: serde_json::json!({"synthetic": true}),
                },
            })],
        })
        .unwrap();
    bounded(pinned).await.unwrap();
    assert!(
        storage.failure_state().claims_suppressed(),
        "the production producer must retain a codeless unknown during its read"
    );
    let calls = Arc::new(AtomicUsize::new(0));
    let queued = spawn_write(
        &storage,
        "after-real-events",
        evidence("unused"),
        calls.clone(),
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    release.send(()).unwrap();
    let failure = bounded(answer).await.unwrap_err();
    assert!(!failure.outcome_unknown);
    assert_eq!(failure.not_stored, 1);
    assert_eq!(failure.committed.stored, 0);
    bounded(queued).await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        commits.load(Ordering::SeqCst),
        3,
        "lease, one failed event attempt, one daemon write; no event rebuild"
    );
    assert!(
        storage
            .read(caller())
            .await
            .unwrap()
            .read_events("r", 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(!storage.failure_state().claims_suppressed());
    producer.close().await;
    storage.close().await.unwrap();
}

struct PanicEvidence(Arc<BlockEvidence>);
#[async_trait]
impl CommitEvidence for PanicEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        self.0.committed(snapshot).await?;
        panic!("synthetic evidence panic")
    }
}
#[tokio::test]
async fn sqlite_daemon_write_a_panic_or_lost_join_while_the_writer_lives_keeps_the_hold() {
    failed_operation_case(false).await;
    failed_operation_case(true).await;
}
#[tokio::test]
async fn sqlite_daemon_write_lost_operation_join_fails_closed() {
    failed_operation_case(true).await;
}
async fn failed_operation_case(lost_join: bool) {
    let (_root, data) = crate::sqlite::test_data();
    let (operation, handles) = tokio::sync::mpsc::unbounded_channel();
    let mut handles = handles;
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            daemon_operation_probe: Some(Arc::new(move |handle| {
                operation.send(handle).unwrap();
            })),
            ..unknown_options(true, 10)
        },
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let proof = BlockEvidence::new("failed-operation");
    let evidence: Arc<dyn CommitEvidence> = if lost_join {
        proof.clone()
    } else {
        Arc::new(PanicEvidence(proof.clone()))
    };
    let writing = spawn_write(&storage, "failed-operation", evidence, calls.clone());
    let handle = bounded(handles.recv()).await.unwrap();
    bounded(proof.entered()).await;
    assert!(storage.failure_state().claims_suppressed());
    let mut queued = Vec::new();
    for lane in [
        store::Lane::Claims,
        store::Lane::Entities,
        store::Lane::Events,
        store::Lane::Maintenance,
    ] {
        let count = calls.clone();
        let mut token = storage.retained_write(caller(), lane, None);
        let mut waiting = Box::pin(async move {
            token
                .attempt(Box::new(move |_| {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }))
                .await
        });
        assert!(futures::poll!(&mut waiting).is_pending());
        queued.push(waiting);
    }
    parked(&storage).await;
    if lost_join {
        handle.abort();
    } else {
        proof.release();
    }
    let result = bounded(writing)
        .await
        .expect("adapter panic must not become caller panic");
    assert!(
        matches!(result, Err(StoreError::Backend(e)) if e.to_string() == "storage_unavailable")
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let failure = storage
        .failure_state()
        .failure()
        .expect("adapter failure must latch before releasing any lane");
    assert_eq!(failure.source, crate::sqlite::FailureSource::Writer);
    assert_eq!(
        failure.causes,
        vec![(
            crate::sqlite::Role::Operation,
            crate::sqlite::FatalCause::SettlementFailed
        )]
    );
    assert!(
        storage.failure_state().claims_suppressed(),
        "the unknown registration must survive the operation's end"
    );
    for lane in [
        store::Lane::Claims,
        store::Lane::Entities,
        store::Lane::Events,
        store::Lane::Maintenance,
    ] {
        let count = calls.clone();
        let result = storage
            .write(
                caller(),
                lane,
                Box::new(move |_| {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }),
            )
            .await;
        assert!(matches!(result, Err(StoreError::Backend(_))));
    }
    for waiting in queued {
        let answer = bounded(waiting).await;
        assert!(answer.is_err() || answer.unwrap().result.is_err());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    storage.close().await.unwrap();
}

fn run_entity(id: &str) -> Entity {
    Entity::Run(Box::new(
        serde_json::from_value(serde_json::json!({
            "id": id, "task_id": "task", "agent_id": "agent", "attempt": 1,
            "status": "succeeded", "started_at": "2026-01-01T00:00:00Z",
            "finished_at": "2026-01-01T00:00:01Z", "workspace_path": "", "prompt": "synthetic"
        }))
        .unwrap(),
    ))
}

#[tokio::test]
async fn sqlite_daemon_write_a_stalled_admission_or_evidence_is_interrupted_at_failure_and_shutdown()
 {
    for saturated in [false, true] {
        for shutdown in [false, true] {
            let (_root, data) = crate::sqlite::test_data();
            let (asked, mut asks) = tokio::sync::mpsc::unbounded_channel();
            let storage = SqliteStorage::open(
                Arc::new(data),
                StorageOptions {
                    read_connections: 1,
                    daemon_ask_probe: Some(Arc::new(move || {
                        asked.send(()).unwrap();
                    })),
                    ..unknown_options(true, 10)
                },
            )
            .unwrap();
            let held = if saturated {
                Some(storage.read(caller()).await.unwrap())
            } else {
                None
            };
            let proof = BlockEvidence::new("stalled");
            let calls = Arc::new(AtomicUsize::new(0));
            let writing = spawn_write(&storage, "stalled", proof.clone(), calls.clone());
            bounded(asks.recv()).await.unwrap();
            if !saturated {
                bounded(proof.entered()).await;
            }
            if shutdown {
                bounded(storage.close()).await.unwrap();
            } else {
                storage.failure_state().latch(
                    FailureSource::Writer,
                    crate::sqlite::FatalCause::RetryWithoutCommit,
                );
            }
            let result = bounded(writing).await.unwrap();
            assert!(matches!(result, Err(StoreError::Backend(_))));
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            assert_eq!(
                Arc::strong_count(&proof),
                1,
                "the interrupted adapter task must release its evidence"
            );
            drop(held);
            if !shutdown {
                storage.close().await.unwrap();
            }
        }
    }
}

#[test]
fn sqlite_daemon_write_a_lost_wait_happens_only_at_runtime_shutdown() {
    let (_root, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), unknown_options(true, 10)).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let proof = BlockEvidence::run("shutdown-run");
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let first = storage.clone();
    let evidence = proof.clone();
    let writing = runtime.spawn(async move {
        first
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(move |unit| {
                    count.fetch_add(1, Ordering::SeqCst);
                    unit.create(run_entity("shutdown-run")).map(|_| ())
                }),
                evidence,
            )
            .await
    });
    runtime.block_on(bounded(proof.entered()));
    assert!(
        !writing.is_finished(),
        "a live caller must not observe a lost wait"
    );
    assert!(storage.failure_state().claims_suppressed());
    // The receipt is already delivered; only the adapter's evidence task is
    // pending. Runtime shutdown cancels that task, never a live wait for SQL.
    runtime.shutdown_timeout(Duration::from_secs(5));
    assert!(writing.is_finished());
    assert_eq!(Arc::strong_count(&proof), 1);
    let reopened_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    reopened_runtime.block_on(async {
        storage.close().await.unwrap();
        drop(storage);
        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let row = reopened
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Run, "shutdown-run")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.revision, Revision::ONE);
        let Entity::Run(run) = row.entity else {
            panic!("run")
        };
        assert_eq!(run.status, orch_domain::RunStatus::Succeeded);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "startup read-back finds the staged unit without a second callback"
        );
        reopened.close().await.unwrap();
    });
}

#[tokio::test]
async fn sqlite_daemon_write_resumes_a_callback_panic_after_rollback_without_failing_the_writer() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let proof = evidence("panic");
    let first = storage.clone();
    let evidence = proof.clone();
    let writing = tokio::spawn(async move {
        first
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(|unit| {
                    unit.create(entity("panic"))?;
                    panic!("synthetic caller panic")
                }),
                evidence,
            )
            .await
    });
    assert!(bounded(writing).await.unwrap_err().is_panic());
    assert!(storage.failure_state().failure().is_none());
    assert!(!storage.failure_state().claims_suppressed());
    assert_eq!(proof.calls.load(Ordering::SeqCst), 0);
    assert!(
        storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "panic")
            .await
            .unwrap()
            .is_none()
    );
    storage
        .write_daemon_owned(
            caller(),
            store::Lane::Entities,
            Box::new(|unit| unit.create(entity("after-panic")).map(|_| ())),
            proof,
        )
        .await
        .unwrap();
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_daemon_write_never_replays_its_callback_after_an_unsafe_commit_failure() {
    let (_root, data) = crate::sqlite::test_data();
    let commits = Arc::new(AtomicUsize::new(0));
    let count = commits.clone();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            writer_commit_probe: Some(Box::new(move |_| {
                (count.fetch_add(1, Ordering::SeqCst) == 0).then(|| Err(sql(13)))
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let proof = evidence("full");
    let first = bounded(spawn_write(&storage, "full", proof.clone(), calls.clone()))
        .await
        .unwrap();
    assert!(matches!(first, Err(StoreError::Backend(_))));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(commits.load(Ordering::SeqCst), 1);
    assert_eq!(proof.calls.load(Ordering::SeqCst), 0);
    assert!(
        storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "full")
            .await
            .unwrap()
            .is_none()
    );
    assert!(!storage.failure_state().claims_suppressed());
    bounded(spawn_write(&storage, "later", proof, calls.clone()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(commits.load(Ordering::SeqCst), 2);
    storage.close().await.unwrap();
}

#[test]
fn sqlite_daemon_write_a_queued_receipt_wait_is_lost_only_when_the_runtime_stops() {
    let (_root, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let (committed, committed_read) = oneshot::channel();
    let mut committed = Some(committed);
    // Fires on the runtime thread once the receipt wait has been handed to the
    // blocking pool. Its only thread is held below, so the wait stays queued.
    let (queued, queued_read) = oneshot::channel();
    let queued = Mutex::new(Some(queued));
    let storage = SqliteStorage::open(
        data.clone(),
        StorageOptions {
            writer_commit_probe: Some(Box::new(move |tx| {
                if let Some(committed) = committed.take() {
                    tx.execute_batch("COMMIT").unwrap();
                    // The signal precedes the injected error, so it proves only
                    // the commit. The writer registers its retry afterward.
                    committed.send(()).unwrap();
                    Some(Err(sql(10)))
                } else {
                    None
                }
            })),
            write_submitted_probe: Some(Arc::new(move || {
                if let Some(queued) = queued.lock().unwrap().take() {
                    queued.send(()).unwrap();
                }
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (started, running) = oneshot::channel();
    let (release, blocked) = mpsc::sync_channel(1);
    let blocker = runtime.spawn_blocking(move || {
        started.send(()).unwrap();
        blocked.recv().unwrap();
    });
    runtime.block_on(bounded(running)).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let first = storage.clone();
    let proof = evidence("queued-receipt");
    let evidence = proof.clone();
    let writing = runtime.spawn(async move {
        first
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(move |unit| {
                    count.fetch_add(1, Ordering::SeqCst);
                    unit.create(run_entity("queued-receipt")).map(|_| ())
                }),
                evidence,
            )
            .await
    });
    // Drive the runtime until the write has been submitted and its receipt wait
    // queued, then until the injected commit has happened.
    runtime.block_on(bounded(queued_read)).unwrap();
    runtime.block_on(bounded(committed_read)).unwrap();
    // The commit signal precedes the injected error, so the writer may not have
    // registered the unknown commit yet. Once the worker has made a complete
    // queue-selection pass after the signal, its failed job has returned. The
    // blocking pool is full, so wait on this thread, not through the runtime.
    storage.owner.writer.wait_for_park_test();
    assert!(
        storage.failure_state().claims_suppressed(),
        "the unknown commit holds the claims lane"
    );
    assert!(
        !writing.is_finished(),
        "a live wait cannot return a lost receipt"
    );
    assert_eq!(
        proof.calls.load(Ordering::SeqCst),
        0,
        "the sole receipt task has not started"
    );
    // Only shutdown may cancel a not-yet-started spawn_blocking receipt. The
    // already-running blocker is explicitly released and joined afterward.
    runtime.shutdown_timeout(Duration::from_millis(50));
    release.send(()).unwrap();
    assert!(writing.is_finished());
    let restarted = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    restarted.block_on(async {
        bounded(blocker).await.unwrap();
        storage.close().await.unwrap();
        drop(storage);
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .get(EntityKind::Run, "queued-receipt")
                .await
                .unwrap()
                .unwrap()
                .revision,
            Revision::ONE
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        storage.close().await.unwrap();
    });
}

#[tokio::test]
async fn sqlite_daemon_write_cancelled_pending_receipt_keeps_the_registration() {
    let (_root, data) = crate::sqlite::test_data();
    let (handles, mut operations) = tokio::sync::mpsc::unbounded_channel();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            daemon_operation_probe: Some(Arc::new(move |handle| {
                handles.send(handle).unwrap();
            })),
            ..Default::default()
        },
    )
    .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let target = storage.clone();
    let writing = tokio::spawn(async move {
        target
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(move |unit| {
                    count.fetch_add(1, Ordering::SeqCst);
                    entered.send(()).unwrap();
                    wait.recv().unwrap();
                    unit.create(entity("pending-receipt")).map(|_| ())
                }),
                evidence("pending-receipt"),
            )
            .await
    });
    let operation = bounded(operations.recv()).await.unwrap();
    bounded(started).await.unwrap();
    operation.abort();
    let result = bounded(writing).await.unwrap();
    // Release the SQL callback before asserting, including on the red path.
    release.send(()).unwrap();
    assert!(
        matches!(result, Err(StoreError::Backend(e)) if e.to_string() == "storage_unavailable")
    );
    assert!(
        storage.failure_state().failure().is_some(),
        "lost pending receipt must latch"
    );
    assert!(
        storage.failure_state().claims_suppressed(),
        "pending registration must survive token drop"
    );
    for lane in [
        store::Lane::Claims,
        store::Lane::Entities,
        store::Lane::Events,
        store::Lane::Maintenance,
    ] {
        let count = calls.clone();
        assert!(
            storage
                .write(
                    caller(),
                    lane,
                    Box::new(move |_| {
                        count.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    })
                )
                .await
                .is_err()
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    storage.close().await.unwrap();
    assert!(
        storage.failure_state().claims_suppressed(),
        "late worker finish must not retire the failed registration"
    );
}

#[tokio::test]
async fn sqlite_daemon_write_outlives_the_ordinary_entities_budget() {
    clock_pair(true).await;
}

#[tokio::test]
async fn sqlite_daemon_write_busy_commit_is_not_rolled_back_at_the_ordinary_deadline() {
    clock_pair(false).await;
}

async fn clock_pair(queued: bool) {
    for daemon in [false, true] {
        let (_root, data) = crate::sqlite::test_data();
        let start = Instant::now();
        let clock = Arc::new(Mutex::new(start));
        let now = clock.clone();
        let wait = clock.clone();
        let busy = Arc::new(AtomicBool::new(false));
        let inject = busy.clone();
        let commits = Arc::new(AtomicUsize::new(0));
        let attempts = commits.clone();
        let (admitted, mut admissions) = tokio::sync::mpsc::unbounded_channel();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                writer_clock_wait: Some((
                    Arc::new(move || *now.lock().unwrap()),
                    Arc::new(move |d| *wait.lock().unwrap() += d),
                )),
                write_admission: Some(Arc::new(move |_, deadline| {
                    deadline.map(|_| start + Duration::from_millis(200))
                })),
                write_submitted_probe: Some(Arc::new(move || {
                    admitted.send(()).unwrap();
                })),
                writer_commit_probe: Some(Box::new(move |_| {
                    if !inject.load(Ordering::SeqCst) {
                        return None;
                    }
                    (attempts.fetch_add(1, Ordering::SeqCst) < 3).then(|| Err(sql(5)))
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let blocker = if queued {
            let target = storage.clone();
            let task = tokio::spawn(async move {
                let mut token = target.retained_write(caller(), store::Lane::Maintenance, None);
                token
                    .attempt(Box::new(move |_| {
                        entered.send(()).unwrap();
                        held.recv().unwrap();
                        Ok(())
                    }))
                    .await
                    .unwrap()
                    .result
                    .unwrap();
            });
            bounded(started).await.unwrap();
            bounded(admissions.recv()).await.unwrap();
            Some(task)
        } else {
            None
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let target = storage.clone();
        let proof = evidence("clock-pair");
        let observed = proof.clone();
        let writing = tokio::spawn(async move {
            let work: WriteWork = Box::new(move |unit| {
                count.fetch_add(1, Ordering::SeqCst);
                busy.store(true, Ordering::SeqCst);
                unit.create(entity("clock-pair")).map(|_| ())
            });
            if daemon {
                target
                    .write_daemon_owned(caller(), store::Lane::Entities, work, proof)
                    .await
            } else {
                target.write(caller(), store::Lane::Entities, work).await
            }
        });
        bounded(admissions.recv()).await.unwrap();
        if queued {
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert!(!writing.is_finished());
            *clock.lock().unwrap() = start + Duration::from_millis(200);
            release.send(()).unwrap();
        }
        let result = bounded(writing).await.unwrap();
        if let Some(blocker) = blocker {
            bounded(blocker).await.unwrap();
        }
        if daemon {
            result.unwrap();
        } else {
            assert!(
                matches!(result, Err(StoreError::Backend(e)) if e.to_string().contains("overloaded"))
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(daemon || !queued));
        assert_eq!(
            commits.load(Ordering::SeqCst),
            if daemon {
                4
            } else if queued {
                0
            } else {
                3
            }
        );
        assert_eq!(
            *clock.lock().unwrap() - start,
            Duration::from_millis(if daemon {
                if queued { 550 } else { 350 }
            } else {
                200
            })
        );
        assert_eq!(observed.calls.load(Ordering::SeqCst), 0);
        assert!(storage.failure_state().failure().is_none());
        assert!(!storage.failure_state().claims_suppressed());
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .get(EntityKind::Config, "clock-pair")
                .await
                .unwrap()
                .is_some(),
            daemon
        );
        storage.close().await.unwrap();
    }
}

// The daemon-owned write shares the retained attempt path, so it keeps the
// landed restart-session staging (#599) and the first-destination-write note (E26).
mod retained_contracts {
    use super::*;
    use crate::import::memory::Budget;
    use crate::sqlite::memory::SqliteMemory;
    use orch_core::store::StorageExt;
    use orch_core::store::leases::restart::RestartSession;

    async fn session(storage: &SqliteStorage) -> Option<RestartSession> {
        storage
            .transaction(caller(), store::Lane::Entities, |u| u.get_restart_session())
            .await
            .unwrap()
    }
    fn start_and_create(id: &'static str, issued: Arc<Mutex<Option<RestartSession>>>) -> WriteWork {
        Box::new(move |unit| {
            *issued.lock().unwrap() = Some(unit.begin_restart_session()?);
            unit.create(entity(id)).map(|_| ())
        })
    }

    #[tokio::test]
    async fn sqlite_daemon_write_activates_startup_only_after_a_known_commit() {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), Default::default()).unwrap();
        let issued = Arc::new(Mutex::new(None));
        storage
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                start_and_create("known", issued.clone()),
                evidence("known"),
            )
            .await
            .unwrap();
        let session = session(&storage).await.unwrap();
        assert_eq!(issued.lock().unwrap().as_ref(), Some(&session));
        let mut elapsed = storage.restart_elapsed(caller(), &session).await.unwrap();
        assert!(elapsed.sample().is_ok());
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn sqlite_daemon_write_never_activates_startup_on_an_unknown_outcome() {
        for committed in [true, false] {
            let (_root, data) = crate::sqlite::test_data();
            let storage =
                SqliteStorage::open(Arc::new(data), unknown_options(committed, 10)).unwrap();
            let issued = Arc::new(Mutex::new(None));
            let proof = evidence("unknown");
            let result = storage
                .write_daemon_owned(
                    caller(),
                    store::Lane::Entities,
                    start_and_create("unknown", issued.clone()),
                    proof.clone(),
                )
                .await;
            // Evidence settles the write itself, never the restart session.
            assert_eq!(result.is_ok(), committed);
            assert_eq!(proof.calls.load(Ordering::SeqCst), 1);
            let stored = session(&storage).await;
            assert_eq!(stored.is_some(), committed);
            let issued = issued.lock().unwrap().clone().unwrap();
            assert!(matches!(
                storage.restart_elapsed(caller(), &issued).await,
                Err(StoreError::StaleEpoch)
            ));
            storage.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn sqlite_daemon_write_notes_a_destination_write_only_when_a_row_changed() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        // The schema is current once the first storage has migrated it.
        SqliteStorage::open(data.clone(), Default::default())
            .unwrap()
            .close()
            .await
            .unwrap();
        let memory = SqliteMemory::new(Budget::new(Default::default())).unwrap();
        let storage =
            SqliteStorage::open_with_memory(data, Default::default(), memory.clone()).unwrap();
        assert!(!memory.destination_written());
        storage
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(|_| Ok(())),
                evidence("none"),
            )
            .await
            .unwrap();
        assert!(!memory.destination_written(), "a unit that changes no row");
        let result = storage
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(|unit| {
                    unit.create(entity("noted"))?;
                    Err(StoreError::InvalidFinish("callback refusal".into()))
                }),
                evidence("noted"),
            )
            .await;
        assert!(matches!(result, Err(StoreError::InvalidFinish(_))));
        assert!(
            memory.destination_written(),
            "a failed unit may have written"
        );
        storage.close().await.unwrap();
    }
}

/// `write_daemon_owned_synced` admits only its own proven synced COMMIT.
#[tokio::test]
async fn sqlite_synced_daemon_write_answers_ok_only_for_its_own_proven_commit() {
    let (_root, data) = crate::sqlite::test_data();
    let level = Arc::new(Mutex::new(None));
    let seen = level.clone();
    let options = StorageOptions {
        writer_commit_probe: Some(Box::new(move |tx| {
            *seen.lock().unwrap() = Some(
                tx.pragma_query_value(None, "synchronous", |row| row.get::<_, i64>(0))
                    .unwrap(),
            );
            None
        })),
        ..Default::default()
    };
    let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
    storage
        .write_daemon_owned_synced(
            caller(),
            store::Lane::Entities,
            Box::new(|unit| unit.create(entity("synced")).map(|_| ())),
            evidence("synced"),
        )
        .await
        .expect("a proven commit");
    assert_eq!(
        *level.lock().unwrap(),
        Some(2),
        "synchronous=FULL at COMMIT"
    );
    let refused = storage
        .write_daemon_owned_synced(
            caller(),
            store::Lane::Entities,
            Box::new(|unit| {
                unit.create(entity("rolled-back"))?;
                Err(StoreError::StaleEpoch)
            }),
            evidence("rolled-back"),
        )
        .await;
    assert!(
        matches!(refused, Err(StoreError::StaleEpoch)),
        "{refused:?}"
    );
    storage.close().await.unwrap();
}

/// A commit that the read-back finds is stored, but nothing showed its sync.
#[tokio::test]
async fn sqlite_synced_daemon_write_refuses_an_unknown_commit_that_is_read_back() {
    for committed in [true, false] {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), unknown_options(committed, 10)).unwrap();
        let result = storage
            .write_daemon_owned_synced(
                caller(),
                store::Lane::Entities,
                Box::new(|unit| unit.create(entity("first")).map(|_| ())),
                evidence("first"),
            )
            .await;
        assert!(
            matches!(result, Err(StoreError::Backend(_))),
            "{committed}: {result:?}"
        );
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(
            view.get(EntityKind::Config, "first")
                .await
                .unwrap()
                .is_some(),
            committed
        );
        drop(view);
        storage.close().await.unwrap();
    }
}

/// One synced write of `key`, as the merge warning is written.
async fn synced(storage: &SqliteStorage, key: &'static str) -> store::Result<()> {
    storage
        .write_daemon_owned_synced(
            caller(),
            store::Lane::Entities,
            Box::new(move |unit| unit.create(entity(key)).map(|_| ())),
            evidence(key),
        )
        .await
}

async fn stored(storage: &SqliteStorage, key: &str) -> bool {
    let view = storage.read(caller()).await.unwrap();
    view.get(EntityKind::Config, key).await.unwrap().is_some()
}

/// A writer that cannot raise its level refuses the write before it runs.
#[tokio::test]
async fn sqlite_synced_daemon_write_is_refused_when_full_is_not_established() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let (_root, data) = crate::sqlite::test_data();
    let options = StorageOptions {
        writer_setup: Some(Box::new(|conn| {
            conn.authorizer(Some(|context: AuthContext<'_>| match context.action {
                AuthAction::Pragma {
                    pragma_name: "synchronous",
                    pragma_value: Some("2"),
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }))
            .unwrap();
        })),
        ..Default::default()
    };
    let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
    let result = synced(&storage, "no-full").await;
    assert!(matches!(result, Err(StoreError::Backend(_))), "{result:?}");
    assert!(!stored(&storage, "no-full").await);
    storage.close().await.unwrap();
}

/// A failed sync proves nothing, whether or not the row reached the database.
#[tokio::test]
async fn sqlite_synced_daemon_write_refuses_a_sync_io_error() {
    for committed in [true, false] {
        let (_root, data) = crate::sqlite::test_data();
        let options = unknown_options(committed, rusqlite::ffi::SQLITE_IOERR_FSYNC);
        let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
        let result = synced(&storage, "failed-sync").await;
        assert!(
            matches!(result, Err(StoreError::Backend(_))),
            "{committed}: {result:?}"
        );
        assert_eq!(stored(&storage, "failed-sync").await, committed);
        storage.close().await.unwrap();
    }
}

/// The unit commits and answers without a receipt: nothing proves the sync, so
/// the write is refused though its row is there.
#[tokio::test]
async fn a_success_without_settlement_refuses_the_merge_warning() {
    let (_root, data) = crate::sqlite::test_data();
    let storage =
        SqliteStorage::open(Arc::new(data), StorageOptions::default()).expect("open storage");
    let result = super::LOSE_SETTLEMENT
        .scope((), synced(&storage, "unsettled"))
        .await;
    assert!(matches!(result, Err(StoreError::Backend(_))), "{result:?}");
    assert!(stored(&storage, "unsettled").await);
    synced(&storage, "settled")
        .await
        .expect("the same write with its receipt");
    storage.close().await.expect("close storage");
}

/// Past the writer's drain cutoff no warning is admitted.
#[tokio::test]
async fn sqlite_synced_daemon_write_is_refused_past_the_writer_cutoff() {
    let (_root, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    synced(&storage, "before-cutoff").await.expect("admitted");
    storage.set_write_drain_deadline(std::time::Instant::now());
    let result = synced(&storage, "past-cutoff").await;
    assert!(result.is_err(), "{result:?}");
    storage.close().await.unwrap();
    drop(storage);
    let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    assert!(stored(&reopened, "before-cutoff").await);
    assert!(!stored(&reopened, "past-cutoff").await);
    reopened.close().await.unwrap();
}

/// #1591: pruning a run's events leaves its merge warning on the run.
#[tokio::test]
async fn sqlite_pruning_events_keeps_the_merge_warning() {
    use orch_core::store::StorageExt;
    use orch_core::store::events::SequencedEvent;
    use orch_core::store::leases::ClaimedRunOutcome;
    use orch_core::test_support::{make_agent, make_run, make_task};
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    let marked = warning.clone();
    let deleted = storage
        .transaction(caller(), store::Lane::Entities, move |unit| {
            let task = make_task();
            let agent = make_agent();
            let mut run = make_run();
            run.task_id = task.id.clone();
            run.agent_id = agent.id.clone();
            run.status = orch_domain::RunStatus::Running;
            run.error = Some(marked);
            let id = run.id.clone();
            unit.create(Entity::Task(Box::new(task)))?;
            unit.create(Entity::Agent(Box::new(agent)))?;
            let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
            else {
                panic!("the invented claim is free");
            };
            unit.append_events(
                &id,
                &lease.lineage,
                lease.epoch,
                &[SequencedEvent {
                    seq: 1,
                    event: orch_domain::RunEvent {
                        timestamp: "2026-01-01T00:00:00.000Z".into(),
                        event_type: orch_domain::RunEventType::AgentOutput,
                        data: serde_json::json!("synthetic"),
                    },
                }],
            )?;
            let deleted = unit.prune_events(&id, 10)?.deleted;
            let Some(record) = unit.get(EntityKind::Run, &id)? else {
                panic!("pruning never deletes a run");
            };
            let Entity::Run(run) = record.entity else {
                panic!("expected a run");
            };
            assert_eq!(run.error.as_deref(), Some(warning.as_str()));
            Ok(deleted)
        })
        .await
        .unwrap();
    assert_eq!(deleted, 1, "the event was really pruned");
    storage.close().await.unwrap();
}
