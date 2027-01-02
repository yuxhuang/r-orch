use super::*;
use crate::data_dir::DataDir;
use crate::sqlite::{FatalCause, StorageOptions};
use orch_core::store::expiry::ExpiryEffect;
use orch_core::store::leases::{Lease, NewLease};
use orch_core::store::{ConfigEntry, Entity, EntityKind, Principal};
use orch_core::test_support::FixedClock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;
use std::time::Duration;

const NOW: i64 = 1_000_000;

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

/// What the single injected COMMIT did before it reported an error.
#[derive(Clone, Copy)]
enum Lost {
    Reply,
    Commit,
}

struct Fixture {
    _root: tempfile::TempDir,
    data: Arc<DataDir>,
    clock: Arc<FixedClock>,
}

impl Fixture {
    fn new() -> Self {
        let (root, data) = crate::sqlite::test_data();
        Self {
            _root: root,
            data: Arc::new(data),
            clock: Arc::new(FixedClock::at(NOW)),
        }
    }

    fn options(&self) -> StorageOptions {
        StorageOptions {
            clock: self.clock.clone(),
            snapshot_idle: Duration::from_secs(3600),
            ..Default::default()
        }
    }

    fn open(
        &self,
        mut options: StorageOptions,
        lost: Option<(Arc<AtomicBool>, Lost)>,
    ) -> SqliteStorage {
        if let Some((armed, lost)) = lost {
            // An injected COMMIT must leave its outcome unknown to the executor.
            options.writer_setup = Some(Box::new(|conn| {
                conn.rollback_hook(None::<fn()>).unwrap();
            }));
            options.writer_commit_probe = Some(Box::new(move |tx| {
                if !armed.swap(false, Ordering::SeqCst) {
                    return None;
                }
                tx.execute_batch(match lost {
                    Lost::Reply => "COMMIT",
                    Lost::Commit => "ROLLBACK",
                })
                .unwrap();
                Some(Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                    None,
                )))
            }));
        }
        SqliteStorage::open(self.data.clone(), options).unwrap()
    }

    fn plain(&self) -> SqliteStorage {
        self.open(self.options(), None)
    }
}

async fn job(storage: &SqliteStorage) -> Option<ExpiryJob> {
    storage
        .read(caller())
        .await
        .unwrap()
        .read_expiry_job()
        .await
        .unwrap()
}

async fn stored(storage: &SqliteStorage, key: &str) -> bool {
    storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Config, key)
        .await
        .unwrap()
        .is_some()
}

fn row_step() -> ExpiryStepKind {
    ExpiryStepKind::Row {
        task: "task".into(),
        run: "run".into(),
        agent: "agent".into(),
        epoch: 1,
        effect: ExpiryEffect::ReleaseTerminal,
        finding: None,
    }
}

/// A stand-in row effect that reports each invocation.
fn effect(
    key: &'static str,
    calls: Arc<AtomicUsize>,
) -> impl FnOnce(&mut dyn UnitOfWork, i64) -> store::Result<Option<ExpiryStepKind>> + Send + 'static
{
    move |unit, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        unit.create(Entity::Config(ConfigEntry {
            key: key.into(),
            value: "effect".into(),
        }))?;
        Ok(Some(row_step()))
    }
}

async fn owner_of(storage: &SqliteStorage) -> ExpiryWriter {
    ExpiryWriter::open(storage.clone(), caller()).await.unwrap()
}

#[tokio::test]
async fn an_empty_first_pass_completes_once_with_a_due_ten_seconds_on() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;
    assert_eq!(owner.due_at(), None);
    assert_eq!(job(&storage).await, None);

    owner.complete().await.unwrap();

    let committed = job(&storage).await.unwrap();
    assert_eq!(
        (
            committed.submission,
            committed.pass_due,
            committed.due_at,
            committed.at,
            &committed.step,
        ),
        (1, None, Some(NOW + 10_000), NOW, &ExpiryStepKind::Complete)
    );
    assert_eq!(owner.due_at(), Some(NOW + 10_000));
    assert_eq!(owner_of(&storage).await.due_at(), Some(NOW + 10_000));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_row_keeps_the_due_and_completion_advances_from_the_later_of_due_and_now() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;
    owner.complete().await.unwrap();
    let due = NOW + 10_000;
    let calls = Arc::new(AtomicUsize::new(0));

    // The writer's clock is behind the due: the next due counts from the due.
    assert!(owner.row(effect("first", calls.clone())).await.unwrap());
    let row = job(&storage).await.unwrap();
    assert_eq!(
        (row.submission, row.pass_due, row.due_at),
        (2, Some(due), Some(due))
    );
    owner.complete().await.unwrap();
    assert_eq!(owner.due_at(), Some(due + 10_000));

    // The writer's clock is past the due: the next due counts from the clock.
    fixture.clock.set_ms(due + 60_000);
    owner.complete().await.unwrap();
    assert_eq!(owner.due_at(), Some(due + 70_000));
    let last = job(&storage).await.unwrap();
    assert_eq!((last.submission, last.pass_due), (4, Some(due + 10_000)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_declined_member_and_a_refused_unit_write_nothing_and_keep_the_number() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;

    let declined = owner
        .row(|unit, _| {
            unit.create(Entity::Config(ConfigEntry {
                key: "declined".into(),
                value: "effect".into(),
            }))?;
            Ok(None)
        })
        .await;
    assert!(!declined.unwrap());

    let refused = owner
        .row(|unit, _| {
            unit.create(Entity::Config(ConfigEntry {
                key: "refused".into(),
                value: "effect".into(),
            }))?;
            Err(StoreError::StaleEpoch)
        })
        .await;
    assert!(matches!(
        refused,
        Err(ExpirySubmitError::NotCommitted(StoreError::StaleEpoch))
    ));
    assert!(!stored(&storage, "declined").await);
    assert!(!stored(&storage, "refused").await);
    assert_eq!(job(&storage).await, None);

    owner.complete().await.unwrap();
    assert_eq!(job(&storage).await.unwrap().submission, 1);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_overflowing_due_leaves_completion_unrecorded() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;
    owner.complete().await.unwrap();
    let before = job(&storage).await;

    fixture.clock.set_ms(i64::MAX);
    assert!(matches!(
        owner.complete().await,
        Err(ExpirySubmitError::NotCommitted(
            StoreError::CounterExhausted
        ))
    ));
    assert_eq!(owner.due_at(), Some(NOW + 10_000));
    assert_eq!(job(&storage).await, before);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn only_an_owner_principal_records_a_step() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    let mut other = caller();
    other.principal = Principal::Worker {
        identity: "worker".into(),
    };
    let mut owner = ExpiryWriter::open(storage.clone(), other).await.unwrap();

    assert!(matches!(
        owner.complete().await,
        Err(ExpirySubmitError::NotCommitted(StoreError::StaleEpoch))
    ));
    assert_eq!(job(&storage).await, None);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_lost_reply_counts_the_step_once() {
    let fixture = Fixture::new();
    let armed = Arc::new(AtomicBool::new(false));
    let storage = fixture.open(fixture.options(), Some((armed.clone(), Lost::Reply)));
    let mut owner = owner_of(&storage).await;
    let calls = Arc::new(AtomicUsize::new(0));

    armed.store(true, Ordering::SeqCst);
    assert!(owner.row(effect("lost", calls.clone())).await.unwrap());

    assert!(!armed.load(Ordering::SeqCst));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(stored(&storage, "lost").await);
    assert_eq!(job(&storage).await.unwrap().submission, 1);
    owner.complete().await.unwrap();
    assert_eq!(job(&storage).await.unwrap().submission, 2);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_unknown_commit_that_did_not_happen_reuses_its_number() {
    let fixture = Fixture::new();
    let armed = Arc::new(AtomicBool::new(false));
    let storage = fixture.open(fixture.options(), Some((armed.clone(), Lost::Commit)));
    let mut owner = owner_of(&storage).await;
    owner.complete().await.unwrap();
    let predecessor = job(&storage).await;
    let calls = Arc::new(AtomicUsize::new(0));

    armed.store(true, Ordering::SeqCst);
    assert!(matches!(
        owner.row(effect("rolled-back", calls.clone())).await,
        Err(ExpirySubmitError::NotCommitted(_))
    ));
    assert!(!stored(&storage, "rolled-back").await);
    assert_eq!(job(&storage).await, predecessor);

    assert!(owner.row(effect("again", calls.clone())).await.unwrap());
    assert_eq!(job(&storage).await.unwrap().submission, 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_unresolved_outcome_stops_the_owner_and_a_restart_consumes_the_due() {
    let fixture = Fixture::new();
    let armed = Arc::new(AtomicBool::new(false));
    let mut options = fixture.options();
    options.daemon_ask_probe = Some(Arc::new(|| panic!("evidence is lost")));
    let storage = fixture.open(options, Some((armed.clone(), Lost::Reply)));
    let mut owner = owner_of(&storage).await;

    armed.store(true, Ordering::SeqCst);
    assert!(matches!(
        owner.complete().await,
        Err(ExpirySubmitError::Stopped)
    ));
    let causes = storage.failure_state().failure().unwrap().causes;
    assert!(
        causes
            .iter()
            .any(|(_, cause)| *cause == FatalCause::SettlementFailed)
    );
    let calls = Arc::new(AtomicUsize::new(0));
    assert!(matches!(
        owner.row(effect("after", calls.clone())).await,
        Err(ExpirySubmitError::Stopped)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    storage.close().await.unwrap();
    drop((owner, storage));

    // One millisecond before the due, the completion that lost its reply counts
    // once. Taking it up writes nothing, however often the owner restarts, and
    // leaves the due that the pass waits on.
    let due = NOW + 10_000;
    fixture.clock.set_ms(due - 1);
    for _ in 0..2 {
        let storage = fixture.plain();
        assert_eq!(owner_of(&storage).await.due_at(), Some(due));
        let first = job(&storage).await.unwrap();
        assert_eq!(
            (first.submission, first.pass_due, first.due_at, first.at),
            (1, None, Some(due), NOW)
        );
        storage.close().await.unwrap();
    }

    // At the due, one separate pass of that consumed due.
    fixture.clock.set_ms(due);
    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;
    owner.complete().await.unwrap();
    storage.close().await.unwrap();
    drop((owner, storage));

    let storage = fixture.plain();
    assert_eq!(owner_of(&storage).await.due_at(), Some(due + 10_000));
    let second = job(&storage).await.unwrap();
    assert_eq!(
        (second.submission, second.pass_due, second.due_at, second.at),
        (2, Some(due), Some(due + 10_000), due)
    );
    storage.close().await.unwrap();
}

/// The terminal row of a nominated lease: released while it is still held,
/// declined once it is gone.
fn release_row(
    lease: Lease,
    calls: Arc<AtomicUsize>,
) -> impl FnOnce(&mut dyn UnitOfWork, i64) -> store::Result<Option<ExpiryStepKind>> + Send + 'static
{
    move |unit, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        if unit.get_lease(&lease.task)?.as_ref() != Some(&lease) {
            return Ok(None);
        }
        unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
        Ok(Some(ExpiryStepKind::Row {
            task: lease.task,
            run: lease.run,
            agent: lease.agent,
            epoch: lease.epoch,
            effect: ExpiryEffect::ReleaseTerminal,
            finding: None,
        }))
    }
}

async fn held(storage: &SqliteStorage) -> Vec<Lease> {
    storage
        .read(caller())
        .await
        .unwrap()
        .read_leases()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_rolled_back_release_earns_nothing_once_its_lease_is_released_elsewhere() {
    let fixture = Fixture::new();
    let armed = Arc::new(AtomicBool::new(false));
    let storage = fixture.open(fixture.options(), Some((armed.clone(), Lost::Commit)));
    let mut owner = owner_of(&storage).await;
    owner.complete().await.unwrap();
    let predecessor = job(&storage).await;
    storage
        .write(
            caller(),
            store::Lane::Claims,
            Box::new(|unit| {
                let new = NewLease {
                    task: "task".into(),
                    agent: "agent".into(),
                    run: "run".into(),
                };
                unit.claim_lease(&new, NOW).map(|_| ())
            }),
        )
        .await
        .unwrap();
    let lease = held(&storage).await.remove(0);
    let calls = Arc::new(AtomicUsize::new(0));

    armed.store(true, Ordering::SeqCst);
    assert!(matches!(
        owner.row(release_row(lease.clone(), calls.clone())).await,
        Err(ExpirySubmitError::NotCommitted(_))
    ));
    assert_eq!(held(&storage).await, std::slice::from_ref(&lease));
    assert_eq!(job(&storage).await, predecessor);

    // Another unit releases the exact fence, so the member is gone.
    let gone = lease.clone();
    storage
        .write(
            caller(),
            store::Lane::Claims,
            Box::new(move |unit| {
                unit.release_lease(&gone.task, &gone.lineage, gone.epoch)
                    .map(|_| ())
            }),
        )
        .await
        .unwrap();
    assert!(!owner.row(release_row(lease, calls.clone())).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(job(&storage).await, predecessor);

    // The next step that commits takes the number the rolled-back release held.
    owner.complete().await.unwrap();
    let next = job(&storage).await.unwrap();
    assert_eq!((next.submission, next.step), (2, ExpiryStepKind::Complete));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_closed_writer_stops_the_owner() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;
    storage.close().await.unwrap();

    assert!(matches!(
        owner.complete().await,
        Err(ExpirySubmitError::Stopped)
    ));
}

#[tokio::test]
async fn a_dropped_wait_stops_the_owner() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;

    let mut wait = Box::pin(owner.complete());
    assert!(futures::poll!(&mut wait).is_pending());
    drop(wait);

    assert!(matches!(
        owner.complete().await,
        Err(ExpirySubmitError::Stopped)
    ));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn the_expiry_unit_runs_on_the_claims_lane() {
    let fixture = Fixture::new();
    let (admitted, mut admissions) = tokio::sync::mpsc::unbounded_channel();
    let mut options = fixture.options();
    options.write_submitted_probe = Some(Arc::new(move || {
        admitted.send(()).unwrap();
    }));
    let storage = fixture.open(options, None);
    let mut owner = owner_of(&storage).await;
    let order = Arc::new(Mutex::new(Vec::new()));

    let (release, released) = mpsc::sync_channel::<()>(1);
    let mut blocker = storage.retained_write(caller(), store::Lane::Entities, None);
    let blocker = tokio::spawn(async move {
        blocker
            .attempt(Box::new(move |_| {
                released.recv_timeout(Duration::from_secs(10)).unwrap();
                Ok(())
            }))
            .await
    });
    admissions.recv().await.unwrap();

    let seen = order.clone();
    let mut earlier = storage.retained_write(caller(), store::Lane::Entities, None);
    let earlier = tokio::spawn(async move {
        earlier
            .attempt(Box::new(move |_| {
                seen.lock().unwrap().push("entities");
                Ok(())
            }))
            .await
    });
    admissions.recv().await.unwrap();

    let seen = order.clone();
    let expiry = tokio::spawn(async move {
        owner
            .row(move |_, _| {
                seen.lock().unwrap().push("expiry");
                Ok(None)
            })
            .await
    });
    admissions.recv().await.unwrap();
    release.send(()).unwrap();

    blocker.await.unwrap().unwrap().result.unwrap();
    earlier.await.unwrap().unwrap().result.unwrap();
    assert!(!expiry.await.unwrap().unwrap());
    assert_eq!(*order.lock().unwrap(), ["expiry", "entities"]);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_foreign_lineage_row_gives_neither_due_nor_number() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    owner_of(&storage).await.complete().await.unwrap();
    storage.close().await.unwrap();
    drop(storage);

    let conn = rusqlite::Connection::open(fixture.data.database_path()).unwrap();
    conn.execute(
        "UPDATE daemon_config SET value = ?1 WHERE key = 'lineage'",
        ["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],
    )
    .unwrap();
    drop(conn);

    let storage = fixture.plain();
    let mut owner = owner_of(&storage).await;
    assert_eq!(owner.due_at(), None);
    owner.complete().await.unwrap();
    let committed = job(&storage).await.unwrap();
    assert_eq!(
        (
            committed.lineage.as_str(),
            committed.submission,
            committed.pass_due
        ),
        ("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", 1, None)
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn evidence_settles_only_on_the_staged_row_or_its_exact_predecessor() {
    let fixture = Fixture::new();
    let storage = fixture.plain();
    owner_of(&storage).await.complete().await.unwrap();
    let found = job(&storage).await.unwrap();
    let mut other = found.clone();
    other.at += 1;
    let snapshot = storage.read(caller()).await.unwrap();

    for (predecessor, staged, expected) in [
        (None, found.clone(), Some(true)),
        (Some(found.clone()), other.clone(), Some(false)),
        (None, other.clone(), None),
        (Some(other.clone()), other.clone(), None),
    ] {
        let evidence = ExpiryEvidence(Mutex::new(Staged::Step(Box::new(Step {
            predecessor,
            job: staged,
        }))));
        assert_eq!(evidence.committed(snapshot.as_ref()).await.ok(), expected);
    }
    assert!(
        ExpiryEvidence::default()
            .committed(snapshot.as_ref())
            .await
            .is_err()
    );
    drop(snapshot);
    storage.close().await.unwrap();
}
