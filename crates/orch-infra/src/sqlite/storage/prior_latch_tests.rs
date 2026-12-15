//! Reads and writes after a latch that was set before them, through the public
//! `Storage` port (issue 389; spec R128, R140).
//!
//! The policy under test: a latched state refuses every write and serves a new
//! snapshot; a snapshot answers no call after a fatal observation that was made
//! since it was requested, whichever connection made it. The latch is set from the
//! checkpoint source, so that no connection of the reads below saw damage.
use super::*;
use crate::sqlite::{ConnectionRole, FatalCause, Synchronous, open_connection};
use orch_core::store::attention::{AttentionFacts, AttentionFilter};
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{Lane, Principal, StorageExt};
use std::sync::atomic::AtomicUsize;

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn team(id: &str) -> Entity {
    Entity::Team(Box::new(serde_json::from_value(serde_json::json!({"id":id,"name":id,"status":"active","members":[],"task_pool":[],"lead_agent_id":"a","created_at":"opaque","updated_at":"opaque","config":{"auto_claim":false}})).unwrap()))
}
fn unavailable<T>(result: store::Result<T>) -> bool {
    matches!(result, Err(e) if e.to_string().contains("storage_unavailable"))
}
fn latch(storage: &SqliteStorage) {
    storage
        .failure_state()
        .latch(FailureSource::Checkpoint, FatalCause::SqliteCorrupt);
}

/// One team, one lease and one attention item: every read has a value to return.
async fn seeded() -> (tempfile::TempDir, Arc<DataDir>, SqliteStorage) {
    let (temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage =
        SqliteStorage::open(data.clone(), super::tests::without_admission_expiry()).unwrap();
    storage
        .transaction(owner(), Lane::Entities, |u| {
            u.create(team("kept"))?;
            let ClaimOutcome::Granted(_) = u.claim_lease(
                &NewLease {
                    task: "t".into(),
                    agent: "a".into(),
                    run: "r".into(),
                },
                0,
            )?
            else {
                panic!("grant")
            };
            u.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 1,
                    oldest_waiting_at: 1,
                },
                1,
            )?;
            Ok(())
        })
        .await
        .unwrap();
    (temp, data, storage)
}

#[tokio::test]
async fn a_prior_latch_serves_a_new_snapshot_entity_and_operational_reads() {
    let (_temp, _data, storage) = seeded().await;
    latch(&storage);
    let snapshot = storage
        .read(owner())
        .await
        .expect("a latch refuses no read");
    // Several calls: the snapshot must stay open after the first one.
    for _ in 0..2 {
        assert!(
            snapshot
                .get(EntityKind::Team, "kept")
                .await
                .unwrap()
                .is_some()
        );
        let teams = snapshot
            .list(&Filter::Teams, &PageRequest::default())
            .await
            .unwrap();
        assert_eq!(teams.items.len(), 1);
        assert!(snapshot.read_lease("t").await.unwrap().is_some());
        assert_eq!(snapshot.read_leases().await.unwrap().len(), 1);
        assert_eq!(
            snapshot
                .read_attention_page(AttentionFilter::Open, None, 10)
                .await
                .unwrap()
                .items
                .len(),
            1
        );
    }
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Checkpoint,
        "serving reads neither changes nor clears the latch"
    );
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_prior_latch_serves_agent_get_and_page_with_operational_reads() {
    let (_temp, _data, storage) = seeded().await;
    storage
        .transaction(owner(), Lane::Entities, |u| {
            u.create(Entity::Agent(Box::new(
                serde_json::from_value(serde_json::json!({
                    "id":"a","name":"kept agent","adapter":"shell","config":{},
                    "status":"idle","stats":{"tasks_completed":0,"tasks_failed":0,
                    "total_runs":0,"total_runtime_ms":0}
                }))
                .unwrap(),
            )))
        })
        .await
        .unwrap();
    latch(&storage);
    let snapshot = storage.read(owner()).await.unwrap();
    for _ in 0..2 {
        let Some(record) = snapshot.get(EntityKind::Agent, "a").await.unwrap() else {
            panic!("the pooled Agent read must return its stored value after a prior latch")
        };
        let Entity::Agent(agent) = record.entity else {
            panic!("an Agent read must keep its entity kind")
        };
        assert_eq!(agent.name, "kept agent");
        assert_eq!(
            snapshot
                .list(&Filter::Agents, &PageRequest::default())
                .await
                .unwrap()
                .items
                .len(),
            1
        );
        assert_eq!(snapshot.read_leases().await.unwrap().len(), 1);
        assert!(snapshot.read_agent_lease("a").await.unwrap().is_some());
    }
    assert!(storage.failure_state().failure().is_some());
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_fatal_observation_since_a_snapshot_was_requested_refuses_its_calls() {
    let (_temp, _data, storage) = seeded().await;
    let before = storage.read(owner()).await.unwrap();
    assert!(
        before
            .get(EntityKind::Team, "kept")
            .await
            .unwrap()
            .is_some()
    );
    latch(&storage);
    // It pinned its view before the fatal observation: no value is returned.
    assert!(unavailable(before.read_leases().await));
    // The refusal ends that snapshot, as any failed call does.
    assert!(before.get(EntityKind::Team, "kept").await.is_err());
    // A snapshot requested after the latch is served.
    let after = storage.read(owner()).await.unwrap();
    assert!(after.get(EntityKind::Team, "kept").await.unwrap().is_some());
    // And a second, later fatal observation, with the state already latched, refuses it.
    storage
        .failure_state()
        .observe(FailureSource::Reader, &fatal_sql());
    assert!(unavailable(after.get(EntityKind::Team, "kept").await));
    let later = storage.read(owner()).await.unwrap();
    assert!(later.get(EntityKind::Team, "kept").await.unwrap().is_some());
    drop((before, after, later));
    storage.close().await.unwrap();
}
fn fatal_sql() -> SqliteError {
    SqliteError::Sql(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
        None,
    ))
}

#[tokio::test]
async fn a_read_that_finds_damage_after_a_prior_latch_returns_no_value_and_is_counted() {
    let (_temp, data, storage) = seeded().await;
    // Damage the stored detail of the team behind the adapter's back.
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute(
            "DELETE FROM entity_details WHERE project_id='p' AND family='team'",
            [],
        )
        .unwrap();
    latch(&storage);
    let state = storage.failure_state();
    let counted = state.fatal_observations();
    let snapshot = storage.read(owner()).await.unwrap();
    // Served until the read itself meets the damage: no value, and not a refusal
    // for the prior latch: this refusal is for the freshly observed damage.
    let damaged = snapshot.get(EntityKind::Team, "kept").await;
    assert!(
        matches!(&damaged, Err(e) if e.to_string().contains("storage_unavailable")),
        "{damaged:?}"
    );
    assert!(
        state.fatal_observations() > counted,
        "a fresh fatal observation counts although the state was already latched"
    );
    assert_eq!(state.failure().unwrap().source, FailureSource::Checkpoint);
    // The damaged read ended its snapshot; the next one starts after the observation.
    let next = storage.read(owner()).await.unwrap();
    assert_eq!(next.read_leases().await.unwrap().len(), 1);
    drop((snapshot, next));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_prior_latch_refuses_every_write_and_never_runs_its_callback() {
    let (_temp, _data, storage) = seeded().await;
    latch(&storage);
    let ran = Arc::new(AtomicUsize::new(0));
    for lane in [
        Lane::Entities,
        Lane::Claims,
        Lane::Events,
        Lane::Maintenance,
    ] {
        let seen = ran.clone();
        let refused = storage
            .write(
                owner(),
                lane,
                Box::new(move |u| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    u.create(team("refused")).map(|_| ())
                }),
            )
            .await;
        assert!(unavailable(refused), "{lane:?}");
    }
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    let snapshot = storage.read(owner()).await.unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "refused")
            .await
            .unwrap()
            .is_none()
    );
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_latch_during_a_writer_callback_refuses_its_later_work_and_its_commit() {
    let (_temp, _data, storage) = seeded().await;
    let state = storage.failure_state();
    let observed = Arc::new(AtomicUsize::new(0));
    let seen = observed.clone();
    let result = storage
        .write(
            owner(),
            Lane::Entities,
            Box::new(move |u| {
                u.create(team("must-rollback"))?;
                state.latch(FailureSource::Checkpoint, FatalCause::SqliteCorrupt);
                // A snapshot read is served in the same incident (see above); the unit is not.
                for refused in [
                    u.get(EntityKind::Team, "kept").is_err(),
                    u.list(&Filter::Teams, &PageRequest::default()).is_err(),
                    u.create(team("refused")).is_err(),
                    u.list_leases().is_err(),
                ] {
                    assert!(refused);
                    seen.fetch_add(1, Ordering::SeqCst);
                }
                // A callback that swallows every refusal must still not commit.
                Ok(())
            }),
        )
        .await;
    assert!(unavailable(result));
    assert_eq!(observed.load(Ordering::SeqCst), 4);
    let snapshot = storage.read(owner()).await.unwrap();
    assert!(
        snapshot
            .get(EntityKind::Team, "kept")
            .await
            .unwrap()
            .is_some()
    );
    for gone in ["must-rollback", "refused"] {
        assert!(
            snapshot
                .get(EntityKind::Team, gone)
                .await
                .unwrap()
                .is_none()
        );
    }
    drop(snapshot);
    storage.close().await.unwrap();
}

// Issue 448. Calls already admitted to a snapshot when its worker leaves it are
// answered from the state of the incident, not from the bare fact that their job
// was dropped. The first call holds the worker until the siblings are queued:
// `join!` polls its futures in order, so each sibling is in the channel before
// the last future opens the gate.
const SIBLINGS: usize = 4;

/// The first call (it runs `first` on the worker, once the gate is open) and the
/// answers of `SIBLINGS` calls queued behind it; none of them may have run.
async fn first_and_queued_siblings(
    snapshot: &Snapshot,
    first: impl FnOnce() -> Result<()> + Send + 'static,
    ran: &Arc<AtomicUsize>,
    before_open: impl FnOnce(),
) -> (store::Result<()>, Vec<store::Result<()>>) {
    let (open, gate) = std::sync::mpsc::channel::<()>();
    let held = snapshot.call(move |_| {
        gate.recv().expect("gate opened");
        first()
    });
    let siblings = futures::future::join_all((0..SIBLINGS).map(|_| {
        let ran = ran.clone();
        snapshot.call(move |_| {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }));
    let (held, siblings, ()) = tokio::join!(held, siblings, async {
        before_open();
        open.send(()).expect("worker waits at the gate");
    });
    (held, siblings)
}

#[tokio::test]
async fn queued_siblings_of_a_fresh_fatal_read_all_answer_storage_unavailable() {
    let (_temp, _data, storage) = seeded().await;
    let snapshot = storage.snapshot(owner()).await.unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let (held, siblings) =
        first_and_queued_siblings(&snapshot, || Err(fatal_sql()), &ran, || {}).await;
    assert!(unavailable(held), "the failing call itself");
    assert_eq!(siblings.len(), SIBLINGS);
    for (n, sibling) in siblings.into_iter().enumerate() {
        assert!(unavailable(sibling), "sibling {n} answered something else");
    }
    assert_eq!(
        ran.load(Ordering::SeqCst),
        0,
        "no sibling ran on a retired view"
    );
    // A call made after the view ended is the ordinary later call of a retired snapshot.
    let later = snapshot.call(|_| Ok(())).await.unwrap_err();
    assert!(later.to_string().contains("snapshot_expired"), "{later}");
    // A new snapshot starts after the observation and is served.
    let next = storage.read(owner()).await.unwrap();
    assert!(next.get(EntityKind::Team, "kept").await.unwrap().is_some());
    drop((snapshot, next));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn queued_siblings_answer_storage_unavailable_when_another_connection_made_the_observation() {
    let (_temp, _data, storage) = seeded().await;
    let snapshot = storage.snapshot(owner()).await.unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let state = storage.failure_state();
    // The checkpoint source, not this view, observes the damage while the first
    // call runs; that call then fails for a logical reason, which a fresh fatal
    // observation turns into the end of the snapshot.
    let (held, siblings) = first_and_queued_siblings(
        &snapshot,
        || Err(SqliteError::Store(store::StoreError::InvalidCursor)),
        &ran,
        move || state.latch(FailureSource::Checkpoint, FatalCause::SqliteCorrupt),
    )
    .await;
    assert!(unavailable(held));
    assert!(siblings.into_iter().all(unavailable));
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn queued_siblings_of_an_expired_snapshot_keep_answering_snapshot_expired() {
    let (_temp, _data, storage) = seeded().await;
    let snapshot = storage.snapshot(owner()).await.unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let counted = storage.failure_state().fatal_observations();
    let flag = snapshot.expired.clone();
    // What the checkpoint's R127 interruption does to the one snapshot it ends.
    let (held, siblings) = first_and_queued_siblings(
        &snapshot,
        || Ok(()),
        &ran,
        move || flag.store(true, Ordering::SeqCst),
    )
    .await;
    for (n, answer) in std::iter::once(held).chain(siblings).enumerate() {
        let error = answer.unwrap_err().to_string();
        assert!(error.contains("snapshot_expired"), "call {n}: {error}");
    }
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    assert_eq!(storage.failure_state().fatal_observations(), counted);
    assert!(storage.failure_state().failure().is_none());
    drop(snapshot);
    storage.close().await.unwrap();
}

// Issue 461. A latch that predates a snapshot is no fatal observation "since the
// snapshot was requested": when the view ends because its idle time ran out, the
// calls still queued answer `snapshot_expired`, not `storage_unavailable` for the
// old latch. They reach `Snapshot::dropped` because the worker leaves the view
// with their jobs unanswered and drops the receiver.
//
// The expiry is the worker's own: the snapshot's `IdleControl` supplies the idle
// time it measures (no sleep, and the bound stays what it was), the first job
// uses all of it, and the worker's zero-remaining branch ends the view while every
// sibling is queued. Nothing sets the snapshot's `expired` flag; the checkpoint,
// which sets it, is refused once the state is latched (R128).
#[tokio::test]
async fn queued_siblings_of_a_snapshot_opened_after_a_latch_answer_snapshot_expired_when_its_idle_time_runs_out()
 {
    let (_temp, _data, storage) = seeded().await;
    latch(&storage);
    let state = storage.failure_state();
    let latched = state.failure();
    let counted = state.fatal_observations();
    assert!(latched.is_some(), "the latch predates the snapshot");
    let bound = storage.owner.shared.idle;
    let idle = storage.arm_idle_control();
    let snapshot = storage.snapshot(owner()).await.unwrap();
    assert_eq!(idle.reached(), 0, "an idle view has not expired");
    let ran = Arc::new(AtomicUsize::new(0));
    let flag = snapshot.expired.clone();
    let capacity = snapshot.capacity.clone();
    // What the control reported when the first job ran, on the worker's thread.
    let reached_in_first_job = Arc::new(AtomicUsize::new(usize::MAX));
    let (held, siblings) = first_and_queued_siblings(
        &snapshot,
        {
            let idle = idle.clone();
            let seen = reached_in_first_job.clone();
            move || {
                seen.store(idle.reached(), Ordering::SeqCst);
                // The job used up the whole idle bound: the worker finds nothing
                // left when it next looks, with every sibling still queued.
                idle.set_elapsed(bound);
                Ok(())
            }
        },
        &ran,
        {
            let idle = idle.clone();
            let flag = flag.clone();
            move || {
                // The failing call and every sibling hold a permit: all were
                // admitted, and the view has neither expired nor been told to,
                // before the idle time is used up.
                assert_eq!(
                    capacity.available_permits(),
                    SNAPSHOT_CALL_CAPACITY - (SIBLINGS + 1),
                    "every call is admitted before the view ends"
                );
                assert!(!flag.load(Ordering::SeqCst), "not expired before");
                assert_eq!(idle.reached(), 0, "the idle branch has not run yet");
            }
        },
    )
    .await;
    assert_eq!(
        reached_in_first_job.load(Ordering::SeqCst),
        0,
        "the first job ran before the idle branch"
    );
    held.expect("the call that was running when the idle time ran out completes");
    assert_eq!(siblings.len(), SIBLINGS);
    for (n, answer) in siblings.into_iter().enumerate() {
        let error = answer.unwrap_err().to_string();
        assert!(error.contains("snapshot_expired"), "sibling {n}: {error}");
    }
    assert_eq!(
        ran.load(Ordering::SeqCst),
        0,
        "no sibling ran on an expired view"
    );
    assert_eq!(idle.reached(), 1, "the worker's idle branch ended the view");
    assert!(
        !idle.expired_at_branch() && !flag.load(Ordering::SeqCst),
        "the flag was never set: the idle branch, not an interruption, ended the view"
    );
    // The receiver is gone: a later call is refused at the channel.
    let later = snapshot.call(|_| Ok(())).await.unwrap_err();
    assert!(later.to_string().contains("snapshot_expired"), "{later}");
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    assert_eq!(
        state.fatal_observations(),
        counted,
        "expiry observes nothing"
    );
    assert_eq!(state.failure(), latched, "the prior latch is unchanged");
    drop(snapshot);
    storage.close().await.unwrap();
}

// The opposite of the test above, on the same prior latch: a fatal observation
// made since the snapshot was requested still refuses the queued siblings, so the
// answer depends on the observation count and not on the latch.
#[tokio::test]
async fn queued_siblings_of_a_fresh_fatal_read_after_a_prior_latch_answer_storage_unavailable() {
    let (_temp, _data, storage) = seeded().await;
    latch(&storage);
    let state = storage.failure_state();
    let latched = state.failure();
    let counted = state.fatal_observations();
    let snapshot = storage.snapshot(owner()).await.unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let (held, siblings) =
        first_and_queued_siblings(&snapshot, || Err(fatal_sql()), &ran, || {}).await;
    assert!(unavailable(held), "the failing call itself");
    assert_eq!(siblings.len(), SIBLINGS);
    for (n, sibling) in siblings.into_iter().enumerate() {
        assert!(unavailable(sibling), "sibling {n} answered something else");
    }
    assert_eq!(
        ran.load(Ordering::SeqCst),
        0,
        "no sibling ran on a retired view"
    );
    assert!(
        state.fatal_observations() > counted,
        "the fresh fatal counts"
    );
    assert_eq!(
        state.failure(),
        latched,
        "the first failure stays the latch"
    );
    drop(snapshot);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn queued_calls_of_a_snapshot_opened_after_a_latch_are_all_served() {
    let (_temp, _data, storage) = seeded().await;
    latch(&storage);
    let snapshot = storage.snapshot(owner()).await.unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let (held, siblings) = first_and_queued_siblings(&snapshot, || Ok(()), &ran, || {}).await;
    held.unwrap();
    assert!(siblings.into_iter().all(|answer| answer.is_ok()));
    assert_eq!(ran.load(Ordering::SeqCst), SIBLINGS);
    drop(snapshot);
    storage.close().await.unwrap();
}
