//! The per-request commit fence (E155): a request that armed it has every COMMIT
//! attempt ordered with the publication of its latch.
use super::*;
use std::cell::Cell;
use std::sync::atomic::AtomicUsize;

struct Fence {
    publish: Arc<Mutex<()>>,
    latch: Arc<AtomicBool>,
    refused: Arc<AtomicBool>,
}
impl Fence {
    fn new(latched: bool) -> Self {
        Self {
            publish: Arc::new(Mutex::new(())),
            latch: Arc::new(AtomicBool::new(latched)),
            refused: Arc::new(AtomicBool::new(false)),
        }
    }
    fn arm(&self) {
        arm_commit_fence(
            self.publish.clone(),
            self.latch.clone(),
            self.refused.clone(),
        );
    }
    /// A publisher: stores the latch only while holding the publication lock.
    fn publish(&self) {
        let _publishing = self.publish.lock().unwrap();
        self.latch.store(true, Ordering::SeqCst);
    }
    fn refused(&self) -> bool {
        self.refused.load(Ordering::SeqCst)
    }
}

fn connection_with_table(data: &DataDir) -> ConnectionHandle<'_> {
    let connection = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    connection
        .execute_batch("CREATE TABLE fenced(id INTEGER PRIMARY KEY) STRICT")
        .unwrap();
    connection
}

fn rows(connection: &rusqlite::Connection) -> i64 {
    connection
        .query_row("SELECT count(*) FROM fenced", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn a_latch_set_before_the_commit_refuses_it_and_rolls_the_request_back() {
    let (_root, data) = test_data();
    let mut connection = connection_with_table(&data);
    let gate = Gate::install(&mut connection).unwrap();
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    let fence = Fence::new(true);
    let calls = Cell::new(0);
    let error = execute_episode(
        &mut connection,
        &gate,
        &state,
        &episode,
        &Instant::now,
        &|_| {},
        |tx| {
            calls.set(calls.get() + 1);
            tx.execute("INSERT INTO fenced VALUES(1)", [])?;
            fence.arm();
            Ok(())
        },
    )
    .unwrap_err();
    assert!(
        matches!(
            &error,
            SqliteError::Sql(rusqlite::Error::SqliteFailure(failure, _))
                if failure.code == rusqlite::ErrorCode::ConstraintViolation
        ),
        "{error:?}"
    );
    assert_eq!(calls.get(), 1, "the callback never replays");
    assert!(fence.refused(), "the request's marker names the refusal");
    assert!(connection.is_autocommit(), "the transaction is closed");
    assert_eq!(rows(&connection), 0, "rows unchanged");
    assert_eq!(episode.snapshot().0, WriteOutcome::RolledBack);
    assert_eq!(episode.snapshot().1, None, "a refusal is not retried");
    assert!(state.failure().is_none(), "a refusal latches nothing");
}

#[test]
fn a_clear_latch_commits_and_a_publisher_waits_for_the_attempt() {
    let (_root, data) = test_data();
    let mut connection = connection_with_table(&data);
    let gate = Gate::install(&mut connection).unwrap();
    let fence = Fence::new(false);
    let (entered, in_commit) = mpsc::sync_channel::<()>(1);
    let (go, resume) = mpsc::sync_channel::<()>(1);
    // Inside the fence and before COMMIT's own work: the attempt is under way.
    *gate.commit_probe.lock().unwrap() = Some(Box::new(move |_| {
        entered.send(()).unwrap();
        resume.recv_timeout(BOUND).unwrap();
        None
    }));
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    std::thread::scope(|scope| {
        let executor = scope.spawn(|| {
            let result = execute_episode(
                &mut connection,
                &gate,
                &state,
                &episode,
                &Instant::now,
                &|_| {},
                |tx| {
                    tx.execute("INSERT INTO fenced VALUES(1)", [])?;
                    fence.arm();
                    Ok(())
                },
            );
            (result.is_ok(), connection)
        });
        in_commit.recv_timeout(BOUND).unwrap();
        // The attempt holds the lock: a publisher cannot slip in, however it
        // arrives, and nothing is published yet. Observed here, asserted after
        // the attempt is released, so a failure cannot strand the writer.
        let held_during = fence.publish.try_lock().is_err();
        let publisher = scope.spawn(|| fence.publish());
        let published_during = fence.latch.load(Ordering::SeqCst);
        go.send(()).unwrap();
        let (committed, connection) = executor.join().unwrap();
        publisher.join().unwrap();
        assert!(held_during, "the attempt did not hold the publication lock");
        assert!(!published_during, "published inside the attempt");
        assert!(committed, "COMMIT won and its success is honored");
        assert_eq!(rows(&connection), 1);
        // Published after the attempt, which it did not refuse.
        assert!(fence.latch.load(Ordering::SeqCst));
        assert!(!fence.refused());
    });
    assert_eq!(episode.snapshot().0, WriteOutcome::Committed);
    // Released on return: the next publisher is not held up.
    assert!(fence.publish.try_lock().is_ok());
}

fn busy_once(gate: &Gate, attempts: Arc<AtomicUsize>) {
    *gate.commit_probe.lock().unwrap() = Some(Box::new(move |tx| {
        // The retry is of this same open transaction, never a rebuilt one.
        assert!(!tx.is_autocommit());
        if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            Some(Err(injected_sql(5)))
        } else {
            None
        }
    }));
}

#[test]
fn a_latch_published_between_busy_attempts_refuses_the_retry() {
    let (_root, data) = test_data();
    let mut connection = connection_with_table(&data);
    let gate = Gate::install(&mut connection).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    busy_once(&gate, attempts.clone());
    let fence = Fence::new(false);
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    let calls = Cell::new(0);
    let waits = Cell::new(0);
    let error = execute_episode(
        &mut connection,
        &gate,
        &state,
        &episode,
        &Instant::now,
        &|_| {
            // Between the attempts the fence is released: this publisher takes
            // the lock on the writer thread itself, and a held fence would
            // deadlock here.
            waits.set(waits.get() + 1);
            fence.publish();
        },
        |tx| {
            calls.set(calls.get() + 1);
            tx.execute("INSERT INTO fenced VALUES(1)", [])?;
            fence.arm();
            Ok(())
        },
    )
    .unwrap_err();
    assert!(matches!(error, SqliteError::Sql(_)), "{error:?}");
    assert_eq!(waits.get(), 1, "one BUSY pause");
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "the retry was refused before COMMIT was attempted again"
    );
    assert_eq!(calls.get(), 1);
    assert!(fence.refused());
    assert!(connection.is_autocommit());
    assert_eq!(rows(&connection), 0, "rows unchanged");
    assert_eq!(episode.snapshot().0, WriteOutcome::RolledBack);
}

#[test]
fn a_clear_latch_lets_a_busy_retry_commit_and_the_fence_is_free_between_attempts() {
    let (_root, data) = test_data();
    let mut connection = connection_with_table(&data);
    let gate = Gate::install(&mut connection).unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    busy_once(&gate, attempts.clone());
    let fence = Fence::new(false);
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    let free_between = Cell::new(false);
    execute_episode(
        &mut connection,
        &gate,
        &state,
        &episode,
        &Instant::now,
        &|_| free_between.set(fence.publish.try_lock().is_ok()),
        |tx| {
            tx.execute("INSERT INTO fenced VALUES(1)", [])?;
            fence.arm();
            Ok(())
        },
    )
    .unwrap();
    assert!(free_between.get());
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(!fence.refused());
    assert_eq!(rows(&connection), 1);
    assert_eq!(episode.snapshot().0, WriteOutcome::Committed);
}

#[test]
fn an_armed_fence_never_outlives_its_request() {
    let (_root, data) = test_data();
    let mut connection = connection_with_table(&data);
    let gate = Gate::install(&mut connection).unwrap();
    let state = FailureState::new();
    // A request that armed a set latch and then failed before COMMIT...
    let failed = Fence::new(true);
    let episode = Episode::new(state.clone(), None);
    assert!(
        execute_episode(
            &mut connection,
            &gate,
            &state,
            &episode,
            &Instant::now,
            &|_| {},
            |tx| {
                tx.execute("INSERT INTO fenced VALUES(1)", [])?;
                failed.arm();
                Err::<(), _>(SqliteError::Overloaded)
            },
        )
        .is_err()
    );
    // ...one that armed and unwound...
    let unwound = Fence::new(true);
    let episode = Episode::new(state.clone(), None);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = execute_episode(
            &mut connection,
            &gate,
            &state,
            &episode,
            &Instant::now,
            &|_| {},
            |tx| {
                tx.execute("INSERT INTO fenced VALUES(2)", [])?;
                unwound.arm();
                if true {
                    panic!("callback unwinds after arming");
                }
                Ok(())
            },
        );
    }));
    assert!(result.is_err());
    assert_eq!(rows(&connection), 0);
    // ...leave nothing behind: an unarmed request commits as it always did,
    // though both latches are still set.
    let episode = Episode::new(state.clone(), None);
    execute_episode(
        &mut connection,
        &gate,
        &state,
        &episode,
        &Instant::now,
        &|_| {},
        |tx| {
            tx.execute("INSERT INTO fenced VALUES(3)", [])?;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(rows(&connection), 1);
    assert_eq!(episode.snapshot().0, WriteOutcome::Committed);
    assert!(!failed.refused() && !unwound.refused());
}

/// Whether this thread's fence slot holds an armed fence. The writer thread's
/// slot is the only state `FenceScope` manages, so this reads it directly
/// rather than inferring it from a later request's behaviour: a later request
/// clears the slot on entry and would mask a missing clear on exit.
fn slot_armed() -> bool {
    COMMIT_FENCE.with(|slot| slot.borrow().is_some())
}

#[test]
fn a_callback_that_unwinds_after_arming_leaves_the_slot_clear_before_any_new_request() {
    let (_root, data) = test_data();
    let mut connection = connection_with_table(&data);
    let gate = Gate::install(&mut connection).unwrap();
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    let fence = Fence::new(false);
    let armed_before = slot_armed();
    let armed_in_callback = Cell::new(false);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = execute_episode(
            &mut connection,
            &gate,
            &state,
            &episode,
            &Instant::now,
            &|_| {},
            |tx| -> Result<()> {
                tx.execute("INSERT INTO fenced VALUES(1)", [])?;
                fence.arm();
                armed_in_callback.set(slot_armed());
                panic!("callback unwinds after arming");
            },
        );
    }));
    // Observed on this same thread straight after the unwind: no request has
    // started since, so only the scope's exit can have cleared the slot.
    let armed_after = slot_armed();
    assert!(!armed_before, "the slot started empty");
    assert!(armed_in_callback.get(), "the callback armed the slot");
    let payload = result.expect_err("the callback's panic reaches the caller");
    assert_eq!(
        payload.downcast_ref::<&str>(),
        Some(&"callback unwinds after arming"),
        "the unwind came from the callback"
    );
    assert!(!armed_after, "an unwound request left its fence armed");
}

#[test]
fn a_stale_fence_seeded_before_a_request_is_cleared_inside_its_callback() {
    let (_root, data) = test_data();
    let mut connection = connection_with_table(&data);
    let gate = Gate::install(&mut connection).unwrap();
    let state = FailureState::new();
    let episode = Episode::new(state.clone(), None);
    // A fence left by an earlier request, latch set: were it still armed at
    // COMMIT it would refuse the request below.
    let stale = Fence::new(true);
    stale.arm();
    let armed_before = slot_armed();
    let armed_in_callback = Cell::new(true);
    let result = execute_episode(
        &mut connection,
        &gate,
        &state,
        &episode,
        &Instant::now,
        &|_| {},
        |tx| {
            // The first thing the callback sees, before its own work and before
            // the request's exit could clear anything.
            armed_in_callback.set(slot_armed());
            tx.execute("INSERT INTO fenced VALUES(1)", [])?;
            Ok(())
        },
    );
    assert!(armed_before, "the stale fence was armed before entry");
    assert!(
        !armed_in_callback.get(),
        "a stale fence was still armed when the callback ran"
    );
    assert!(result.is_ok(), "{result:?}");
    assert!(!stale.refused(), "the stale fence never reached COMMIT");
    assert_eq!(rows(&connection), 1);
}
