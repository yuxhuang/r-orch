//! Who takes the worker handle when the first close of a storage is cancelled.
//!
//! `close` stops admission, then hands a blocking job the sole join handle of the
//! owner thread. The job holds the slot mutex through the join, and a later close
//! that finds the slot empty returns `Ok(())` whatever the join returned. So the
//! original disposition (a clean join, or the worker panic mapped to a backend
//! error) belongs to whichever attempt took the handle, and a cancelled winner
//! has no second consumer. These rows pin that on the bare storage, with one
//! marker transaction parked on the writer so the join cannot finish early.
//!
//! The observation is `CloseControl`: per attempt, the point before the slot is
//! locked (which a test may hold), whether the handle was taken, and the mapped
//! outcome, sent under the slot mutex. It joins nothing and translates no error.
//! The panic twin raises one unwind on the writer thread after the callback
//! returned and before COMMIT, outside the callback's panic containment.
//! Nothing here sleeps; the diagnostic bound ends a wait only to fail the row.
use super::*;
use crate::data_dir::{DataDir, DataDirError, Holder, LockKind};
use orch_core::store::{Principal, Storage};
use std::future::Future;
use std::path::PathBuf;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

const PANICKED: &str = "SQLite worker panicked";

fn owner() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "test".into(),
        },
    }
}
fn team(id: &str) -> Entity {
    Entity::Team(Box::new(
        serde_json::from_value(serde_json::json!({
            "id": id, "name": id, "status": "active", "members": [],
            "task_pool": [], "lead_agent_id": "a", "created_at": "opaque",
            "updated_at": "opaque", "config": {"auto_claim": false}
        }))
        .unwrap(),
    ))
}
fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

async fn next<T>(storage: &SqliteStorage, events: &mut UnboundedReceiver<T>, operation: &str) -> T {
    await_test_result(storage, operation, events.recv())
        .await
        .unwrap_or_else(|| panic!("event source closed while waiting for {operation}"))
}
fn nothing_yet<T: std::fmt::Debug>(events: &mut UnboundedReceiver<T>, what: &str) {
    if let Ok(event) = events.try_recv() {
        panic!("{what}: unexpected {event:?}");
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Twin {
    /// The callback returns and the executor commits. Every close joins cleanly.
    Normal,
    /// The writer thread unwinds after the callback and before COMMIT, so the
    /// join of the owner thread is the mapped worker panic.
    Panic,
}
impl Twin {
    fn check(self, result: &store::Result<()>) {
        match (self, result) {
            (Self::Normal, Ok(())) => {}
            (Self::Panic, Err(error @ StoreError::Backend(_))) => {
                assert!(error.to_string().contains(PANICKED), "{error:?}");
            }
            (twin, result) => panic!("twin panic={}: {result:?}", twin == Self::Panic),
        }
    }
    fn matches(self, event: &CloseEvent, attempt: usize) {
        let CloseEvent::Result(at, outcome) = event else {
            panic!("expected a result, got {event:?}");
        };
        assert_eq!(*at, attempt, "result of another attempt: {event:?}");
        match (self, outcome) {
            (Self::Normal, Ok(())) => {}
            (Self::Panic, Err(text)) => assert!(text.contains(PANICKED), "{text}"),
            _ => panic!("unexpected outcome {outcome:?}"),
        }
    }
}

struct Rig {
    stop: StopTestWorkers,
    storage: SqliteStorage,
    data: Arc<DataDir>,
    path: PathBuf,
    temp: tempfile::TempDir,
    twin: Twin,
    control: Arc<CloseControl>,
    closes: UnboundedReceiver<CloseEvent>,
    /// One event per writer callback, sent after its user work returned.
    exits: UnboundedReceiver<()>,
    /// The attempt whose real inner close future polled to `Pending`.
    pending: UnboundedReceiver<usize>,
    pending_tx: UnboundedSender<usize>,
}

/// The parked marker transaction. Dropping it before `release` ends the wait with
/// an error, which fails the row.
struct Staged {
    release: std::sync::mpsc::Sender<()>,
}

impl Rig {
    fn open(twin: Twin) -> Self {
        let (temp, data) = crate::sqlite::test_data();
        let path = temp.path().join("data");
        let data = Arc::new(data);
        let (control, closes) = CloseControl::new();
        let (exit, exits) = unbounded_channel();
        let (pending_tx, pending) = unbounded_channel();
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                unbounded_read_admission: true,
                write_admission: Some(Arc::new(|_, _| None)),
                close_control: Some(control.clone()),
                // Runs on the writer thread, outside the callback's containment.
                write_completion_probe: Some(Arc::new(move |_| {
                    let _ = exit.send(());
                    if twin == Twin::Panic {
                        panic!("synthetic writer unwind before COMMIT");
                    }
                })),
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            stop: StopTestWorkers(storage.owner.clone()),
            storage,
            data,
            path,
            temp,
            twin,
            control,
            closes,
            exits,
            pending,
            pending_tx,
        }
    }

    /// Creates the marker inside a real writer callback and parks it, then drops
    /// the waiter that submitted it. The callback keeps running without it.
    async fn stage(&mut self) -> Staged {
        let (staged, mut inside) = unbounded_channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let storage = self.storage.clone();
        let waiter = tokio::spawn(async move {
            storage
                .write(
                    owner(),
                    store::Lane::Entities,
                    Box::new(move |unit| {
                        unit.create(team("close-marker"))?;
                        staged.send(()).unwrap();
                        held.recv_timeout(TEST_WAIT)
                            .map_err(|_| backend("marker release lost"))?;
                        Ok(())
                    }),
                )
                .await
        });
        next(&self.storage, &mut inside, "parked close marker").await;
        waiter.abort();
        assert!(
            await_test_result(&self.storage, "cancelled marker waiter", waiter)
                .await
                .unwrap_err()
                .is_cancelled()
        );
        nothing_yet(
            &mut self.exits,
            "the cancelled waiter's callback is still parked",
        );
        Staged { release }
    }

    /// The real close of this storage. Its announcement is sent only after the
    /// inner future polled to `Pending`, so it is an await entry and nothing more.
    fn close_future(&self) -> impl Future<Output = store::Result<()>> + Send + 'static {
        let storage = self.storage.clone();
        let announce = self.pending_tx.clone();
        // Close calls are launched one at a time, so this is the id the call gets.
        let attempt = self.control.attempts();
        async move {
            let mut close = Box::pin(async move { storage.close().await });
            let mut announced = false;
            std::future::poll_fn(move |cx| {
                let polled = close.as_mut().poll(cx);
                if polled.is_pending() && !std::mem::replace(&mut announced, true) {
                    let _ = announce.send(attempt);
                }
                polled
            })
            .await
        }
    }
    /// Launches a close driver and returns once its close is genuinely waiting.
    async fn drive(&mut self) -> (usize, JoinHandle<store::Result<()>>) {
        let attempt = self.control.attempts();
        let driver = tokio::spawn(self.close_future());
        assert_eq!(
            next(
                &self.storage,
                &mut self.pending,
                "close driver to enter Pending"
            )
            .await,
            attempt
        );
        (attempt, driver)
    }
    async fn expect(&mut self, expected: CloseEvent) {
        assert_eq!(
            next(&self.storage, &mut self.closes, "close slot event").await,
            expected
        );
    }
    /// The attempt's own mapped outcome, as sent under the slot mutex.
    async fn recorded_result(&mut self, attempt: usize) -> std::result::Result<(), String> {
        let event = next(&self.storage, &mut self.closes, "mapped close result").await;
        self.twin.matches(&event, attempt);
        let CloseEvent::Result(_, outcome) = event else {
            unreachable!("checked by matches")
        };
        outcome
    }
    /// The attempt that took the handle recorded the twin's outcome.
    async fn expect_result(&mut self, attempt: usize) {
        let _ = self.recorded_result(attempt).await;
    }
    /// What a surviving driver returned is exactly what its job recorded.
    async fn expect_returned(&mut self, attempt: usize, returned: &store::Result<()>) {
        self.twin.check(returned);
        let recorded = self.recorded_result(attempt).await;
        assert_eq!(
            recorded,
            returned.as_ref().map(|_| ()).map_err(ToString::to_string),
            "the job sent the outcome it returned"
        );
    }
    /// Releases the parked writer and waits for the callback to leave it.
    async fn release(&mut self, staged: Staged) {
        staged.release.send(()).unwrap();
        drop(staged);
        next(&self.storage, &mut self.exits, "close marker callback exit").await;
    }
    /// A close after the handle was taken: it finds the slot empty and says `Ok`.
    async fn close_on_empty_slot(&mut self, attempt: usize) {
        await_test_result(
            &self.storage,
            "empty-slot close result",
            self.storage.close(),
        )
        .await
        .unwrap();
        self.expect(CloseEvent::BeforeSlot(attempt)).await;
        self.expect(CloseEvent::Empty(attempt)).await;
        self.expect(CloseEvent::Result(attempt, Ok(()))).await;
    }

    /// Every event is accounted for, and the directory lock is exclusive while the
    /// explicit handle lives and free once every owner has dropped. The marker is
    /// committed after a normal close and absent after the unwind before COMMIT.
    async fn finish(self) {
        let Self {
            stop,
            storage,
            data,
            path,
            temp,
            twin,
            control: _,
            mut closes,
            mut exits,
            ..
        } = self;
        nothing_yet(&mut closes, "an event no row accounted for");
        nothing_yet(&mut exits, "a callback exit no row accounted for");
        assert!(
            matches!(
                DataDir::acquire(&path, &holder()),
                Err(DataDirError::Held(_))
            ),
            "the explicit handle keeps the directory held"
        );
        drop(stop);
        drop(storage);
        drop(data);
        let again = DataDir::acquire(&path, &holder()).expect("one fresh acquisition");
        let fresh = SqliteStorage::open(
            Arc::new(again),
            StorageOptions {
                unbounded_read_admission: true,
                write_admission: Some(Arc::new(|_, _| None)),
                ..Default::default()
            },
        )
        .unwrap();
        let snapshot = await_test_result(&fresh, "reopened read snapshot", fresh.read(owner()))
            .await
            .unwrap();
        let committed = await_test_result(
            &fresh,
            "reopened close marker",
            snapshot.get(EntityKind::Team, "close-marker"),
        )
        .await
        .unwrap()
        .is_some();
        assert_eq!(committed, twin == Twin::Normal, "marker durability");
        drop(snapshot);
        await_test_result(&fresh, "reopened storage close", fresh.close())
            .await
            .unwrap();
        drop(fresh);
        drop(temp);
    }
}

/// A control for the row family: the retained driver owns the close and its result,
/// and an unrelated waiter on it is cancelled between the real `Pending` and the
/// release. The waiter holds a real client handle of the storage, as a daemon task
/// would, and learns of the driver's end through a channel the driver feeds. What
/// it pins is that dropping such a handle with the first close in flight neither
/// ends the close nor takes the worker handle. It cannot show that cancelling the
/// close itself keeps the join: the rows below do.
#[tokio::test]
async fn cancelling_only_an_observer_of_the_first_close_leaves_its_driver_and_result_intact() {
    let mut rig = Rig::open(Twin::Normal);
    let staged = rig.stage().await;
    let (done, observed) = tokio::sync::watch::channel(false);
    let close = rig.close_future();
    let driver = tokio::spawn(async move {
        let result = close.await;
        let _ = done.send(true);
        result
    });
    assert_eq!(
        next(
            &rig.storage,
            &mut rig.pending,
            "observed close to enter Pending"
        )
        .await,
        0,
        "the real close is waiting"
    );
    let (subscribed, mut acknowledged) = unbounded_channel();
    let mut watching = observed.clone();
    let client = rig.storage.clone();
    let observer = tokio::spawn(async move {
        let _client = client;
        subscribed.send(()).unwrap();
        watching.changed().await
    });
    next(
        &rig.storage,
        &mut acknowledged,
        "close observer subscription",
    )
    .await;
    observer.abort();
    assert!(
        await_test_result(&rig.storage, "cancelled close observer", observer)
            .await
            .unwrap_err()
            .is_cancelled()
    );
    // The latch is still held: the callback has not returned and the driver is open.
    nothing_yet(&mut rig.exits, "the parked callback");
    assert!(!driver.is_finished());
    assert!(!*observed.borrow());
    rig.release(staged).await;
    await_test_result(&rig.storage, "observed close driver result", driver)
        .await
        .unwrap()
        .unwrap();
    rig.expect(CloseEvent::BeforeSlot(0)).await;
    rig.expect(CloseEvent::Took(0)).await;
    rig.expect(CloseEvent::Result(0, Ok(()))).await;
    rig.finish().await;
}

/// A boundary control, not slot coverage: a close that was never polled has begun
/// nothing, so a new write still commits before the first effective close.
#[tokio::test]
async fn a_close_future_dropped_before_its_first_poll_stops_nothing() {
    let mut rig = Rig::open(Twin::Normal);
    drop(rig.storage.close());
    assert_eq!(rig.control.attempts(), 0, "no close was ever begun");
    nothing_yet(&mut rig.closes, "an unpolled close");
    // Admission is still open, so a new write commits before any effective close.
    await_test_result(
        &rig.storage,
        "write following unpolled close",
        rig.storage.write(
            owner(),
            store::Lane::Entities,
            Box::new(|unit| {
                unit.create(team("close-marker"))?;
                Ok(())
            }),
        ),
    )
    .await
    .unwrap();
    next(
        &rig.storage,
        &mut rig.exits,
        "unpolled-close control write exit",
    )
    .await;
    await_test_result(
        &rig.storage,
        "unpolled-close control join",
        rig.storage.close(),
    )
    .await
    .unwrap();
    rig.expect(CloseEvent::BeforeSlot(0)).await;
    rig.expect(CloseEvent::Took(0)).await;
    rig.expect(CloseEvent::Result(0, Ok(()))).await;
    rig.finish().await;
}

async fn retained_driver_returns_the_original_disposition(twin: Twin) {
    let mut rig = Rig::open(twin);
    let staged = rig.stage().await;
    let (attempt, driver) = rig.drive().await;
    rig.expect(CloseEvent::BeforeSlot(attempt)).await;
    rig.expect(CloseEvent::Took(attempt)).await;
    nothing_yet(&mut rig.exits, "the parked callback");
    assert!(!driver.is_finished());
    rig.release(staged).await;
    let result = await_test_result(&rig.storage, "retained first close driver result", driver)
        .await
        .unwrap();
    rig.expect_returned(attempt, &result).await;
    rig.finish().await;
}

#[tokio::test]
async fn a_retained_first_close_returns_the_clean_join_it_took() {
    retained_driver_returns_the_original_disposition(Twin::Normal).await;
}
#[tokio::test]
async fn a_retained_first_close_returns_the_worker_panic_it_took() {
    retained_driver_returns_the_original_disposition(Twin::Panic).await;
}

/// The first waiter is cancelled while its blocking job is held before the slot.
/// With no other close, that same job still takes the handle and reports the
/// original outcome; cancelling before the take transfers nothing.
async fn cancelled_before_take_and_the_first_job_still_wins(twin: Twin) {
    let mut rig = Rig::open(twin);
    let staged = rig.stage().await;
    let gate = rig.control.gate(0);
    let (first, driver) = rig.drive().await;
    rig.expect(CloseEvent::BeforeSlot(first)).await;
    driver.abort();
    assert!(
        await_test_result(&rig.storage, "cancelled close driver", driver)
            .await
            .unwrap_err()
            .is_cancelled()
    );
    nothing_yet(&mut rig.closes, "the gated job has not locked the slot");
    nothing_yet(&mut rig.exits, "the parked callback");
    gate.send(()).unwrap();
    rig.expect(CloseEvent::Took(first)).await;
    rig.release(staged).await;
    rig.expect_result(first).await;
    rig.close_on_empty_slot(1).await;
    rig.finish().await;
}

#[tokio::test]
async fn a_first_close_cancelled_before_the_slot_still_joins_the_worker_cleanly() {
    cancelled_before_take_and_the_first_job_still_wins(Twin::Normal).await;
}
#[tokio::test]
async fn a_first_close_cancelled_before_the_slot_still_reports_the_worker_panic() {
    cancelled_before_take_and_the_first_job_still_wins(Twin::Panic).await;
}

/// A second close arrives while the first job is still held before the slot, and
/// takes the handle. The writer is released only after that take, never after a
/// wait for its join, and the survivor returns the original outcome from its own
/// join. The first job then finds the slot empty.
async fn cancelled_before_take_and_the_survivor_wins(twin: Twin) {
    let mut rig = Rig::open(twin);
    let staged = rig.stage().await;
    let gate = rig.control.gate(0);
    let (first, driver) = rig.drive().await;
    rig.expect(CloseEvent::BeforeSlot(first)).await;
    driver.abort();
    assert!(
        await_test_result(&rig.storage, "cancelled close driver", driver)
            .await
            .unwrap_err()
            .is_cancelled()
    );
    let (survivor, second) = rig.drive().await;
    assert_eq!(survivor, 1);
    rig.expect(CloseEvent::BeforeSlot(survivor)).await;
    rig.expect(CloseEvent::Took(survivor)).await;
    nothing_yet(&mut rig.closes, "the gated first job");
    nothing_yet(&mut rig.exits, "the parked callback");
    rig.release(staged).await;
    let result = await_test_result(&rig.storage, "surviving second close driver result", second)
        .await
        .unwrap();
    rig.expect_returned(survivor, &result).await;
    gate.send(()).unwrap();
    rig.expect(CloseEvent::Empty(first)).await;
    rig.expect(CloseEvent::Result(first, Ok(()))).await;
    rig.finish().await;
}

#[tokio::test]
async fn a_second_close_that_takes_the_slot_first_returns_the_clean_join() {
    cancelled_before_take_and_the_survivor_wins(Twin::Normal).await;
}
#[tokio::test]
async fn a_second_close_that_takes_the_slot_first_returns_the_worker_panic() {
    cancelled_before_take_and_the_survivor_wins(Twin::Panic).await;
}

/// The first waiter is cancelled after its job took the handle. Only that job's
/// own mapped result carries the disposition; a later close finds an empty slot
/// and says `Ok(())` in both twins.
async fn cancelled_after_take(twin: Twin) {
    let mut rig = Rig::open(twin);
    let staged = rig.stage().await;
    let (first, driver) = rig.drive().await;
    rig.expect(CloseEvent::BeforeSlot(first)).await;
    rig.expect(CloseEvent::Took(first)).await;
    driver.abort();
    assert!(
        await_test_result(&rig.storage, "cancelled close driver", driver)
            .await
            .unwrap_err()
            .is_cancelled()
    );
    nothing_yet(&mut rig.exits, "the parked callback");
    rig.release(staged).await;
    rig.expect_result(first).await;
    rig.close_on_empty_slot(1).await;
    rig.finish().await;
}

#[tokio::test]
async fn a_first_close_cancelled_after_the_take_still_records_the_clean_join() {
    cancelled_after_take(Twin::Normal).await;
}
#[tokio::test]
async fn a_first_close_cancelled_after_the_take_still_records_the_worker_panic_beside_a_clean_second()
 {
    cancelled_after_take(Twin::Panic).await;
}
