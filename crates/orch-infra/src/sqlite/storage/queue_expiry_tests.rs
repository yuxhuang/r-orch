//! The ordinary write queue's expiry and cancellation, on a real SQLite writer.
//!
//! A request carries a deadline from its lane (Claims 50 ms, Entities 200 ms). The
//! executor reads it twice: before BEGIN, and again once BEGIN IMMEDIATE holds the
//! write reservation. Both checks refuse at equality, and the engine sees the same
//! typed overload from either of them, so the rows below pin each check separately,
//! with the writer's clock and the request's deadline both private to the fixture.
//!
//! Every row parks one marker transaction on the sole writer, accepts the request
//! under test behind it, and releases the marker. Nothing sleeps: the marker's
//! release latch, the real post-submit probe and the writer's own clock decide the
//! order. The rows are infra rows. They say nothing about which engine route
//! issued a write, and they cannot place a deadline between the two checks by wall
//! clock; the post-BEGIN row therefore reads the real write reservation instead.
use super::*;
use crate::sqlite::WriteOutcome;
use orch_core::store::{Principal, Storage};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::task::JoinHandle;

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

async fn next<T>(storage: &SqliteStorage, events: &mut UnboundedReceiver<T>, operation: &str) -> T {
    await_test_result(storage, operation, events.recv())
        .await
        .unwrap_or_else(|| panic!("event source closed while waiting for {operation}"))
}

/// Creates marker `id` and counts how many times the callback ran.
fn marker(id: &'static str, runs: &Arc<AtomicUsize>) -> WriteWork {
    let runs = runs.clone();
    Box::new(move |unit| {
        runs.fetch_add(1, Ordering::SeqCst);
        unit.create(team(id))?;
        Ok(())
    })
}

#[derive(Clone, Copy)]
struct Case {
    lane: store::Lane,
    /// The lane's documented wait budget, which the first test pins to the real
    /// deadline the ordinary port computes.
    budget: Duration,
}
const ENTITIES: Case = Case {
    lane: store::Lane::Entities,
    budget: Duration::from_millis(200),
};
const CLAIMS: Case = Case {
    lane: store::Lane::Claims,
    budget: Duration::from_millis(50),
};

/// Where the writer's clock stands when the request behind the marker is examined.
#[derive(Clone, Copy)]
enum Clock {
    /// One nanosecond before the request's deadline: still live.
    JustBelow,
    /// Exactly the deadline: refused, whichever check sees it.
    AtDeadline,
}

struct Rig {
    _stop: StopTestWorkers,
    storage: SqliteStorage,
    temp: tempfile::TempDir,
    /// Private time base. The writer's clock reads `now`; requests below carry
    /// deadlines of `base + lane budget`.
    base: Instant,
    now: Arc<Mutex<Instant>>,
    /// Per ordinary write, in order: the real deadline minus the real time the
    /// port sampled, as the admission hook saw it.
    deltas: Arc<Mutex<Vec<Option<Duration>>>>,
    commits: Arc<AtomicUsize>,
    submitted: UnboundedReceiver<()>,
}

impl Rig {
    /// `private` lists the ordinal (in submission order) of every ordinary write
    /// that gets the private deadline `base + its lane delta`. All others carry
    /// none, and so cannot expire.
    fn open(private: &'static [usize], capacity: usize) -> Self {
        let base = Instant::now();
        let now = Arc::new(Mutex::new(base));
        let clock = now.clone();
        Self::open_with(
            private,
            capacity,
            base,
            now,
            Arc::new(move || *clock.lock().unwrap()),
        )
    }
    fn open_with(
        private: &'static [usize],
        capacity: usize,
        base: Instant,
        now: Arc<Mutex<Instant>>,
        clock: Arc<dyn Fn() -> Instant + Send + Sync>,
    ) -> Self {
        let (temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let deltas = Arc::new(Mutex::new(Vec::new()));
        let seen = deltas.clone();
        let ordinal = AtomicUsize::new(0);
        let commits = Arc::new(AtomicUsize::new(0));
        let counted = commits.clone();
        let (accepted, submitted) = unbounded_channel();
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                writer_capacity: capacity,
                unbounded_read_admission: true,
                write_admission: Some(Arc::new(move |sampled, deadline| {
                    let n = ordinal.fetch_add(1, Ordering::SeqCst);
                    let delta = deadline.map(|d| d.saturating_duration_since(sampled));
                    seen.lock().unwrap().push(delta);
                    private
                        .contains(&n)
                        .then(|| base + delta.expect("an ordinary write has a deadline"))
                })),
                writer_clock_wait: Some((clock, Arc::new(|_| {}))),
                // Counts every COMMIT the executor attempts and lets it proceed.
                writer_commit_probe: Some(Box::new(move |_| {
                    counted.fetch_add(1, Ordering::SeqCst);
                    None
                })),
                write_submitted_probe: Some(Arc::new(move || {
                    let _ = accepted.send(());
                })),
                ..Default::default()
            },
        )
        .unwrap();
        Self {
            _stop: StopTestWorkers(storage.owner.clone()),
            storage,
            temp,
            base,
            now,
            deltas,
            commits,
            submitted,
        }
    }
    fn set_clock(&self, at: Instant) {
        *self.now.lock().unwrap() = at;
    }
    fn commits(&self) -> usize {
        self.commits.load(Ordering::SeqCst)
    }
    async fn has(&self, id: &str) -> bool {
        let snapshot = await_test_result(
            &self.storage,
            "queue marker read snapshot",
            self.storage.read(owner()),
        )
        .await
        .unwrap();
        await_test_result(&self.storage, id, snapshot.get(EntityKind::Team, id))
            .await
            .unwrap()
            .is_some()
    }
    /// Joins the storage's workers before the directory goes: no thread outlives it.
    async fn shutdown(self) {
        await_test_result(
            &self.storage,
            "queue fixture worker joins",
            self.storage.close(),
        )
        .await
        .unwrap();
    }
    /// A separately tagged write with no deadline. Its commit says that everything
    /// queued before it has settled and that the executor is healthy.
    async fn barrier(&self) {
        let runs = Arc::new(AtomicUsize::new(0));
        await_test_result(
            &self.storage,
            "queue barrier commit",
            self.storage
                .write(owner(), store::Lane::Entities, marker("barrier", &runs)),
        )
        .await
        .unwrap();
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert!(self.has("barrier").await);
        assert!(self.storage.failure_state().failure().is_none());
    }
}

/// The marker that holds the writer inside a real write transaction.
struct Holder {
    release: std::sync::mpsc::Sender<()>,
    task: JoinHandle<store::Result<()>>,
}
impl Rig {
    /// Accepts the marker, and returns once its callback runs on the writer, after
    /// it created the row. The marker carries no deadline.
    async fn park(&mut self) -> Holder {
        let (entered, mut inside) = unbounded_channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let storage = self.storage.clone();
        let task = tokio::spawn(async move {
            storage
                .write(
                    owner(),
                    store::Lane::Entities,
                    Box::new(move |unit| {
                        unit.create(team("marker-a"))?;
                        entered.send(()).unwrap();
                        // A dropped sender also ends the wait and fails the row.
                        held.recv_timeout(TEST_WAIT)
                            .map_err(|_| backend("marker release lost"))?;
                        Ok(())
                    }),
                )
                .await
        });
        next(
            &self.storage,
            &mut self.submitted,
            "parked marker submission",
        )
        .await;
        next(&self.storage, &mut inside, "parked marker callback entry").await;
        Holder { release, task }
    }
    /// Releases the marker and requires it to commit.
    async fn release(&self, holder: Holder) {
        let Holder { release, task } = holder;
        release.send(()).unwrap();
        drop(release);
        await_test_result(&self.storage, "released queue marker result", task)
            .await
            .unwrap()
            .unwrap();
        assert!(self.has("marker-a").await);
    }
}

fn overloaded(error: &StoreError) -> bool {
    matches!(error, StoreError::Backend(_)) && error.to_string().contains("overloaded")
}

/// A request accepted behind the marker is examined by the executor only after
/// the release, against the private clock. Returns once everything has settled.
async fn accepted_behind_marker(case: Case, clock: Clock) {
    let mut rig = Rig::open(&[1], 64);
    let holder = rig.park().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let request = {
        let storage = rig.storage.clone();
        let work = marker("marker-b", &runs);
        tokio::spawn(async move { storage.write(owner(), case.lane, work).await })
    };
    next(&rig.storage, &mut rig.submitted, "queued write submission").await;
    // The deadline the ordinary port really computed for this lane.
    assert_eq!(rig.deltas.lock().unwrap()[1], Some(case.budget));
    let deadline = rig.base + case.budget;
    rig.set_clock(match clock {
        Clock::JustBelow => deadline - Duration::from_nanos(1),
        Clock::AtDeadline => deadline,
    });
    // The clock decides at the executor: neither the park nor the elapsed real
    // time before the release can change what the request is compared with.
    assert_eq!(runs.load(Ordering::SeqCst), 0, "queued behind the marker");
    rig.release(holder).await;
    let result = await_test_result(&rig.storage, "queued write result", request)
        .await
        .unwrap();
    rig.barrier().await;
    match clock {
        Clock::JustBelow => {
            result.unwrap();
            assert_eq!(runs.load(Ordering::SeqCst), 1, "a live request runs once");
            assert!(rig.has("marker-b").await);
            assert_eq!(rig.commits(), 3, "marker, request and barrier commit");
        }
        Clock::AtDeadline => {
            let error = result.unwrap_err();
            assert!(overloaded(&error), "{error:?}");
            assert_eq!(
                runs.load(Ordering::SeqCst),
                0,
                "an expired request never runs"
            );
            assert!(!rig.has("marker-b").await);
            assert_eq!(rig.commits(), 2, "only the marker and the barrier commit");
        }
    }
    rig.shutdown().await;
}

#[tokio::test]
async fn an_entities_write_below_its_deadline_runs_once_and_commits_behind_the_marker() {
    accepted_behind_marker(ENTITIES, Clock::JustBelow).await;
}
#[tokio::test]
async fn an_entities_write_at_its_deadline_is_refused_unrun_behind_the_marker() {
    accepted_behind_marker(ENTITIES, Clock::AtDeadline).await;
}
#[tokio::test]
async fn a_claims_write_below_its_deadline_runs_once_and_commits_behind_the_marker() {
    accepted_behind_marker(CLAIMS, Clock::JustBelow).await;
}
#[tokio::test]
async fn a_claims_write_at_its_deadline_is_refused_unrun_behind_the_marker() {
    accepted_behind_marker(CLAIMS, Clock::AtDeadline).await;
}

/// The same row through the retained attempt, whose result keeps the executor's
/// own outcome. A healthy writer that has not yet begun refuses at the first check:
/// no transaction was begun, and the outcome stays `NotStarted`.
async fn initial_equality_outcome(case: Case) {
    let mut rig = Rig::open(&[], 64);
    let holder = rig.park().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let deadline = rig.base + case.budget;
    let attempt = {
        let mut write = rig
            .storage
            .retained_write(owner(), case.lane, Some(deadline));
        let work = marker("marker-b", &runs);
        tokio::spawn(async move { write.attempt(work).await })
    };
    next(&rig.storage, &mut rig.submitted, "queued write submission").await;
    rig.set_clock(deadline);
    rig.release(holder).await;
    let attempt = await_test_result(&rig.storage, "first-check retained attempt result", attempt)
        .await
        .unwrap()
        .unwrap();
    assert!(overloaded(attempt.result.as_ref().unwrap_err()));
    assert_eq!(
        attempt.outcome,
        WriteOutcome::NotStarted,
        "no BEGIN was attempted"
    );
    assert_eq!(attempt.retry_code, None);
    assert!(!attempt.retryable());
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    rig.barrier().await;
    assert!(!rig.has("marker-b").await);
    assert_eq!(rig.commits(), 2);
    rig.shutdown().await;
}

#[tokio::test]
async fn an_entities_write_at_its_deadline_is_refused_by_the_first_check_before_begin() {
    initial_equality_outcome(ENTITIES).await;
}
#[tokio::test]
async fn a_claims_write_at_its_deadline_is_refused_by_the_first_check_before_begin() {
    initial_equality_outcome(CLAIMS).await;
}

/// The only waiting slot is taken by a live request. A further offer is refused
/// as overloaded at the door, which looks like expiry to the caller but is
/// neither a queued job, nor a commit, nor an executor event.
async fn capacity_refusal(case: Case) {
    let mut rig = Rig::open(&[1, 2], 1);
    let holder = rig.park().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let filler = {
        let storage = rig.storage.clone();
        let work = marker("marker-b", &runs);
        tokio::spawn(async move { storage.write(owner(), case.lane, work).await })
    };
    next(&rig.storage, &mut rig.submitted, "queued write submission").await;
    let offered_runs = Arc::new(AtomicUsize::new(0));
    // Separately tagged, with its own private deadline: live, not expiring.
    let error = await_test_result(
        &rig.storage,
        "capacity refusal result while the marker is parked",
        rig.storage
            .write(owner(), case.lane, marker("marker-c", &offered_runs)),
    )
    .await
    .unwrap_err();
    assert!(overloaded(&error), "{error:?}");
    assert_eq!(rig.deltas.lock().unwrap()[2], Some(case.budget));
    assert!(
        rig.submitted.try_recv().is_err(),
        "a refused offer is never accepted"
    );
    // The clock stays at the base: the accepted filler is live.
    rig.release(holder).await;
    await_test_result(&rig.storage, "accepted capacity filler result", filler)
        .await
        .unwrap()
        .unwrap();
    rig.barrier().await;
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(offered_runs.load(Ordering::SeqCst), 0);
    assert!(rig.has("marker-b").await);
    assert!(!rig.has("marker-c").await);
    assert_eq!(rig.commits(), 3, "marker, filler and barrier; no offer");
    rig.shutdown().await;
}

#[tokio::test]
async fn an_entities_offer_beyond_the_only_waiting_slot_is_refused_without_entering_the_queue() {
    capacity_refusal(ENTITIES).await;
}
#[tokio::test]
async fn a_claims_offer_beyond_the_only_waiting_slot_is_refused_without_entering_the_queue() {
    capacity_refusal(CLAIMS).await;
}

/// The second check. Its clock reads the real write reservation: the first sample
/// finds none and is live, the next finds the transaction's own BEGIN IMMEDIATE and
/// stands at the deadline. No wall-clock timing can place a deadline there.
async fn post_begin_equality(case: Case) {
    let base = Instant::now();
    let limit = base + Duration::from_secs(60);
    let observer: Arc<OnceLock<Mutex<rusqlite::Connection>>> = Arc::new(OnceLock::new());
    let held = Arc::new(AtomicUsize::new(0));
    let unexpected = Arc::new(AtomicUsize::new(0));
    // The probe is armed only for the attempts under test, so that no reservation
    // taken at another moment can turn a sample into a refusal.
    let armed = Arc::new(AtomicBool::new(false));
    let (probe, tally, strange, watching) = (
        observer.clone(),
        held.clone(),
        unexpected.clone(),
        armed.clone(),
    );
    let rig = Rig::open_with(
        &[],
        64,
        base,
        Arc::new(Mutex::new(base)),
        Arc::new(move || {
            let Some(connection) = probe.get().filter(|_| watching.load(Ordering::SeqCst)) else {
                return base;
            };
            let connection = connection.lock().unwrap();
            match connection.execute_batch("BEGIN IMMEDIATE") {
                Ok(()) => {
                    connection.execute_batch("ROLLBACK").unwrap();
                    limit - Duration::from_secs(1)
                }
                // Judged on the test thread: a panic here would end the writer.
                Err(error)
                    if error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) =>
                {
                    tally.fetch_add(1, Ordering::SeqCst);
                    limit
                }
                Err(_) => {
                    strange.fetch_add(1, Ordering::SeqCst);
                    limit - Duration::from_secs(1)
                }
            }
        }),
    );
    // A plain second connection on the same database file, only to probe the
    // write reservation without waiting for it.
    let probing = rusqlite::Connection::open(rig.temp.path().join("data").join("orch.db")).unwrap();
    probing.busy_timeout(Duration::ZERO).unwrap();
    assert!(observer.set(Mutex::new(probing)).is_ok());

    let runs = Arc::new(AtomicUsize::new(0));
    let mut expiring = rig.storage.retained_write(owner(), case.lane, Some(limit));
    armed.store(true, Ordering::SeqCst);
    let (attempt, receipt) = await_test_result(
        &rig.storage,
        "post-BEGIN expired attempt result",
        SqliteStorage::observe_not_started(expiring.attempt(marker("marker-b", &runs))),
    )
    .await;
    let attempt = attempt.unwrap();
    assert!(receipt, "no body ran and the rollback was clean");
    armed.store(false, Ordering::SeqCst);
    assert!(overloaded(attempt.result.as_ref().unwrap_err()));
    assert_eq!(
        held.load(Ordering::SeqCst),
        1,
        "exactly one sample saw the executor's own reservation"
    );
    assert_eq!(unexpected.load(Ordering::SeqCst), 0, "no other probe error");
    assert_eq!(
        attempt.outcome,
        WriteOutcome::RolledBack,
        "BEGIN succeeded and was rolled back, unlike the first-check refusal"
    );
    assert!(!attempt.retryable());
    assert_eq!(runs.load(Ordering::SeqCst), 0, "no body");
    assert_eq!(rig.commits(), 0, "no COMMIT");
    assert_eq!(
        rig.storage.failure_state().failure(),
        None,
        "a clean rollback"
    );
    // The reservation is released: another connection can take it.
    {
        let connection = observer.get().unwrap().lock().unwrap();
        connection.execute_batch("BEGIN IMMEDIATE").unwrap();
        connection.execute_batch("ROLLBACK").unwrap();
    }
    assert!(!rig.has("marker-b").await);

    // The same executor and the same clock, with a deadline that does not expire
    // at the second sample, commits: the refusal came from the recheck.
    let mut live =
        rig.storage
            .retained_write(owner(), case.lane, Some(limit + Duration::from_secs(1)));
    armed.store(true, Ordering::SeqCst);
    let (attempt, receipt) = await_test_result(
        &rig.storage,
        "post-BEGIN live attempt result",
        SqliteStorage::observe_not_started(live.attempt(marker("marker-c", &runs))),
    )
    .await;
    let attempt = attempt.unwrap();
    assert!(!receipt);
    armed.store(false, Ordering::SeqCst);
    attempt.result.unwrap();
    assert_eq!(attempt.outcome, WriteOutcome::Committed);
    assert_eq!(
        held.load(Ordering::SeqCst),
        2,
        "it too took the second sample"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(rig.commits(), 1);
    assert_eq!(unexpected.load(Ordering::SeqCst), 0, "no other probe error");
    assert!(rig.has("marker-c").await);
    rig.barrier().await;
    rig.shutdown().await;
}

#[tokio::test]
async fn an_entities_write_that_reaches_equality_after_begin_is_rolled_back_unrun() {
    post_begin_equality(ENTITIES).await;
}
#[tokio::test]
async fn a_claims_write_that_reaches_equality_after_begin_is_rolled_back_unrun() {
    post_begin_equality(CLAIMS).await;
}

/// The caller's task is aborted after the request was accepted. A live request
/// still runs and commits once. For an expired one these rows show only that nothing
/// ran and nothing committed; that it was examined and refused by the executor,
/// rather than dropped from the queue, is what the recovery rows below observe.
async fn cancelled_after_acceptance(case: Case, clock: Clock) {
    let mut rig = Rig::open(&[1], 64);
    let holder = rig.park().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let waiter = {
        let storage = rig.storage.clone();
        let work = marker("marker-b", &runs);
        tokio::spawn(async move { storage.write(owner(), case.lane, work).await })
    };
    next(&rig.storage, &mut rig.submitted, "queued write submission").await;
    waiter.abort();
    assert!(
        await_test_result(&rig.storage, "cancelled queued write waiter", waiter)
            .await
            .unwrap_err()
            .is_cancelled()
    );
    assert_eq!(runs.load(Ordering::SeqCst), 0, "still behind the marker");
    let deadline = rig.base + case.budget;
    rig.set_clock(match clock {
        Clock::JustBelow => deadline - Duration::from_nanos(1),
        Clock::AtDeadline => deadline,
    });
    rig.release(holder).await;
    rig.barrier().await;
    match clock {
        Clock::JustBelow => {
            assert_eq!(
                runs.load(Ordering::SeqCst),
                1,
                "cancellation withdraws nothing"
            );
            assert!(rig.has("marker-b").await);
            assert_eq!(rig.commits(), 3);
        }
        Clock::AtDeadline => {
            assert_eq!(runs.load(Ordering::SeqCst), 0);
            assert!(!rig.has("marker-b").await);
            assert_eq!(rig.commits(), 2);
        }
    }
    rig.shutdown().await;
}

#[tokio::test]
async fn an_entities_write_cancelled_after_acceptance_still_commits_once_while_live() {
    cancelled_after_acceptance(ENTITIES, Clock::JustBelow).await;
}
#[tokio::test]
async fn an_entities_write_cancelled_after_acceptance_is_refused_unrun_at_its_deadline() {
    cancelled_after_acceptance(ENTITIES, Clock::AtDeadline).await;
}
#[tokio::test]
async fn a_claims_write_cancelled_after_acceptance_still_commits_once_while_live() {
    cancelled_after_acceptance(CLAIMS, Clock::JustBelow).await;
}
#[tokio::test]
async fn a_claims_write_cancelled_after_acceptance_is_refused_unrun_at_its_deadline() {
    cancelled_after_acceptance(CLAIMS, Clock::AtDeadline).await;
}

/// The accepted attempt's future is dropped, as a cancelled caller's is, but the
/// retained write is kept. Once the executor has answered, its original receipt is
/// recovered, so what the executor did with the request is observed, not inferred
/// from the absence of effects: a live request committed, an expired one was
/// refused at the first check and never began.
async fn cancelled_attempt_recovers_its_original_receipt(case: Case, clock: Clock) {
    let mut rig = Rig::open(&[], 64);
    let holder = rig.park().await;
    let runs = Arc::new(AtomicUsize::new(0));
    let deadline = rig.base + case.budget;
    let mut write = rig
        .storage
        .retained_write(owner(), case.lane, Some(deadline));
    {
        let attempt = write.attempt(marker("marker-b", &runs));
        tokio::pin!(attempt);
        tokio::select! {
            biased;
            _ = next(&rig.storage, &mut rig.submitted, "queued write submission") => {}
            _ = &mut attempt => panic!("answered while the marker is parked"),
        }
        // The waiting future is dropped here, after the request was accepted.
    }
    assert_eq!(runs.load(Ordering::SeqCst), 0, "still behind the marker");
    rig.set_clock(match clock {
        Clock::JustBelow => deadline - Duration::from_nanos(1),
        Clock::AtDeadline => deadline,
    });
    rig.release(holder).await;
    let attempt = await_test_result(
        &rig.storage,
        "retained queued write receipt",
        write.receive(),
    )
    .await
    .unwrap();
    match clock {
        Clock::JustBelow => {
            attempt.result.unwrap();
            assert_eq!(attempt.outcome, WriteOutcome::Committed);
            assert_eq!(runs.load(Ordering::SeqCst), 1);
        }
        Clock::AtDeadline => {
            assert!(overloaded(attempt.result.as_ref().unwrap_err()));
            assert_eq!(attempt.outcome, WriteOutcome::NotStarted);
            assert_eq!(runs.load(Ordering::SeqCst), 0);
        }
    }
    rig.barrier().await;
    assert_eq!(rig.has("marker-b").await, matches!(clock, Clock::JustBelow));
    rig.shutdown().await;
}

#[tokio::test]
async fn an_entities_attempt_cancelled_after_acceptance_recovers_its_commit_while_live() {
    cancelled_attempt_recovers_its_original_receipt(ENTITIES, Clock::JustBelow).await;
}
#[tokio::test]
async fn an_entities_attempt_cancelled_after_acceptance_recovers_the_first_check_refusal_at_its_deadline()
 {
    cancelled_attempt_recovers_its_original_receipt(ENTITIES, Clock::AtDeadline).await;
}
#[tokio::test]
async fn a_claims_attempt_cancelled_after_acceptance_recovers_its_commit_while_live() {
    cancelled_attempt_recovers_its_original_receipt(CLAIMS, Clock::JustBelow).await;
}
#[tokio::test]
async fn a_claims_attempt_cancelled_after_acceptance_recovers_the_first_check_refusal_at_its_deadline()
 {
    cancelled_attempt_recovers_its_original_receipt(CLAIMS, Clock::AtDeadline).await;
}
