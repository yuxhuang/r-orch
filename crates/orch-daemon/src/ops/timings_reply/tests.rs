//! Every row is written through storage or scripted; nothing is dispatched.

use super::*;
use crate::ops::OpContext;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{
    Caller, Cursor, Lane, Principal, ReadSnapshot, Revision, Storage, StorageExt, StoreError,
    UnitOfWork,
};
use orch_domain::DomainError;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::StorageOptions;
use orch_proto::bounded::Id;
use orch_proto::frame::RequestId;
use orch_proto::handshake::{self, CallerKind, Session, SessionMode};
use orch_proto::ops::args::{RunGetArgs, RunTimingsArgs};
use orch_proto::v3::key::RequestKey;
use serde_json::json;
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use tokio::sync::oneshot;

const PROJECT: &str = "test-project";
const OBSERVED: u64 = 73;
const REFUSAL: &str =
    "run timings: the result is more than the 100663296-byte local transport bound";
/// Only bounds a test that would otherwise hang.
const PATIENCE: Duration = Duration::from_secs(30);

/// A storage clock that reads what a test set, moves on by `step` after every
/// reading, and can hold one reading until the test releases it.
#[derive(Default)]
struct TestClock {
    now: AtomicI64,
    step: AtomicI64,
    hold: Mutex<Option<Hold>>,
}

struct Hold {
    reached: oneshot::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl TestClock {
    fn set(&self, now_ms: i64, step_ms: i64) {
        self.now.store(now_ms, Ordering::SeqCst);
        self.step.store(step_ms, Ordering::SeqCst);
    }

    /// Hold the next reading. Returns what says it is held and what lets it go.
    fn hold_next(&self) -> (oneshot::Receiver<()>, mpsc::SyncSender<()>) {
        let (reached, held) = oneshot::channel();
        let (release, released) = mpsc::sync_channel(1);
        *self.hold.lock().unwrap() = Some(Hold {
            reached,
            release: released,
        });
        (held, release)
    }
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        let now = self
            .now
            .fetch_add(self.step.load(Ordering::SeqCst), Ordering::SeqCst);
        // Taken in its own statement, so the lock is not held while waiting and
        // the writer of the awaited commit can read the clock.
        let hold = self.hold.lock().unwrap().take();
        if let Some(hold) = hold {
            let _ = hold.reached.send(());
            hold.release
                .recv_timeout(PATIENCE)
                .expect("the test releases a held reading");
        }
        now
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

fn owner() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "test-owner".into(),
        },
        project: PROJECT.into(),
    }
}

fn session() -> OpContext {
    OpContext::new(Session {
        caller: handshake::Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    })
}

fn authority<'a>(caller: &'a Caller, session: &'a OpContext) -> Authority<'a> {
    Authority {
        project: PROJECT,
        caller,
        session: Some(session),
        lease: None,
    }
}

fn frame(req: Request) -> RequestFrame3 {
    RequestFrame3 {
        id: RequestId(17_u64.try_into().unwrap()),
        key: Some(RequestKey::new("test-read-key-0001").unwrap()),
        req,
        expected_revision: None,
        page: None,
        agent_limit: Default::default(),
    }
}

fn timings_request() -> RequestFrame3 {
    frame(Request::RunTimings(RunTimingsArgs {}))
}

/// The time `second` seconds into a day.
fn at(second: u64) -> String {
    format!("2026-01-01T00:{:02}:{:02}.000Z", second / 60, second % 60)
}

fn ms(second: u64) -> i64 {
    epoch_ms_from_iso(&at(second)).unwrap()
}

fn task(id: &str, status: &str, updated: u64) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "synthetic", "description": "", "status": status,
            "priority": 2, "created_at": at(0), "updated_at": at(updated),
            "attempts": 0, "max_attempts": 3,
        }))
        .unwrap(),
    ))
}

fn goal(id: &str, status: &str, created: u64, updated: u64) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "synthetic", "description": "", "status": status,
            "created_at": at(created), "updated_at": at(updated),
        }))
        .unwrap(),
    ))
}

fn run_from(id: &str, task: &str, attempt: u32, started: &str, prompt: &str) -> Entity {
    Entity::Run(Box::new(
        serde_json::from_value(json!({
            "id": id, "task_id": task, "agent_id": "agent", "attempt": attempt,
            "status": "succeeded", "started_at": started,
            "workspace_path": "workspace", "prompt": prompt,
        }))
        .unwrap(),
    ))
}

fn run(id: &str, task: &str, attempt: u32, started: u64) -> Entity {
    run_from(id, task, attempt, &at(started), "synthetic")
}

fn entry(start: Option<i64>, elapsed: Option<i64>) -> EntityTiming {
    EntityTiming {
        started_at_ms: start,
        elapsed_ms: elapsed,
    }
}

fn map(entries: &[(&str, EntityTiming)]) -> BTreeMap<String, EntityTiming> {
    entries
        .iter()
        .map(|(id, timing)| ((*id).to_owned(), *timing))
        .collect()
}

fn sqlite() -> (tempfile::TempDir, SqliteStorage, Arc<TestClock>) {
    let root = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: at(0),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let clock = Arc::new(TestClock::default());
    // No test here is about the idle bound, so a loaded host must not reach it.
    let options = StorageOptions {
        snapshot_idle: Duration::from_secs(60),
        clock: clock.clone(),
        ..StorageOptions::default()
    };
    let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
    (root, storage, clock)
}

async fn create(storage: &SqliteStorage, rows: Vec<Entity>) {
    storage
        .transaction(owner(), Lane::Entities, move |unit| create_in(unit, rows))
        .await
        .unwrap();
}

fn create_in(unit: &mut dyn UnitOfWork, rows: Vec<Entity>) -> orch_core::store::Result<()> {
    for row in rows {
        unit.create(row)?;
    }
    Ok(())
}

// The session that will own this reply is a spawned task.
fn send<T: Send>(future: T) -> T {
    future
}

async fn reply(storage: &SqliteStorage) -> Result<ReadReply, ErrorBody> {
    let caller = owner();
    let session = session();
    send(timings_reply(
        storage,
        &authority(&caller, &session),
        &timings_request(),
        OBSERVED,
    ))
    .await
}

/// Commit `work` while the reply's one clock reading is held, and give that
/// reply.
async fn reply_across(
    storage: &SqliteStorage,
    clock: &TestClock,
    work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
) -> ReadReply {
    let (held, release) = clock.hold_next();
    let writer = storage.clone();
    let commit = tokio::spawn(async move {
        tokio::time::timeout(PATIENCE, held)
            .await
            .expect("the reply reads the storage clock")
            .unwrap();
        writer
            .transaction(owner(), Lane::Entities, work)
            .await
            .unwrap();
        release.send(()).unwrap();
    });
    let reply = reply(storage).await.unwrap();
    commit.await.unwrap();
    reply
}

/// The `ok` of a reply that fits one frame, as sent.
fn result_of(reply: &ReadReply) -> String {
    #[derive(serde::Deserialize)]
    struct Terminal {
        id: u64,
        ok: Box<RawValue>,
        commit_seq: u64,
    }
    let lines: Vec<Vec<u8>> = reply.lines().collect();
    assert_eq!(lines.len(), 1);
    let terminal: Terminal = serde_json::from_slice(&lines[0]).unwrap();
    assert_eq!((terminal.id, terminal.commit_seq), (17, OBSERVED));
    terminal.ok.get().to_owned()
}

fn timings_of_reply(reply: &ReadReply) -> TimingSnapshot {
    serde_json::from_str(&result_of(reply)).unwrap()
}

async fn timings_of(
    snapshot: &dyn ReadSnapshot,
    ceiling: usize,
) -> Result<TimingSnapshot, ErrorBody> {
    timings(
        |filter, page| async move { snapshot.list(&filter, &page).await },
        ms(100),
        ceiling,
    )
    .await
}

fn assert_too_large(error: ErrorBody) {
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(error.message.as_str(), REFUSAL);
}

#[tokio::test]
async fn the_reply_keeps_the_1_0_timings_in_id_order() {
    let (_root, storage, clock) = sqlite();
    create(
        &storage,
        vec![
            // Created out of id order.
            task("task-d", "failed", 30),
            task("task-b", "done", 50),
            task("task-c", "todo", 5),
            task("task-a", "in_progress", 5),
            task("task-e", "in_progress", 5),
            goal("goal-b", "achieved", 10, 30),
            goal("goal-a", "active", 20, 25),
            run("run-1", "task-b", 1, 20),
            run("run-2", "task-b", 2, 10),
            run("run-3", "task-a", 1, 45),
            run("run-4", "task-d", 1, 40),
            // Later than the sample, as when the wall clock stepped back.
            run("run-5", "task-e", 1, 110),
            run("run-orphan", "task-gone", 1, 1),
        ],
    )
    .await;
    // A lease without a run gives its task no start.
    storage
        .transaction(owner(), Lane::Claims, |unit| {
            let lease = NewLease {
                task: "task-c".into(),
                agent: "agent".into(),
                run: "run-unwritten".into(),
            };
            let ClaimOutcome::Granted(_) = unit.claim_lease(&lease, 0)? else {
                panic!("an unclaimed task did not receive a lease");
            };
            Ok(())
        })
        .await
        .unwrap();

    let expected = TimingSnapshot {
        tasks: map(&[
            ("task-a", entry(Some(ms(45)), Some(55_000))),
            ("task-b", entry(Some(ms(10)), Some(40_000))),
            ("task-c", entry(None, None)),
            // Ended before its run started: no negative time.
            ("task-d", entry(Some(ms(40)), Some(0))),
            ("task-e", entry(Some(ms(110)), Some(0))),
        ]),
        goals: map(&[
            ("goal-a", entry(Some(ms(20)), Some(80_000))),
            ("goal-b", entry(Some(ms(10)), Some(20_000))),
        ]),
        sampled_at_ms: ms(100),
    };
    // Every reading moves the clock on, so the reply has to take its one sample
    // first and use it for every span.
    clock.set(ms(100), 1_000);
    let reply = reply(&storage).await.unwrap();
    assert_eq!(result_of(&reply), serde_json::to_string(&expected).unwrap());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_empty_project_has_empty_maps() {
    let (_root, storage, clock) = sqlite();
    clock.set(7, 0);
    let reply = reply(&storage).await.unwrap();
    assert_eq!(
        result_of(&reply),
        r#"{"tasks":{},"goals":{},"sampled_at_ms":7}"#
    );
    storage.close().await.unwrap();
}

/// The dashboard case's two rows SQLite refuses to store: a run start and a
/// task's last update that are not times.
#[tokio::test]
async fn an_unreadable_time_gives_no_start_and_no_end() {
    let mut unended = task("task-unended", "cancelled", 0);
    let Entity::Task(held) = &mut unended else {
        panic!("a task row");
    };
    held.updated_at = "whenever".into();
    let mut script = VecDeque::from([
        page(vec![task("task-bad", "in_progress", 3), unended], None),
        page(vec![], None),
        page(
            vec![
                run_from("run-bad", "task-bad", 1, "not-a-timestamp", "p"),
                run("run-unended", "task-unended", 1, 2),
            ],
            None,
        ),
    ]);
    let result = timings(
        |_, _| {
            let listed = script.pop_front().expect("no page past the script");
            async move { listed }
        },
        ms(9),
        MAX_STREAMED_RESULT_BYTES,
    )
    .await
    .expect("timings");
    assert_eq!(
        result.tasks,
        map(&[
            ("task-bad", entry(None, None)),
            ("task-unended", entry(Some(ms(2)), None)),
        ])
    );
}

/// A run list that cannot be read refuses the whole reply, as not executed.
#[tokio::test]
async fn an_unreadable_run_list_fails_the_reply_as_not_executed() {
    let mut script = VecDeque::from([
        page(vec![task("task-a", "todo", 1)], None),
        page(vec![], None),
        Err(StoreError::Backend(orch_core::Error::other(
            "storage_unavailable: invented",
        ))),
    ]);
    let error = timings(
        |_, _| {
            let listed = script.pop_front().expect("no page past the script");
            async move { listed }
        },
        ms(9),
        MAX_STREAMED_RESULT_BYTES,
    )
    .await
    .expect_err("an unreadable run list");
    assert_eq!(error.code, ErrorCode::StorageUnavailable);
    assert_eq!(error.execution, Execution::NotExecuted);
}

#[test]
fn a_span_never_invents_a_start_or_an_end() {
    assert_eq!(
        Span::new(None, false, None, 5_000).timing(),
        entry(None, None)
    );
    for updated in [None, Some("malformed")] {
        assert_eq!(
            Span::new(Some(1_000), true, updated, 5_000).timing(),
            entry(Some(1_000), None)
        );
    }
    assert_eq!(
        Span::new(Some(1_000), false, None, 500).timing(),
        entry(Some(1_000), Some(0))
    );
}

#[tokio::test]
async fn admission_fits_the_shortest_result_exactly_and_refuses_one_byte_less() {
    // Ids that take escapes, so that encoded and stored lengths differ.
    let ids = ["a\"", "b\u{1}"];
    let shortest = entry(Some(0), Some(0));
    let least = TimingSnapshot {
        tasks: map(&[(ids[0], shortest), (ids[1], shortest)]),
        goals: map(&[(ids[0], shortest), (ids[1], shortest)]),
        sampled_at_ms: ms(100),
    };
    let floor = serde_json::to_string(&least).unwrap().len();
    let (_root, storage, _clock) = sqlite();
    create(
        &storage,
        vec![
            task(ids[0], "todo", 1),
            task(ids[1], "todo", 1),
            goal(ids[0], "active", 1, 1),
            goal(ids[1], "active", 1, 1),
        ],
    )
    .await;
    let snapshot = storage.read(owner()).await.unwrap();

    let found = timings_of(snapshot.as_ref(), floor).await.unwrap();
    assert_eq!(found.tasks.len() + found.goals.len(), 4);
    // The last goal is the row that no longer fits.
    assert_too_large(timings_of(snapshot.as_ref(), floor - 1).await.unwrap_err());
    // The values are longer than the shortest, so the final measure refuses.
    assert_too_large(encode(&found, floor).unwrap_err());
    drop(snapshot);
    storage.close().await.unwrap();
}

/// A result of one goal whose encoding is exactly `len` bytes.
fn sized(len: usize) -> TimingSnapshot {
    let one = |id: String| TimingSnapshot {
        goals: BTreeMap::from([(id, entry(Some(0), Some(0)))]),
        ..TimingSnapshot::default()
    };
    let empty = serde_json::to_string(&one(String::new())).unwrap().len();
    one("x".repeat(len - empty))
}

#[test]
fn an_encoding_of_exactly_the_ceiling_is_kept_and_one_byte_more_is_refused() {
    let kept = encode(&sized(MAX_STREAMED_RESULT_BYTES), MAX_STREAMED_RESULT_BYTES).unwrap();
    assert_eq!(kept.get().len(), MAX_STREAMED_RESULT_BYTES);
    drop(kept);
    assert_too_large(
        encode(
            &sized(MAX_STREAMED_RESULT_BYTES + 1),
            MAX_STREAMED_RESULT_BYTES,
        )
        .unwrap_err(),
    );
}

fn record(entity: Entity) -> Record {
    Record {
        entity,
        revision: Revision::ONE,
        position: 1,
    }
}

fn cursor(value: &str) -> Cursor {
    Cursor::new(value.into()).unwrap()
}

fn page(rows: Vec<Entity>, next: Option<&str>) -> Listed {
    Ok(Page {
        items: rows.into_iter().map(record).collect(),
        next_cursor: next.map(cursor),
        total: None,
    })
}

fn goals(ids: &[&str], next: Option<&str>) -> Listed {
    page(
        ids.iter().map(|id| goal(id, "active", 1, 1)).collect(),
        next,
    )
}

/// Walk scripted pages, refusing the row `refused`. A read past the script
/// fails the test, so a walk that goes on where it must stop cannot spin.
async fn walked(
    script: Vec<Listed>,
    refused: &str,
) -> (Result<(), ErrorBody>, Vec<String>, Vec<Option<Cursor>>) {
    let mut script = VecDeque::from(script);
    let mut asked = Vec::new();
    let mut seen = Vec::new();
    let result = walk(
        |request| {
            asked.push(request.cursor);
            let page = script.pop_front().expect("no page past the script");
            async move { page }
        },
        |entity| {
            let Entity::Goal(goal) = entity else {
                panic!("the script lists goals");
            };
            if goal.id == refused {
                return Err(too_large(ENTITY));
            }
            seen.push(goal.id);
            Ok(())
        },
    )
    .await;
    (result, seen, asked)
}

#[tokio::test]
async fn a_walk_follows_cursors_and_stops_at_a_refused_row_or_a_bad_page() {
    let first = || goals(&["a"], Some("1"));

    let (result, seen, asked) = walked(vec![first(), goals(&["b"], None)], "").await;
    result.unwrap();
    assert_eq!(seen, ["a", "b"]);
    assert_eq!(asked, [None, Some(cursor("1"))]);

    // Nothing is read past the row that does not fit.
    let (result, _, asked) = walked(vec![first(), goals(&["b"], Some("2"))], "b").await;
    assert_too_large(result.unwrap_err());
    assert_eq!(asked.len(), 2);

    let (result, _, asked) = walked(vec![first(), goals(&[], Some("2"))], "").await;
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(
        error.message.as_str(),
        "a timing list returned an empty page with a cursor"
    );
    assert_eq!(asked.len(), 2);

    let (result, _, _) = walked(vec![first(), Err(StoreError::InvalidCursor)], "").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn a_walk_that_comes_round_is_refused() {
    // Each page is one goal and the cursor after it. The script ends at the
    // page which must be refused, so that page's row is never given.
    let cases: [&[(&str, &str)]; 6] = [
        // The same page again, at once, after one which no doubling mark holds.
        &[("a", "1"), ("b", "2"), ("c", "3"), ("c", "3")],
        // The same row under a new cursor.
        &[("a", "1"), ("a", "2")],
        // The same cursor over a new row.
        &[("a", "1"), ("b", "1")],
        // Two rows in turn, under new cursors.
        &[("a", "1"), ("b", "2"), ("a", "3"), ("b", "4")],
        // Two cursors in turn, over new rows.
        &[("a", "1"), ("b", "2"), ("c", "1"), ("d", "2")],
        // Three pages round, after one that does not come back.
        &[
            ("x", "0"),
            ("a", "1"),
            ("b", "2"),
            ("c", "3"),
            ("a", "1"),
            ("b", "2"),
            ("c", "3"),
        ],
    ];
    for case in cases {
        let script = case
            .iter()
            .map(|(id, next)| goals(&[id], Some(next)))
            .collect();
        let (result, seen, asked) = walked(script, "").await;
        let error = result.unwrap_err();
        assert_eq!(
            error,
            ErrorBody::new(
                ErrorCode::General,
                "a timing list repeated a cursor or a row",
                Execution::NotExecuted,
            ),
            "{case:?}",
        );
        assert_eq!(asked.len(), case.len(), "{case:?}");
        assert_eq!(seen.len(), case.len() - 1, "{case:?}");
    }
}

#[tokio::test]
async fn a_walk_of_many_new_pages_reads_them_all() {
    let ids: Vec<_> = (0..40).map(|n| format!("goal-{n:02}")).collect();
    let script = ids
        .iter()
        .enumerate()
        .map(|(n, id)| {
            let next = format!("after-{n}");
            goals(&[id], (n + 1 < ids.len()).then_some(next.as_str()))
        })
        .collect();
    let (result, seen, asked) = walked(script, "").await;
    result.unwrap();
    assert_eq!(seen, ids);
    assert_eq!(asked.len(), ids.len());
}

#[tokio::test]
async fn a_repeated_page_of_any_list_refuses_the_whole_reply() {
    // Each list's first page again, in place of the page after it.
    let cases = [
        (
            2,
            page(vec![task("task-a", "in_progress", 5)], Some("task/after-a")),
        ),
        (
            4,
            page(vec![goal("goal-a", "active", 30, 32)], Some("goal/after-a")),
        ),
        (
            6,
            page(vec![run("run-a", "task-a", 2, 40)], Some("run/after-a")),
        ),
    ];
    for (step, repeat) in cases {
        let (result, asked) = scripted(Some((step, repeat))).await;
        let error = result.unwrap_err();
        assert_eq!(
            error.message.as_str(),
            "a timing list repeated a cursor or a row"
        );
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(asked, scripted_requests()[..step]);
    }
}

#[tokio::test]
async fn timings_walk_more_than_two_sqlite_pages() {
    let (_root, storage, clock) = sqlite();
    let count = 2 * MAX_LIMIT as usize + 1;
    create(
        &storage,
        (0..count)
            .map(|n| task(&format!("task-{n:04}"), "todo", 1))
            .collect(),
    )
    .await;
    clock.set(ms(100), 0);
    let found = timings_of_reply(&reply(&storage).await.unwrap());
    assert_eq!(found.tasks.len(), count);
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_three_lists_come_from_one_snapshot() {
    let (_root, storage, clock) = sqlite();
    create(&storage, vec![task("task-old", "todo", 1)]).await;
    clock.set(ms(100), 0);

    let first = reply_across(&storage, &clock, |unit| {
        create_in(
            unit,
            vec![
                task("task-new", "todo", 1),
                goal("goal-new", "active", 1, 1),
                run("run-new", "task-old", 1, 1),
            ],
        )
    })
    .await;
    assert_eq!(
        timings_of_reply(&first),
        TimingSnapshot {
            tasks: map(&[("task-old", entry(None, None))]),
            goals: map(&[]),
            sampled_at_ms: ms(100),
        }
    );
    // All three commits are there for the next snapshot.
    let next = timings_of_reply(&reply(&storage).await.unwrap());
    assert_eq!(next.tasks["task-old"].started_at_ms, Some(ms(1)));
    assert!(next.tasks.contains_key("task-new"));
    assert!(next.goals.contains_key("goal-new"));
    storage.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claim_or_finish_after_the_pin_waits_for_the_next_reply() {
    let (_root, storage, clock) = sqlite();
    create(
        &storage,
        vec![
            // Failed with no run, and run again after the pin.
            task("task-rerun", "failed", 5),
            // Finishes after the pin, and hands its agent to `task-second`.
            task("task-first", "in_progress", 1),
            run("run-first", "task-first", 1, 1),
            task("task-second", "todo", 0),
        ],
    )
    .await;
    clock.set(ms(9), 0);

    let during = reply_across(&storage, &clock, |unit| {
        unit.update(task("task-rerun", "in_progress", 8), Revision::ONE)?;
        unit.update(task("task-first", "done", 5), Revision::ONE)?;
        unit.update(task("task-second", "in_progress", 6), Revision::ONE)?;
        create_in(
            unit,
            vec![
                run("run-rerun", "task-rerun", 1, 8),
                run("run-second", "task-second", 1, 6),
            ],
        )
    })
    .await;
    assert_eq!(
        timings_of_reply(&during),
        TimingSnapshot {
            tasks: map(&[
                ("task-first", entry(Some(ms(1)), Some(8_000))),
                ("task-rerun", entry(None, None)),
                ("task-second", entry(None, None)),
            ]),
            goals: map(&[]),
            sampled_at_ms: ms(9),
        }
    );

    clock.set(ms(10), 0);
    assert_eq!(
        timings_of_reply(&reply(&storage).await.unwrap()),
        TimingSnapshot {
            tasks: map(&[
                ("task-first", entry(Some(ms(1)), Some(4_000))),
                ("task-rerun", entry(Some(ms(8)), Some(2_000))),
                ("task-second", entry(Some(ms(6)), Some(4_000))),
            ]),
            goals: map(&[]),
            sampled_at_ms: ms(10),
        }
    );
    storage.close().await.unwrap();
}

/// Which list a walk asked for, and from where.
type Asked = (EntityKind, Option<Cursor>);

/// The pages of the synthetic row 30 cases: two of tasks, two of goals and
/// three of runs, each holding one row that changes the result.
fn scripted_pages() -> Vec<Listed> {
    vec![
        page(vec![task("task-a", "in_progress", 5)], Some("task/after-a")),
        page(vec![task("task-b", "done", 80)], None),
        page(vec![goal("goal-a", "active", 30, 32)], Some("goal/after-a")),
        page(vec![goal("goal-b", "achieved", 35, 55)], None),
        page(vec![run("run-a", "task-a", 2, 40)], Some("run/after-a")),
        page(vec![run("run-b", "task-b", 1, 20)], Some("run/after-b")),
        page(vec![run("run-c", "task-a", 1, 10)], None),
    ]
}

/// The lists that reading all of [`scripted_pages`] asks for.
fn scripted_requests() -> Vec<Asked> {
    [
        (EntityKind::Task, None),
        (EntityKind::Task, Some("task/after-a")),
        (EntityKind::Goal, None),
        (EntityKind::Goal, Some("goal/after-a")),
        (EntityKind::Run, None),
        (EntityKind::Run, Some("run/after-a")),
        (EntityKind::Run, Some("run/after-b")),
    ]
    .into_iter()
    .map(|(kind, from)| (kind, from.map(cursor)))
    .collect()
}

/// Read the scripted pages with the page at `step`, counted from one, replaced.
/// The pages after it stay, so that reading on where the walk must stop shows.
async fn scripted(
    replaced: Option<(usize, Listed)>,
) -> (Result<TimingSnapshot, ErrorBody>, Vec<Asked>) {
    let mut pages = scripted_pages();
    if let Some((step, page)) = replaced {
        pages[step - 1] = page;
    }
    let mut pages = VecDeque::from(pages);
    let mut asked = Vec::new();
    let result = timings(
        |filter, request| {
            let kind = match filter {
                Filter::Tasks { .. } => EntityKind::Task,
                Filter::Goals { .. } => EntityKind::Goal,
                Filter::Runs { .. } => EntityKind::Run,
                _ => panic!("a timing read lists tasks, goals and runs"),
            };
            asked.push((kind, request.cursor));
            let page = pages.pop_front().expect("no page past the script");
            async move { page }
        },
        ms(100),
        MAX_STREAMED_RESULT_BYTES,
    )
    .await;
    (result, asked)
}

fn scripted_result(task_b: EntityTiming) -> TimingSnapshot {
    TimingSnapshot {
        tasks: map(&[
            ("task-a", entry(Some(ms(10)), Some(90_000))),
            ("task-b", task_b),
        ]),
        goals: map(&[
            ("goal-a", entry(Some(ms(30)), Some(70_000))),
            ("goal-b", entry(Some(ms(35)), Some(20_000))),
        ]),
        sampled_at_ms: ms(100),
    }
}

#[tokio::test]
async fn every_scripted_page_counts_toward_the_result() {
    let (result, asked) = scripted(None).await;
    assert_eq!(
        result.unwrap(),
        scripted_result(entry(Some(ms(20)), Some(60_000)))
    );
    assert_eq!(asked, scripted_requests());
}

#[tokio::test]
async fn a_row_of_another_kind_than_its_list_refuses_the_whole_reply() {
    // The step replaced, the row there, the cursor after it, and the refusal.
    let cases = [
        (
            2,
            goal("goal-b", "achieved", 35, 55),
            None,
            "run timings: expected Task record, received Goal",
        ),
        (
            4,
            run("run-b", "task-b", 1, 20),
            None,
            "run timings: expected Goal record, received Run",
        ),
        (
            6,
            task("task-b", "done", 80),
            Some("run/after-b"),
            "run timings: expected Run record, received Task",
        ),
    ];
    for (step, row, next, message) in cases {
        let (result, asked) = scripted(Some((step, page(vec![row], next)))).await;
        let error = result.unwrap_err();
        assert_eq!(error.message.as_str(), message);
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(asked, scripted_requests()[..step]);
    }
}

#[tokio::test]
async fn a_storage_failure_after_valid_pages_is_refused_by_its_category() {
    let damage = StoreError::Backend(orch_core::Error::Domain(DomainError::Other(
        "storage_unavailable".into(),
    )));
    let (result, asked) = scripted(Some((6, Err(damage)))).await;
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::StorageUnavailable);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(error.message.as_str(), "storage unavailable");
    assert_eq!(asked, scripted_requests()[..6]);
}

#[tokio::test]
async fn an_unreadable_run_start_is_no_start_and_no_damage() {
    let malformed = run_from(
        "run-b",
        "task-b",
        1,
        "2026-01-01T00:00:20.000Z-invalid",
        "synthetic",
    );
    let (result, asked) = scripted(Some((6, page(vec![malformed], Some("run/after-b"))))).await;
    assert_eq!(result.unwrap(), scripted_result(entry(None, None)));
    assert_eq!(asked, scripted_requests());
}

/// Remove the stored objects of large fields, so that reading one fails.
fn lose_large_objects(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            lose_large_objects(&path);
        } else if path.metadata().unwrap().len() > 65_536 {
            std::fs::remove_file(path).unwrap();
        }
    }
}

#[tokio::test]
async fn damage_found_after_the_tasks_and_goals_refuses_the_whole_reply() {
    let (root, storage, _clock) = sqlite();
    create(
        &storage,
        vec![
            task("task-a", "todo", 1),
            goal("goal-a", "active", 1, 1),
            run_from("run-a", "task-a", 1, &at(1), &"x".repeat(100_000)),
        ],
    )
    .await;
    assert_eq!(
        timings_of_reply(&reply(&storage).await.unwrap()).tasks["task-a"].started_at_ms,
        Some(ms(1))
    );

    lose_large_objects(&root.path().join("data/blobs/sha256"));
    let error = reply(&storage).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StorageUnavailable);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(error.message.as_str(), "storage unavailable");
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_refused_request_reaches_no_storage_and_a_closed_store_is_no_empty_result() {
    let (_root, storage, _clock) = sqlite();
    // Whatever asks a closed store for a snapshot is told of a storage failure.
    storage.close().await.unwrap();
    let session = session();
    let other_project = Caller {
        project: "other-test-project".into(),
        ..owner()
    };
    let task_without_lease = Caller {
        principal: Principal::Task {
            identity: "test-task-identity".into(),
            task: "test-task".into(),
            run: "test-run".into(),
            lineage: "test-lineage".into(),
            epoch: 1,
        },
        project: PROJECT.into(),
    };
    for caller in [other_project, task_without_lease] {
        let error = timings_reply(
            &storage,
            &authority(&caller, &session),
            &timings_request(),
            OBSERVED,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    let other_operation = frame(Request::RunGet(RunGetArgs {
        id: Id::try_from("test-run").unwrap(),
    }));
    let error = timings_reply(
        &storage,
        &authority(&owner(), &session),
        &other_operation,
        OBSERVED,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(error.execution, Execution::NotExecuted);

    let error = reply(&storage).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.message.as_str(), "storage operation failed");
}
