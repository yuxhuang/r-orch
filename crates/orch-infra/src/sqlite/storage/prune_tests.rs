//! The `db prune` driver on the real writer and read pool. Synthetic data only.
use super::prune::{CutClock, PruneSummary};
use super::*;
use crate::blob::DiskBlobStore;
use crate::data_dir::DataDir;
use crate::sqlite::events::retention::EventRetention;
use crate::sqlite::migrations::migrate;
use crate::sqlite::{ConnectionRole, Synchronous, WriteAccounting, open_connection};
use orch_core::clock::Clock;
use orch_core::store::Principal;
use orch_domain::Run;
use rusqlite::{Connection, params};
use std::sync::atomic::AtomicUsize;

const DAY: i64 = 86_400_000;
// 2026-01-01 UTC.
const FINISH: i64 = 1_767_225_600_000;
const FINISHED: Option<&str> = Some("2026-01-01T00:00:00Z");
/// Past the 90-day class, inside the 365-day class.
const AFTER_SUCCESS: i64 = FINISH + 91 * DAY;
/// Past both default classes.
const AFTER_BOTH: i64 = FINISH + 366 * DAY;

struct At(i64);
impl Clock for At {
    fn now_ms(&self) -> i64 {
        self.0
    }
    fn now_iso(&self) -> String {
        orch_core::clock::iso_from_epoch_ms(self.0)
    }
}

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

struct Seed {
    _temp: tempfile::TempDir,
    data: Arc<DataDir>,
    disk: DiskBlobStore,
}

impl Seed {
    fn new() -> Self {
        let (temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        drop(conn);
        Self {
            _temp: temp,
            data: Arc::new(data),
            disk,
        }
    }
    /// A second connection, used only while the storage writer is idle or closed.
    fn raw(&self) -> Connection {
        Connection::open(self.data.database_path()).unwrap()
    }
    fn run(&self, project: &str, id: &str, status: &str, finished: Option<&str>, events: usize) {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id":id,"task_id":"t","agent_id":"a","attempt":1,"status":status,
            "started_at":"2025-01-01T00:00:00Z", "finished_at":finished,
            "workspace_path":"/synthetic", "prompt":"retained prompt"
        }))
        .unwrap();
        let mut conn = self.raw();
        let tx = conn.transaction().unwrap();
        // Imported-style claim tuple, so that many runs of one task are legal.
        crate::sqlite::agent_team_run::NativeSql::new(&tx, &self.disk, project, FINISH)
            .create(Entity::Run(Box::new(run)))
            .unwrap();
        tx.commit().unwrap();
        self.events(project, id, events);
    }
    fn events(&self, project: &str, id: &str, events: usize) {
        let mut conn = self.raw();
        let tx = conn.transaction().unwrap();
        for seq in 1..=events {
            tx.execute(r#"INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES(?1,?2,?3,0,'agent_output','{"timestamp":"2026-01-01T00:00:00Z","type":"agent_output","data":{}}')"#, params![project,id,seq as i64]).unwrap();
        }
        tx.commit().unwrap();
    }
    fn left(&self, project: &str, id: &str) -> i64 {
        self.raw()
            .query_row(
                "SELECT count(*) FROM run_events WHERE project_id=?1 AND run_id=?2",
                params![project, id],
                |r| r.get(0),
            )
            .unwrap()
    }
    /// `(events_pruned_count, events_pruned_at)`.
    fn marks(&self, project: &str, id: &str) -> (Option<i64>, Option<i64>) {
        self.raw()
            .query_row(
                "SELECT events_pruned_count,events_pruned_at FROM runs
                 WHERE project_id=?1 AND id_form=0 AND id=?2",
                params![project, id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
    }
    fn open(&self, now: i64) -> SqliteStorage {
        self.open_with(now, |_| {})
    }
    fn open_with(&self, now: i64, set: impl FnOnce(&mut StorageOptions)) -> SqliteStorage {
        let mut options = StorageOptions {
            clock: Arc::new(At(now)),
            unbounded_read_admission: true,
            ..Default::default()
        };
        set(&mut options);
        SqliteStorage::open(self.data.clone(), options).unwrap()
    }
}

/// A cut clock that never advances: only the row bound can end a transaction.
fn frozen() -> CutClock {
    let start = Instant::now();
    Arc::new(move || start)
}

/// A cut clock that advances by `step` at every reading.
fn ticking(step: Duration) -> CutClock {
    let start = Instant::now();
    let reads = AtomicUsize::new(0);
    Arc::new(move || start + step * reads.fetch_add(1, Ordering::SeqCst) as u32)
}

async fn prune(
    storage: &SqliteStorage,
    project: &str,
    retention: EventRetention,
    dry_run: bool,
    clock: CutClock,
) -> (store::Result<PruneSummary>, Vec<WriteAccounting>) {
    let mut seen = Vec::new();
    let mut observe = |a| seen.push(a);
    // Bounded, so that a driver that stops making progress fails the test.
    let answer = await_test_result(
        storage,
        "the prune",
        storage.prune_run_events_with(owner(project), retention, dry_run, clock, &mut observe),
    )
    .await;
    (answer, seen)
}

fn rows(seen: &[WriteAccounting]) -> Vec<u64> {
    seen.iter().map(|a| a.rows).collect()
}

#[tokio::test]
async fn dry_run_reports_what_the_prune_then_does_and_writes_nothing() {
    let seed = Seed::new();
    seed.run("p", "done", "succeeded", FINISHED, 70);
    seed.run("p", "young-failure", "failed", FINISHED, 3);
    seed.run("p", "running", "running", None, 4);
    seed.run("p", "unknown-age", "succeeded", Some("opaque"), 5);
    seed.run("p", "silent", "succeeded", FINISHED, 0);
    seed.run("q", "done", "succeeded", FINISHED, 6);
    // Events that no run record names are never deleted by retention.
    seed.events("p", "orphan", 2);
    let commits = Arc::new(AtomicUsize::new(0));
    let count = commits.clone();
    let storage = seed.open_with(AFTER_SUCCESS, |options| {
        options.writer_commit_probe = Some(Box::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            None
        }));
    });
    let before = commits.load(Ordering::SeqCst);
    let expected = PruneSummary {
        runs: 1,
        events: 70,
    };

    let (dry, seen) = prune(&storage, "p", EventRetention::default(), true, frozen()).await;
    assert_eq!(dry.unwrap(), expected);
    assert!(seen.is_empty(), "a dry run queues no write");
    assert_eq!(commits.load(Ordering::SeqCst), before);
    assert_eq!(seed.left("p", "done"), 70);
    assert_eq!(seed.marks("p", "done"), (None, None));

    let (real, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(real.unwrap(), expected);
    // Three statements of 32, 32 and 6 events, each with its run update.
    assert_eq!(rows(&seen), [73]);
    assert_eq!(seed.left("p", "done"), 0);
    assert_eq!(seed.marks("p", "done"), (Some(70), Some(AFTER_SUCCESS)));
    for (project, id, events) in [
        ("p", "young-failure", 3),
        ("p", "running", 4),
        ("p", "unknown-age", 5),
        ("p", "orphan", 2),
        ("q", "done", 6),
    ] {
        assert_eq!(seed.left(project, id), events, "{project}/{id}");
    }
    assert_eq!(seed.marks("q", "done"), (None, None));

    let (again, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(again.unwrap(), PruneSummary::default());
    assert!(
        seen.is_empty(),
        "nothing eligible takes no writer transaction"
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn one_run_is_pruned_in_transactions_of_at_most_1000_physical_rows() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 2003);
    let storage = seed.open(AFTER_SUCCESS);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 1,
            events: 2003
        }
    );
    // 30 statements of 32 events and one of 9 make 969 events; with their 31
    // run updates that is the whole row budget.
    assert_eq!(rows(&seen), [1000, 1000, 68]);
    assert_eq!(seed.left("p", "r"), 0);
    assert_eq!(seed.marks("p", "r"), (Some(2003), Some(AFTER_SUCCESS)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn several_runs_share_the_row_budget_of_one_transaction() {
    let seed = Seed::new();
    for id in ["a", "b", "c"] {
        seed.run("p", id, "failed", FINISHED, 400);
    }
    let storage = seed.open(AFTER_BOTH);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 3,
            events: 1200
        }
    );
    assert_eq!(seen[0].rows, 1000);
    assert_eq!(seen.len(), 2);
    // 1,200 events and one run update for each statement.
    assert!(rows(&seen).iter().all(|rows| *rows <= 1000), "{seen:?}");
    for id in ["a", "b", "c"] {
        assert_eq!(seed.left("p", id), 0);
        assert_eq!(seed.marks("p", id), (Some(400), Some(AFTER_BOTH)));
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn no_statement_starts_once_20_ms_have_run_and_the_first_always_does() {
    // The clock is read once at the start and once before each later statement.
    for (step, expected) in [
        (Duration::from_millis(10), vec![66, 38]),
        (Duration::from_millis(20), vec![33, 33, 33, 5]),
        (Duration::from_secs(1), vec![33, 33, 33, 5]),
        (Duration::from_nanos(9_999_999), vec![99, 5]),
    ] {
        let seed = Seed::new();
        seed.run("p", "r", "succeeded", FINISHED, 100);
        let storage = seed.open(AFTER_SUCCESS);
        let (got, seen) = prune(
            &storage,
            "p",
            EventRetention::default(),
            false,
            ticking(step),
        )
        .await;
        assert_eq!(
            got.unwrap(),
            PruneSummary {
                runs: 1,
                events: 100
            }
        );
        assert_eq!(rows(&seen), expected, "{step:?}");
        assert_eq!(seed.marks("p", "r"), (Some(100), Some(AFTER_SUCCESS)));
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_failed_batch_rolls_back_whole_and_a_later_call_finishes_with_exact_counts() {
    let seed = Seed::new();
    seed.run("p", "a", "succeeded", FINISHED, 2000);
    seed.run("p", "b", "succeeded", FINISHED, 10);
    seed.raw()
        .execute_batch(
            "CREATE TRIGGER refuse_b BEFORE UPDATE OF events_pruned_count ON runs
             WHEN old.id='b' BEGIN SELECT RAISE(ABORT,'synthetic'); END",
        )
        .unwrap();
    let storage = seed.open(AFTER_SUCCESS);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert!(got.is_err());
    // The third transaction finished `a` before `b` failed: all of it is undone.
    assert_eq!(seen.len(), 3);
    assert!(rows(&seen).iter().all(|rows| *rows <= 1000), "{seen:?}");
    assert_eq!(seed.left("p", "a"), 2000 - 2 * 969);
    assert_eq!(seed.marks("p", "a"), (Some(2 * 969), None));
    assert_eq!(seed.left("p", "b"), 10);
    assert_eq!(seed.marks("p", "b"), (None, None));
    storage.close().await.unwrap();
    drop(storage);

    seed.raw().execute_batch("DROP TRIGGER refuse_b").unwrap();
    let storage = seed.open(AFTER_SUCCESS + 1);
    let (got, _) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 2,
            events: 72
        }
    );
    assert_eq!(seed.marks("p", "a"), (Some(2000), Some(AFTER_SUCCESS + 1)));
    assert_eq!(seed.marks("p", "b"), (Some(10), Some(AFTER_SUCCESS + 1)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_busy_commit_retried_in_place_deletes_and_counts_once() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 40);
    let attempts = Arc::new(AtomicUsize::new(0));
    let armed = Arc::new(AtomicBool::new(false));
    let (count, arm) = (attempts.clone(), armed.clone());
    let storage = seed.open_with(AFTER_SUCCESS, |options| {
        options.writer_commit_probe = Some(Box::new(move |_| {
            (arm.load(Ordering::SeqCst) && count.fetch_add(1, Ordering::SeqCst) == 0).then(|| {
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    None,
                ))
            })
        }));
    });
    armed.store(true, Ordering::SeqCst);
    let (got, seen) = prune(&storage, "p", EventRetention::default(), false, frozen()).await;
    assert_eq!(
        got.unwrap(),
        PruneSummary {
            runs: 1,
            events: 40
        }
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(rows(&seen), [42]);
    assert_eq!(seed.marks("p", "r"), (Some(40), Some(AFTER_SUCCESS)));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn never_keeps_its_class_and_results_and_gaps_survive() {
    let seed = Seed::new();
    seed.run("p", "kept", "succeeded", FINISHED, 3);
    seed.run("p", "pruned", "cancelled", FINISHED, 3);
    seed.raw()
        .execute_batch(
            "INSERT INTO run_event_gaps VALUES('p','pruned',3,2);
             INSERT INTO results(project_id,run_id,task_id,summary,created_at)
             VALUES('p','pruned','t','kept',0);",
        )
        .unwrap();
    let storage = seed.open(AFTER_BOTH);
    let policy = EventRetention {
        success_days: None,
        failed_days: Some(365),
    };
    for dry_run in [true, false] {
        let (got, _) = prune(&storage, "p", policy, dry_run, frozen()).await;
        assert_eq!(got.unwrap(), PruneSummary { runs: 1, events: 3 });
    }
    assert_eq!(seed.left("p", "kept"), 3);
    assert_eq!(seed.marks("p", "kept"), (None, None));
    assert_eq!(seed.left("p", "pruned"), 0);
    let kept: (i64, i64) = seed
        .raw()
        .query_row(
            "SELECT (SELECT count(*) FROM results),(SELECT count(*) FROM run_event_gaps)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(kept, (1, 1));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn more_runs_than_one_read_page_are_all_visited() {
    let seed = Seed::new();
    for n in 0..70 {
        seed.run("p", &format!("r{n:02}"), "succeeded", FINISHED, 1);
    }
    let storage = seed.open(AFTER_SUCCESS);
    for dry_run in [true, false] {
        let (got, _) = prune(&storage, "p", EventRetention::default(), dry_run, frozen()).await;
        assert_eq!(
            got.unwrap(),
            PruneSummary {
                runs: 70,
                events: 70
            }
        );
    }
    assert_eq!(seed.left("p", "r00") + seed.left("p", "r69"), 0);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn events_left_after_a_completed_prune_are_reported_and_never_deleted() {
    let seed = Seed::new();
    seed.run("p", "r", "succeeded", FINISHED, 2);
    seed.raw()
        .execute_batch("UPDATE runs SET events_pruned_count=1,events_pruned_at=0")
        .unwrap();
    let storage = seed.open(AFTER_SUCCESS);
    for dry_run in [true, false] {
        let (got, seen) = prune(&storage, "p", EventRetention::default(), dry_run, frozen()).await;
        assert!(got.is_err(), "dry_run {dry_run}");
        assert!(seen.is_empty());
    }
    assert_eq!(seed.left("p", "r"), 2);
    storage.close().await.unwrap();
}

// The spec names `--older-than` (R79) and does not say what it does to a
// shorter age or to `never`; only the readings' common ground is accepted.
#[test]
fn older_than_is_accepted_only_where_it_cannot_shorten_an_age_or_override_never() {
    let ages = |policy: Option<EventRetention>| policy.map(|p| (p.success_days, p.failed_days));
    let default = EventRetention::default();
    for days in [365, 366, u32::MAX] {
        assert_eq!(
            ages(default.older_than(days)),
            Some((Some(days), Some(days)))
        );
    }
    for days in [0, 30, 90, 364] {
        assert!(default.older_than(days).is_none(), "{days}");
    }
    for never in [
        EventRetention {
            success_days: None,
            failed_days: Some(1),
        },
        EventRetention {
            success_days: Some(1),
            failed_days: None,
        },
    ] {
        assert!(never.older_than(u32::MAX).is_none());
    }
}
