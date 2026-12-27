use std::collections::BTreeMap;
use std::future::{Future, pending, ready};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use orch_core::RunUsage;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::events::SequencedEvent;
use orch_core::store::finish::{RunFinish, RunOutcome, RunResult, TotalsDelta};
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::store::{Lane, StorageExt};
use orch_domain::{Run, RunEvent, RunEventType, RunStatus};
use orch_engine::maintenance::prune::{Pruned, Retention};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use tokio::sync::Notify;

use super::super::DbPruneBinding;
use super::{PruneArgs, PruneReply, ServedPrune};
use crate::ops::OpContext;
use crate::ops::authorization::session::Authenticated;
use crate::ops::authorization::tests::{PROJECT, owner, session, task, worker};

pub(in crate::ops::authorization) const BOUND: Duration = Duration::from_secs(30);
pub(in crate::ops::authorization) const DAY: i64 = 86_400_000;
/// 2026-01-01T00:00:00Z, when every finished run of the fixture finished.
pub(in crate::ops::authorization) const FINISH: i64 = 1_767_225_600_000;

/// A clock that the test sets and that can cancel a request at a chosen read.
#[derive(Default)]
pub(in crate::ops::authorization) struct TestClock {
    now: AtomicI64,
    reads: AtomicUsize,
    /// The read that cancels, counted as `reads` counts. 0: none.
    cancel_at: AtomicUsize,
    cancel: Notify,
    /// What `now` moves by after each read.
    step: AtomicI64,
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        let read = self.reads.fetch_add(1, Ordering::SeqCst) + 1;
        if read == self.cancel_at.load(Ordering::SeqCst) {
            self.cancel.notify_one();
        }
        self.now
            .fetch_add(self.step.load(Ordering::SeqCst), Ordering::SeqCst)
    }
    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now.load(Ordering::SeqCst))
    }
}

/// Every row of every table, by table, each row as its columns by name.
type Contents = BTreeMap<String, Vec<BTreeMap<String, String>>>;

pub(in crate::ops::authorization) struct Fixture {
    pub(in crate::ops::authorization) storage: SqliteStorage,
    pub(in crate::ops::authorization) clock: Arc<TestClock>,
    pub(in crate::ops::authorization) data: Arc<DataDir>,
    _root: tempfile::TempDir,
}

impl Fixture {
    pub(in crate::ops::authorization) fn new() -> Self {
        let root = tempfile::tempdir().expect("a temporary data root");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        let data = Arc::new(
            DataDir::acquire(&root.path().join("data"), &holder).expect("a free data directory"),
        );
        let clock = Arc::new(TestClock::default());
        clock.now.store(FINISH, Ordering::SeqCst);
        let options = StorageOptions {
            clock: clock.clone(),
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).expect("the database opens");
        Self {
            storage,
            clock,
            data,
            _root: root,
        }
    }

    pub(in crate::ops::authorization) fn at(&self, now: i64) {
        self.clock.now.store(now, Ordering::SeqCst);
    }

    pub(in crate::ops::authorization) fn cancel_at_clock_read(
        &self,
        offset: usize,
    ) -> impl Future<Output = ()> + '_ {
        self.clock.cancel_at.store(
            self.clock.reads.load(Ordering::SeqCst) + offset,
            Ordering::SeqCst,
        );
        self.clock.cancel.notified()
    }

    /// A claimed run with `events` events, finished at [`FINISH`] with a result
    /// unless `status` is `Running`.
    pub(in crate::ops::authorization) async fn run(
        &self,
        project: &str,
        id: &str,
        status: RunStatus,
        events: u64,
    ) {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id": id, "task_id": format!("t-{id}"), "agent_id": format!("a-{id}"),
            "attempt": 1, "status": "preparing", "started_at": "2025-12-31T00:00:00Z",
            "workspace_path": "/synthetic", "prompt": "synthetic"
        }))
        .expect("the literal fixture run is valid");
        let batch: Vec<SequencedEvent> = (1..=events)
            .map(|seq| SequencedEvent {
                seq,
                event: RunEvent {
                    timestamp: "2026-01-01T00:00:00Z".into(),
                    event_type: RunEventType::AgentOutput,
                    data: serde_json::json!({ "seq": seq }),
                },
            })
            .collect();
        let id = id.to_owned();
        self.storage
            .transaction(owner(project), Lane::Claims, move |unit| {
                let ClaimedRunOutcome::Granted { lease, .. } =
                    unit.allocate_claimed_run(run, FINISH)?
                else {
                    panic!("fresh allocation held");
                };
                unit.append_events(&id, &lease.lineage, lease.epoch, &batch)?;
                if status != RunStatus::Running {
                    unit.finish_run(
                        &RunFinish {
                            run: id.clone(),
                            lineage: lease.lineage,
                            epoch: lease.epoch,
                            outcome: RunOutcome {
                                status,
                                finished_at: "2026-01-01T00:00:00Z".into(),
                                error: None,
                                error_kind: None,
                                tokens: None,
                            },
                            usage: RunUsage::default(),
                            result: Some(RunResult {
                                summary: format!("result of {id}"),
                            }),
                            task: None,
                            agent: None,
                            retry: None,
                            totals: TotalsDelta::default(),
                            remove_workspace: false,
                        },
                        FINISH,
                    )?;
                }
                Ok(())
            })
            .await
            .expect("the fixture run is stored");
    }

    pub(in crate::ops::authorization) fn contents(&self) -> Contents {
        let conn = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("a reader");
        let tables: Vec<String> = conn
            .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            .expect("the table query prepares")
            .query_map([], |row| row.get(0))
            .expect("the tables are listed")
            .map(|name| name.expect("a table name"))
            .collect();
        tables
            .into_iter()
            .map(|table| {
                let mut statement = conn
                    .prepare(&format!("SELECT * FROM \"{table}\""))
                    .expect("the table is readable");
                let columns: Vec<String> = statement.column_names().map(str::to_owned).collect();
                let mut rows: Vec<BTreeMap<String, String>> = statement
                    .query_map([], |row| {
                        Ok(columns
                            .iter()
                            .enumerate()
                            .map(|(index, name)| {
                                let value = format!("{:?}", row.get_ref(index).expect("a column"));
                                (name.clone(), value)
                            })
                            .collect())
                    })
                    .expect("the rows are read")
                    .map(|row| row.expect("a row"))
                    .collect();
                rows.sort();
                (table, rows)
            })
            .collect()
    }

    /// The stored events of one run.
    pub(in crate::ops::authorization) fn events(&self, project: &str, id: &str) -> u64 {
        let conn = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("a reader");
        conn.query_row(
            &format!(
                "SELECT count(*) FROM run_events WHERE project_id='{project}' AND run_id='{id}'"
            ),
            [],
            |row| row.get::<_, i64>(0),
        )
        .expect("the events are counted")
        .try_into()
        .expect("a count is not negative")
    }

    /// The prune bookkeeping of the served project's runs that have any.
    pub(in crate::ops::authorization) fn stamped(&self) -> Vec<(String, i64, i64)> {
        let conn = open_connection(&self.data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("a reader");
        conn.prepare(&format!(
            "SELECT id,events_pruned_count,events_pruned_at FROM runs
             WHERE project_id='{PROJECT}' AND events_pruned_count IS NOT NULL ORDER BY id"
        ))
        .expect("the stamp query prepares")
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .expect("the stamps are read")
        .map(|row| row.expect("a stamp"))
        .collect()
    }

    pub(in crate::ops::authorization) async fn ask(
        &self,
        args: PruneArgs,
        configured: Retention,
        cancelled: impl Future<Output = ()>,
    ) -> Result<PruneReply, ErrorBody> {
        let connection = cli();
        let binding = DbPruneBinding::local_owner(&connection, PROJECT);
        let mut served = ServedPrune::new(PROJECT, &self.storage);
        assert!(served.advance(1));
        assert!(served.publish(1, configured));
        tokio::time::timeout(
            BOUND,
            Box::pin(binding.run(&served, &connection, args, cancelled)),
        )
        .await
        .expect("the call ends")
    }

    /// The dry run, which must change nothing, then the prune of the same
    /// request, which must report what the dry run did.
    pub(in crate::ops::authorization) async fn both(
        &self,
        older_than: Option<u32>,
        configured: Retention,
    ) -> PruneReply {
        let before = self.contents();
        let dry = self
            .ask(dry(older_than), configured, pending())
            .await
            .expect("the dry run answers");
        assert_eq!(self.contents(), before, "a dry run changed the database");
        let real = self
            .ask(real(older_than), configured, pending())
            .await
            .expect("the prune answers");
        assert_eq!(real, dry, "the prune differs from its dry run");
        real
    }
}

pub(in crate::ops::authorization) fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::Normal)
}

pub(in crate::ops::authorization) fn dry(older_than: Option<u32>) -> PruneArgs {
    PruneArgs {
        dry_run: true,
        older_than,
    }
}

pub(in crate::ops::authorization) fn real(older_than: Option<u32>) -> PruneArgs {
    PruneArgs {
        dry_run: false,
        older_than,
    }
}

pub(in crate::ops::authorization) fn reply(
    runs: u64,
    events: u64,
    explanations: &[&str],
) -> PruneReply {
    PruneReply {
        pruned: Pruned { runs, events },
        explanations: explanations.iter().map(|&line| line.to_owned()).collect(),
    }
}

/// `after` is `before` with the events of the `pruned` runs gone and their two
/// bookkeeping columns set, and nothing else different in any table.
#[track_caller]
pub(in crate::ops::authorization) fn assert_only_pruned(
    before: &Contents,
    after: &Contents,
    pruned: &[&str],
) {
    let project = format!("Text({:?})", PROJECT.as_bytes());
    let named = |row: &BTreeMap<String, String>, column: &str| {
        row["project_id"] == project
            && pruned
                .iter()
                .any(|id| row[column] == format!("Text({:?})", id.as_bytes()))
    };
    let mut expected = before.clone();
    expected
        .get_mut("run_events")
        .expect("the events table")
        .retain(|row| !named(row, "run_id"));
    let unstamped = |contents: &mut Contents| {
        let runs = contents.get_mut("runs").expect("the runs table");
        for row in runs.iter_mut().filter(|row| named(row, "id")) {
            row.remove("events_pruned_count");
            row.remove("events_pruned_at");
        }
        runs.sort();
    };
    let mut actual = after.clone();
    unstamped(&mut expected);
    unstamped(&mut actual);
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn a_dry_run_changes_nothing_and_the_prune_deletes_exactly_what_it_counted() {
    let fixture = Fixture::new();
    for (id, status, events) in [
        ("succeeded", RunStatus::Succeeded, 2),
        ("failed", RunStatus::Failed, 3),
        ("timed-out", RunStatus::TimedOut, 4),
        ("cancelled", RunStatus::Cancelled, 5),
        ("running", RunStatus::Running, 6),
    ] {
        fixture.run(PROJECT, id, status, events).await;
    }
    fixture
        .run("other", "succeeded", RunStatus::Succeeded, 7)
        .await;
    let seeded = fixture.contents();
    assert_eq!(seeded["run_events"].len(), 27);
    assert_eq!(seeded["results"].len(), 5);

    let success_due = FINISH + 100 * DAY;
    fixture.at(success_due);
    assert_eq!(
        fixture.both(None, Retention::default()).await,
        reply(1, 2, &[])
    );
    let after_success = fixture.contents();
    assert_only_pruned(&seeded, &after_success, &["succeeded"]);
    assert_eq!(fixture.stamped(), [("succeeded".into(), 2, success_due)]);

    let failed_due = FINISH + 366 * DAY;
    fixture.at(failed_due);
    assert_eq!(
        fixture.both(None, Retention::default()).await,
        reply(3, 12, &[])
    );
    let after_failed = fixture.contents();
    assert_only_pruned(
        &after_success,
        &after_failed,
        &["cancelled", "failed", "timed-out"],
    );
    assert_eq!(
        fixture.stamped(),
        [
            ("cancelled".into(), 5, failed_due),
            ("failed".into(), 3, failed_due),
            ("succeeded".into(), 2, success_due),
            ("timed-out".into(), 4, failed_due),
        ]
    );
    assert_eq!(after_failed["results"], seeded["results"]);
    assert_eq!(fixture.events(PROJECT, "running"), 6);
    assert_eq!(fixture.events("other", "succeeded"), 7);

    assert_eq!(
        fixture.both(None, Retention::default()).await,
        reply(0, 0, &[])
    );
    assert_eq!(fixture.contents(), after_failed);
}

#[tokio::test]
async fn each_class_keeps_the_longer_age_and_never_is_never_pruned() {
    let fixture = Fixture::new();
    fixture
        .run(PROJECT, "success", RunStatus::Succeeded, 2)
        .await;
    fixture.run(PROJECT, "failure", RunStatus::Failed, 3).await;
    let finite = Retention::default();
    let never_success = Retention {
        success_days: None,
        ..finite
    };
    let never = Retention {
        success_days: None,
        failed_days: None,
    };

    // At the flag's age, which is beyond the configured 90 days, nothing goes.
    fixture.at(FINISH + 180 * DAY);
    let failed_kept = "failed runs: kept for 365 days by configuration; --older-than 180 has no effect. To prune sooner, change retention.events.failed_days.";
    assert_eq!(
        fixture.both(Some(180), finite).await,
        reply(0, 0, &[failed_kept])
    );
    assert_eq!(fixture.events(PROJECT, "success"), 2);

    fixture.at(FINISH + 1_000 * DAY);
    let both_never = [
        "successful runs: events are kept forever by configuration (never). To prune sooner, change retention.events.success_days.",
        "failed runs: events are kept forever by configuration (never). To prune sooner, change retention.events.failed_days.",
    ];
    let before = fixture.contents();
    assert_eq!(fixture.both(None, never).await, reply(0, 0, &both_never));
    assert_eq!(fixture.contents(), before);

    // A `never` class stays through any flag; the other one is still pruned.
    assert_eq!(
        fixture.both(Some(30), never_success).await,
        reply(
            1,
            3,
            &[
                "successful runs: events are kept forever by configuration (never); --older-than 30 has no effect. To prune sooner, change retention.events.success_days.",
                "failed runs: kept for 365 days by configuration; --older-than 30 has no effect. To prune sooner, change retention.events.failed_days.",
            ]
        )
    );
    assert_eq!(fixture.events(PROJECT, "success"), 2);
    assert_eq!(fixture.events(PROJECT, "failure"), 0);

    // Just beyond the flag's age.
    fixture.at(FINISH + 180 * DAY + 1);
    assert_eq!(
        fixture.both(Some(180), finite).await,
        reply(1, 2, &[failed_kept])
    );
    assert_eq!(fixture.events(PROJECT, "success"), 0);
}

/// The run is exactly as old as its class keeps it at the first clock read of
/// each call, or a millisecond older, and the clock then moves.
#[tokio::test]
async fn a_prune_judges_every_age_at_one_cutoff_while_the_clock_moves() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "r", RunStatus::Succeeded, 2).await;
    let boundary = FINISH + 90 * DAY;

    fixture.at(boundary);
    fixture.clock.step.store(1, Ordering::SeqCst);
    assert_eq!(
        fixture
            .ask(real(None), Retention::default(), pending())
            .await
            .unwrap(),
        reply(0, 0, &[])
    );
    assert_eq!(fixture.events(PROJECT, "r"), 2);

    // A clock that is corrected backwards.
    fixture.at(boundary + 1);
    fixture.clock.step.store(-1, Ordering::SeqCst);
    assert_eq!(
        fixture
            .ask(real(None), Retention::default(), pending())
            .await
            .unwrap(),
        reply(1, 2, &[])
    );
    assert_eq!(fixture.events(PROJECT, "r"), 0);
}

/// A dry run cannot be read when the prune starts: the damaged run on the
/// second read page is only repaired by the first page's deletion.
#[tokio::test]
async fn a_prune_reports_what_it_committed_where_no_preview_could_be_read() {
    let fixture = Fixture::new();
    for index in 0..65 {
        let id = format!("r{index:02}");
        fixture.run(PROJECT, &id, RunStatus::Succeeded, 1).await;
    }
    open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("a writer")
        .execute_batch(
            "UPDATE runs SET events_pruned_count=-1 WHERE id='r64';
             CREATE TRIGGER repair_r64 AFTER DELETE ON run_events WHEN OLD.run_id='r00'
             BEGIN UPDATE runs SET events_pruned_count=NULL WHERE id='r64'; END",
        )
        .expect("the run is damaged");
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();
    fixture
        .ask(dry(None), Retention::default(), pending())
        .await
        .unwrap_err();
    assert_eq!(fixture.contents(), before);

    assert_eq!(
        fixture
            .ask(real(None), Retention::default(), pending())
            .await
            .unwrap(),
        reply(65, 65, &[])
    );
    assert_eq!(fixture.events(PROJECT, "r64"), 0);
}

#[tokio::test]
async fn a_refused_call_reads_and_writes_nothing() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "r", RunStatus::Succeeded, 3).await;
    fixture.at(FINISH + 400 * DAY);
    let before = fixture.contents();

    async fn refused(fixture: &Fixture) {
        let mut cases: Vec<(String, DbPruneBinding, OpContext, &str)> = Vec::new();
        for kind in [
            CallerKind::Tui,
            CallerKind::Web,
            CallerKind::Mcp,
            CallerKind::Agent,
        ] {
            let connection = session(kind, SessionMode::AllowDestructive);
            let binding = DbPruneBinding::local_owner(&connection, PROJECT);
            cases.push((format!("{kind:?}"), binding, connection, PROJECT));
        }
        let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
        let binding = DbPruneBinding::local_owner(&read_only, PROJECT);
        cases.push(("read only".into(), binding, read_only, PROJECT));
        for (what, caller) in [
            ("a worker", worker()),
            ("a task", task()),
            ("a foreign owner", owner("other")),
        ] {
            let connection = cli();
            let binding = DbPruneBinding {
                authenticated: Some(Authenticated {
                    session_id: connection.session_id,
                    caller,
                    lease: None,
                }),
            };
            cases.push((what.into(), binding, connection, PROJECT));
        }
        let connection = cli();
        let binding = DbPruneBinding::local_owner(&connection, PROJECT);
        cases.push(("another project".into(), binding, connection, "other"));
        let binding = DbPruneBinding::local_owner(&cli(), PROJECT);
        cases.push(("another connection".into(), binding, cli(), PROJECT));
        let connection = cli();
        let mut binding = DbPruneBinding::local_owner(&connection, PROJECT);
        binding.retire();
        cases.push(("retired".into(), binding, connection, PROJECT));

        for (what, binding, connection, project) in &cases {
            let served = ServedPrune::new(project, &fixture.storage);
            for args in [dry(None), real(None)] {
                let error = binding
                    .run(&served, connection, args, pending())
                    .await
                    .expect_err(what);
                assert_eq!(error.code, ErrorCode::NotPermitted, "{what} {args:?}");
                assert_eq!(error.execution, Execution::NotExecuted, "{what} {args:?}");
            }
        }
    }

    refused(&fixture).await;
    assert_eq!(fixture.contents(), before);

    // With the storage closed, a refusal is still a refusal and only an
    // admitted call meets the storage.
    fixture.storage.close().await.unwrap();
    refused(&fixture).await;
    for args in [dry(None), real(None)] {
        let error = fixture
            .ask(args, Retention::default(), pending())
            .await
            .unwrap_err();
        assert_ne!(error.code, ErrorCode::NotPermitted, "{args:?}");
    }
}

#[tokio::test]
async fn a_request_cancelled_before_the_prune_starts_changes_nothing() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "r", RunStatus::Succeeded, 3).await;
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();

    for args in [dry(None), real(None)] {
        let error = fixture
            .ask(args, Retention::default(), ready(()))
            .await
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::General, "{args:?}");
        assert_eq!(&*error.message, "event prune interrupted", "{args:?}");
        assert_eq!(error.execution, Execution::NotExecuted, "{args:?}");
    }

    // The first clock read is the cutoff of the dry run.
    let next = fixture.clock.reads.load(Ordering::SeqCst) + 1;
    fixture.clock.cancel_at.store(next, Ordering::SeqCst);
    let error = fixture
        .ask(
            dry(None),
            Retention::default(),
            fixture.clock.cancel.notified(),
        )
        .await
        .unwrap_err();
    assert_eq!(&*error.message, "event prune interrupted");
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(fixture.contents(), before);
}

#[tokio::test]
async fn a_cancelled_prune_reports_an_unknown_outcome_and_a_later_one_finishes() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "r", RunStatus::Succeeded, 3).await;
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();

    // The first clock read of the prune is its cutoff.
    let prune_cutoff = fixture.clock.reads.load(Ordering::SeqCst) + 1;
    fixture
        .clock
        .cancel_at
        .store(prune_cutoff, Ordering::SeqCst);

    let error = fixture
        .ask(
            real(None),
            Retention::default(),
            fixture.clock.cancel.notified(),
        )
        .await
        .unwrap_err();
    assert_eq!(&*error.message, "event prune interrupted");
    assert_eq!(error.execution, Execution::Unknown);
    assert_eq!(fixture.contents()["results"], before["results"]);

    let left = fixture.events(PROJECT, "r");
    let finished = fixture
        .ask(real(None), Retention::default(), pending())
        .await
        .unwrap();
    assert_eq!(finished.pruned.events, left);
    assert_eq!(fixture.events(PROJECT, "r"), 0);
    assert_eq!(fixture.contents()["results"], before["results"]);
}

#[tokio::test]
async fn a_damaged_run_stops_the_prune_with_the_runs_before_it_pruned() {
    let fixture = Fixture::new();
    // One read page of sound runs, then the damaged one on the next.
    for index in 0..65 {
        let id = format!("r{index:02}");
        fixture.run(PROJECT, &id, RunStatus::Succeeded, 1).await;
    }
    open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("a writer")
        .execute_batch("UPDATE runs SET events_pruned_count=-1 WHERE id='r64'")
        .expect("the run is damaged");
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();

    fixture
        .ask(dry(None), Retention::default(), pending())
        .await
        .unwrap_err();
    assert_eq!(fixture.contents(), before);

    let error = fixture
        .ask(real(None), Retention::default(), pending())
        .await
        .unwrap_err();
    assert_eq!(error.execution, Execution::Unknown);
    assert_eq!(fixture.events(PROJECT, "r00"), 0);
    assert_eq!(fixture.events(PROJECT, "r63"), 0);
    assert_eq!(fixture.events(PROJECT, "r64"), 1);
    assert_eq!(fixture.contents()["results"], before["results"]);
}

async fn assert_unavailable(
    binding: &DbPruneBinding,
    served: &ServedPrune<'_>,
    connection: &OpContext,
) {
    for args in [dry(Some(1)), real(Some(1))] {
        let error = binding
            .run(served, connection, args, pending())
            .await
            .expect_err("absent facts refuse before prune");
        assert_eq!(error.code, ErrorCode::StorageUnavailable);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
}

#[tokio::test]
async fn served_tick_controls_both_prune_modes() {
    tokio::time::timeout(BOUND, exercise_served_tick())
        .await
        .expect("the served tick test completes");
}

async fn exercise_served_tick() {
    let fixture = Fixture::new();
    fixture.run(PROJECT, "r", RunStatus::Succeeded, 2).await;
    fixture.at(FINISH + 100 * DAY);
    let before = fixture.contents();
    let connection = cli();
    let binding = DbPruneBinding::local_owner(&connection, PROJECT);
    let mut served = ServedPrune::new(PROJECT, &fixture.storage);
    let keep = Retention {
        success_days: Some(120),
        failed_days: None,
    };

    assert_unavailable(&binding, &served, &connection).await;
    assert!(served.advance(11));
    assert!(!served.publish(10, Retention::default()));
    assert!(!served.publish(12, Retention::default()));
    assert_unavailable(&binding, &served, &connection).await;
    assert!(served.publish(11, keep));
    assert!(!served.publish(11, Retention::default()));
    assert!(!served.advance(11));
    for args in [dry(Some(1)), real(Some(1))] {
        let result = binding
            .run(&served, &connection, args, pending())
            .await
            .expect("the fresh policy serves the request");
        assert_eq!(result.pruned, Pruned::default());
        assert!(result.explanations.iter().any(|line| line.contains("120")));
        assert!(
            result
                .explanations
                .iter()
                .any(|line| line.contains("never"))
        );
    }
    assert_eq!(fixture.contents(), before);

    assert!(served.advance(12));
    assert!(!served.advance(11));
    assert!(!served.publish(11, keep));
    assert_unavailable(&binding, &served, &connection).await;
    assert_eq!(fixture.contents(), before);

    assert!(served.publish(12, Retention::default()));
    let preview = binding
        .run(&served, &connection, dry(None), pending())
        .await
        .expect("the updated policy serves a preview");
    assert_eq!(preview, reply(1, 2, &[]));
    assert_eq!(fixture.contents(), before);
    assert_eq!(
        binding
            .run(&served, &connection, real(None), pending())
            .await
            .expect("the updated policy serves a prune"),
        preview
    );
    assert_only_pruned(&before, &fixture.contents(), &["r"]);
}
