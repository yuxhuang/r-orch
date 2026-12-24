//! The daily `events.prune` job (R62) over the real SQLite adapter. Runs are
//! seeded and read back through the storage port only.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use orch_core::RunUsage;
use orch_core::clock::{Clock, iso_from_epoch_ms};
use orch_core::store::events::SequencedEvent;
use orch_core::store::finish::{RunFinish, RunOutcome, RunResult, TotalsDelta};
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::store::{Caller, EntityKind, Lane, Principal, Storage, StorageExt, StoreError};
use orch_core::test_support::assert_hermetic;
use orch_domain::{Run, RunEvent, RunEventType, RunStatus};
use orch_engine::maintenance::driver::{
    CheckpointTrigger, Driver, JobError, Jobs, Ran, Stopped, WalSample,
};
use orch_engine::maintenance::handlers::{DueTimes, Handlers, LeaseExpiry};
use orch_engine::maintenance::jobs::wal::WalCheckpoint;
use orch_engine::maintenance::prune::{self, EventPruner, Pruned, Retention};
use orch_engine::maintenance::timer::Job;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::test_support::{self, CommitControl, CommitFault};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use tokio_util::sync::CancellationToken;

const DAY: i64 = 86_400_000;
/// 2026-01-01T00:00:00Z, when every finished run of these tests finished.
const FINISH: i64 = 1_767_225_600_000;

/// The storage clock. It can also arm a COMMIT fault on a later reading.
#[derive(Default)]
struct TestClock {
    now: AtomicI64,
    fuse: AtomicUsize,
    control: OnceLock<CommitControl>,
    #[cfg(target_os = "linux")]
    preview_cancel: OnceLock<tokio_util::sync::CancellationToken>,
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        #[cfg(target_os = "linux")]
        if let Some(token) = self.preview_cancel.get() {
            token.cancel();
        }
        let armed = self
            .fuse
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if armed == Ok(1) {
            self.control
                .get()
                .unwrap()
                .arm(CommitFault::RolledBackUnknown)
                .unwrap();
        }
        self.now.load(Ordering::SeqCst)
    }
    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now.load(Ordering::SeqCst))
    }
}

/// What the composition root will do: hand the job the adapter's prune.
struct Sqlite(SqliteStorage);

#[async_trait]
impl EventPruner for Sqlite {
    async fn prune(
        &self,
        caller: Caller,
        retention: Retention,
    ) -> orch_core::store::Result<Pruned> {
        let (runs, events) = self
            .0
            .prune_retained_run_events(caller, retention.success_days, retention.failed_days)
            .await?;
        Ok(Pruned { runs, events })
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

fn open(root: &Path, clock: &Arc<TestClock>) -> Sqlite {
    assert_hermetic(root);
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let options = StorageOptions {
        clock: clock.clone(),
        ..StorageOptions::default()
    };
    let (storage, control) = test_support::open(Arc::new(data), options).unwrap();
    // Each instance has its own arm; a test that reopens does not use it again.
    let _ = clock.control.set(control);
    Sqlite(storage)
}

struct Fixture {
    root: tempfile::TempDir,
    clock: Arc<TestClock>,
    pruner: Sqlite,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let clock = Arc::new(TestClock::default());
        clock.now.store(FINISH, Ordering::SeqCst);
        let pruner = open(root.path(), &clock);
        Self {
            root,
            clock,
            pruner,
        }
    }

    fn at(&self, now: i64) {
        self.clock.now.store(now, Ordering::SeqCst);
    }

    /// Close the database and open it again, as a restart does.
    async fn reopen(self) -> Self {
        let Self {
            root,
            clock,
            pruner,
        } = self;
        pruner.0.close().await.unwrap();
        let pruner = open(root.path(), &clock);
        Self {
            root,
            clock,
            pruner,
        }
    }

    /// A claimed run with `events` events, finished at [`FINISH`] unless
    /// `status` is `Running`, with a result that names the run.
    async fn run(&self, project: &str, id: &str, status: RunStatus, events: u64) {
        let run: Run = serde_json::from_value(serde_json::json!({
            "id": id, "task_id": format!("t-{id}"), "agent_id": format!("a-{id}"),
            "attempt": 1, "status": "preparing", "started_at": "2025-12-31T00:00:00Z",
            "workspace_path": "/synthetic", "prompt": "synthetic"
        }))
        .unwrap();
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
        self.pruner
            .0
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
            .unwrap();
    }

    async fn events(&self, project: &str, id: &str) -> u64 {
        let view = self.pruner.0.read(owner(project)).await.unwrap();
        let mut count = 0;
        let mut after = 0;
        loop {
            let page = view.read_events(id, after, 1_000).await.unwrap();
            let Some(last) = page.last() else {
                return count;
            };
            after = last.seq;
            count += page.len() as u64;
        }
    }

    async fn pass(&self, project: &str, retention: Retention) -> Pruned {
        let done = prune::run(&self.pruner, &*self.clock, owner(project), retention)
            .await
            .unwrap();
        assert_eq!(
            done.next_due_at,
            self.clock.now.load(Ordering::SeqCst) + DAY
        );
        done.pruned
    }
}

fn pruned(runs: u64, events: u64) -> Pruned {
    Pruned { runs, events }
}

const RUNS: [(&str, RunStatus); 5] = [
    ("succeeded", RunStatus::Succeeded),
    ("failed", RunStatus::Failed),
    ("timed-out", RunStatus::TimedOut),
    ("cancelled", RunStatus::Cancelled),
    ("running", RunStatus::Running),
];

#[tokio::test]
async fn events_are_pruned_by_outcome_and_age() {
    let fixture = Fixture::new();
    for (id, status) in RUNS {
        fixture.run("p", id, status, 2).await;
    }
    let retention = Retention::default();

    fixture.at(FINISH + 90 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(0, 0));
    fixture.at(FINISH + 90 * DAY + 1);
    assert_eq!(fixture.pass("p", retention).await, pruned(1, 2));
    assert_eq!(fixture.events("p", "succeeded").await, 0);
    assert_eq!(fixture.events("p", "failed").await, 2);

    fixture.at(FINISH + 365 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(0, 0));
    fixture.at(FINISH + 365 * DAY + 1);
    assert_eq!(fixture.pass("p", retention).await, pruned(3, 6));
    for id in ["failed", "timed-out", "cancelled"] {
        assert_eq!(fixture.events("p", id).await, 0, "{id}");
    }
    fixture.at(FINISH + 9_999 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(0, 0));
    assert_eq!(fixture.events("p", "running").await, 2);
}

#[tokio::test]
async fn configured_ages_replace_the_defaults() {
    let fixture = Fixture::new();
    fixture.run("p", "succeeded", RunStatus::Succeeded, 1).await;
    fixture.run("p", "failed", RunStatus::Failed, 1).await;
    let retention = Retention {
        success_days: Some(400),
        failed_days: Some(7),
    };
    fixture.at(FINISH + 366 * DAY);
    assert_eq!(fixture.pass("p", retention).await, pruned(1, 1));
    assert_eq!(fixture.events("p", "succeeded").await, 1);
    assert_eq!(fixture.events("p", "failed").await, 0);
}

#[tokio::test]
async fn never_disables_pruning() {
    for (retention, left) in [
        (
            Retention {
                success_days: None,
                ..Retention::default()
            },
            [1, 0],
        ),
        (
            Retention {
                failed_days: None,
                ..Retention::default()
            },
            [0, 1],
        ),
        (
            Retention {
                success_days: None,
                failed_days: None,
            },
            [1, 1],
        ),
    ] {
        let fixture = Fixture::new();
        fixture.run("p", "succeeded", RunStatus::Succeeded, 1).await;
        fixture.run("p", "failed", RunStatus::Failed, 1).await;
        fixture.at(FINISH + 9_999 * DAY);
        fixture.pass("p", retention).await;
        let got = [
            fixture.events("p", "succeeded").await,
            fixture.events("p", "failed").await,
        ];
        assert_eq!(got, left, "{retention:?}");
    }
}

#[tokio::test]
async fn results_survive_pruning() {
    let fixture = Fixture::new();
    fixture.run("p", "succeeded", RunStatus::Succeeded, 3).await;
    fixture.run("p", "failed", RunStatus::Failed, 3).await;
    fixture.at(FINISH + 9_999 * DAY);
    assert_eq!(fixture.pass("p", Retention::default()).await, pruned(2, 6));
    let view = fixture.pruner.0.read(owner("p")).await.unwrap();
    for id in ["succeeded", "failed"] {
        assert_eq!(
            view.read_run_result(id).await.unwrap(),
            Some(RunResult {
                summary: format!("result of {id}"),
            })
        );
        assert!(view.get(EntityKind::Run, id).await.unwrap().is_some());
        assert!(view.read_run_usage(id).await.unwrap().is_some());
    }
}

#[tokio::test]
async fn pruning_stays_in_the_callers_project() {
    let fixture = Fixture::new();
    fixture.run("p", "r", RunStatus::Succeeded, 2).await;
    fixture.run("q", "r", RunStatus::Succeeded, 3).await;
    fixture.at(FINISH + 9_999 * DAY);
    assert_eq!(fixture.pass("p", Retention::default()).await, pruned(1, 2));
    assert_eq!(fixture.events("p", "r").await, 0);
    assert_eq!(fixture.events("q", "r").await, 3);
}

/// A pass that fails part way keeps what it committed, and after a restart the
/// next pass deletes the rest.
#[tokio::test]
async fn an_interrupted_prune_resumes() {
    const EVENTS: u64 = 2_003;
    let fixture = Fixture::new();
    fixture.run("p", "r", RunStatus::Succeeded, EVENTS).await;
    fixture.at(FINISH + 9_999 * DAY);
    // The pass reads the storage clock for its cutoff and then once for each
    // writer transaction, so the third reading faults the second transaction.
    fixture.clock.fuse.store(3, Ordering::SeqCst);
    let failed = prune::run(
        &fixture.pruner,
        &*fixture.clock,
        owner("p"),
        Retention::default(),
    )
    .await;
    assert!(failed.is_err(), "no new due time for a failed pass");
    let left = fixture.events("p", "r").await;
    // One transaction holds at most 1,000 rows, events and run updates alike.
    assert!(left < EVENTS && left > EVENTS - 1_000, "{left}");

    let fixture = fixture.reopen().await;
    assert_eq!(
        fixture.pass("p", Retention::default()).await,
        pruned(1, left)
    );
    assert_eq!(fixture.events("p", "r").await, 0);
    assert_eq!(fixture.pass("p", Retention::default()).await, pruned(0, 0));
}

/// How a save of a due time fails.
#[derive(Debug, Clone, Copy)]
enum SaveFault {
    /// It stores nothing and reports a failure.
    Refused,
    /// It stores the time and reports a failure.
    ReplyLost,
}

/// The stored due times. Nothing in the product stores them yet, so these live
/// here and outlive the database instance, as stored ones would.
#[derive(Default)]
struct Due {
    stored: Mutex<BTreeMap<Job, i64>>,
    /// The jobs that asked for a save since this daemon started.
    asked: Mutex<Vec<Job>>,
    /// Applies to every save while set, so that no retry gets past it.
    fault: Mutex<Option<SaveFault>>,
}

impl Due {
    fn stored(&self, job: Job) -> i64 {
        self.stored.lock().unwrap()[&job]
    }
}

#[async_trait]
impl DueTimes for Due {
    async fn save(&self, job: Job, due_at: i64) -> orch_core::store::Result<()> {
        self.asked.lock().unwrap().push(job);
        let fault = *self.fault.lock().unwrap();
        if !matches!(fault, Some(SaveFault::Refused)) {
            self.stored.lock().unwrap().insert(job, due_at);
        }
        match fault {
            None => Ok(()),
            Some(_) => Err(StoreError::CounterExhausted),
        }
    }
}

/// The adapter's prune, recording what each completed pass deleted.
struct Passes {
    adapter: Sqlite,
    done: Mutex<Vec<Pruned>>,
}

#[async_trait]
impl EventPruner for Passes {
    async fn prune(
        &self,
        caller: Caller,
        retention: Retention,
    ) -> orch_core::store::Result<Pruned> {
        let done = self.adapter.prune(caller, retention).await?;
        self.done.lock().unwrap().push(done);
        Ok(done)
    }
}

struct Unscheduled;

#[async_trait]
impl LeaseExpiry for Unscheduled {
    async fn pass(&self) -> Result<i64, JobError> {
        panic!("lease expiry is not scheduled here");
    }
}

/// One daemon over the open database: it drives from the stored due times until
/// the prune asks to save its next one, and is then stopped. Returns what it
/// left and what its passes deleted. The stop comes from another worker thread,
/// so a driver that never yields fails the test and does not hang it.
async fn daemon(fixture: &Fixture, due: &Arc<Due>) -> (Stopped, Vec<Pruned>) {
    let storage = fixture.pruner.0.clone();
    let stop = CancellationToken::new();
    let pruner = Arc::new(Passes {
        adapter: Sqlite(storage.clone()),
        done: Mutex::default(),
    });
    let handlers = Handlers {
        storage: Arc::new(storage.clone()),
        caller: owner("p"),
        clock: fixture.clock.clone(),
        pruner: pruner.clone(),
        retention: Retention::default(),
        expiry: Arc::new(Unscheduled),
        wal: WalCheckpoint::new(
            Arc::new(storage),
            owner("p"),
            fixture.clock.clone(),
            stop.clone(),
            i64::MAX,
        ),
        due: due.clone(),
    };
    due.asked.lock().unwrap().clear();
    let driver = Driver::new(due.stored.lock().unwrap().clone());
    let watch = tokio::spawn({
        let (due, stop) = (due.clone(), stop.clone());
        async move {
            let deadline = Instant::now() + Duration::from_secs(60);
            while !due.asked.lock().unwrap().contains(&Job::PruneEvents)
                && Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            stop.cancel();
        }
    });
    let grace = Duration::from_secs(5);
    let stopped = driver.run(&handlers, &*fixture.clock, stop, grace).await;
    watch.await.unwrap();
    let asked = due.asked.lock().unwrap().contains(&Job::PruneEvents);
    assert!(asked, "the prune saved no due time");
    let done = pruner.done.lock().unwrap().clone();
    (stopped, done)
}

/// The events left of the succeeded, the failed and the running run.
async fn left(fixture: &Fixture) -> [u64; 3] {
    [
        fixture.events("p", "succeeded").await,
        fixture.events("p", "failed").await,
        fixture.events("p", "running").await,
    ]
}

/// A pass that pruned but could not confirm its next due time keeps the old one.
/// After a restart the job runs at the time the store holds, deletes nothing a
/// second time, and still takes what becomes old later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prune_whose_due_save_failed_converges_after_a_restart() {
    // Past the age of a successful run and short of that of a failed one.
    const START: i64 = FINISH + 100 * DAY;
    const LATER: i64 = FINISH + 366 * DAY;

    for (fault, held) in [
        (SaveFault::Refused, START),
        (SaveFault::ReplyLost, START + DAY),
    ] {
        let fixture = Fixture::new();
        for (id, status) in [
            ("succeeded", RunStatus::Succeeded),
            ("failed", RunStatus::Failed),
            ("running", RunStatus::Running),
        ] {
            fixture.run("p", id, status, 3).await;
        }
        fixture.at(START);
        let due = Arc::new(Due::default());
        due.stored.lock().unwrap().insert(Job::PruneEvents, START);
        *due.fault.lock().unwrap() = Some(fault);

        let (stopped, passes) = daemon(&fixture, &due).await;
        assert_eq!(passes[0], pruned(1, 3), "{fault:?}");
        // The driver does not use a time whose save it could not confirm.
        assert_eq!(stopped.due[&Job::PruneEvents], START, "{fault:?}");
        assert_eq!(due.stored(Job::PruneEvents), held, "{fault:?}");
        assert_eq!(left(&fixture).await, [0, 3, 3], "{fault:?}");
        let view = fixture.pruner.0.read(owner("p")).await.unwrap();
        let after_prune = view.get(EntityKind::Run, "succeeded").await.unwrap();
        assert!(after_prune.is_some(), "{fault:?}");
        drop(view);
        *due.fault.lock().unwrap() = None;

        let fixture = fixture.reopen().await;
        assert_eq!(left(&fixture).await, [0, 3, 3], "{fault:?}");
        fixture.at(held);
        let (stopped, passes) = daemon(&fixture, &due).await;
        assert_eq!(passes, [pruned(0, 0)], "{fault:?}");
        assert_eq!(stopped.due[&Job::PruneEvents], held + DAY, "{fault:?}");
        assert_eq!(due.stored(Job::PruneEvents), held + DAY, "{fault:?}");
        assert_eq!(left(&fixture).await, [0, 3, 3], "{fault:?}");
        let view = fixture.pruner.0.read(owner("p")).await.unwrap();
        let after_retry = view.get(EntityKind::Run, "succeeded").await.unwrap();
        assert_eq!(after_retry, after_prune, "{fault:?}");
        drop(view);

        let fixture = fixture.reopen().await;
        fixture.at(LATER);
        let (_, passes) = daemon(&fixture, &due).await;
        assert_eq!(passes, [pruned(1, 3)], "{fault:?}");
        assert_eq!(due.stored(Job::PruneEvents), LATER + DAY, "{fault:?}");
        assert_eq!(left(&fixture).await, [0, 0, 3], "{fault:?}");
        let view = fixture.pruner.0.read(owner("p")).await.unwrap();
        for id in ["succeeded", "failed"] {
            let result = view.read_run_result(id).await.unwrap().unwrap();
            assert_eq!(result.summary, format!("result of {id}"), "{fault:?}");
        }
    }
}

const ATTENTION_PERIOD_MS: i64 = 30_000;
const REOPENED_UTC: i64 = FINISH - 3_600_000;

// Until the production deadline repository and handler exist, exercise the
// driver at its Jobs boundary. The file is the test's one saved deadline.
struct AttentionPasses<'a> {
    clock: &'a TestClock,
    deadline: &'a Path,
    attempts: Mutex<Vec<i64>>,
    saves: Mutex<Vec<(Job, i64)>>,
}

#[async_trait]
impl Jobs for AttentionPasses<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        assert_eq!(job, Job::EvaluateAttention);
        let now = self.clock.now_ms();
        let mut attempts = self.attempts.lock().unwrap();
        attempts.push(now);
        match attempts.len() {
            1 => Err("synthetic evaluation refusal".into()),
            2 => Ok(Ran::Completed {
                next_due_at: now + ATTENTION_PERIOD_MS,
            }),
            _ => panic!("unexpected third evaluation at {now}"),
        }
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        Ok(WalSample::NotWired)
    }

    async fn checkpoint(&self, _: CheckpointTrigger) -> Result<i64, JobError> {
        panic!("WAL checkpoint is not scheduled here");
    }

    async fn save_due(&self, job: Job, due_at: i64) -> orch_core::store::Result<()> {
        assert_eq!(job, Job::EvaluateAttention);
        self.saves.lock().unwrap().push((job, due_at));
        std::fs::write(self.deadline, due_at.to_string()).unwrap();
        Ok(())
    }
}

async fn check_reopened_attention_deadline(saved_due: i64, first_offset_ms: i64) {
    let root = tempfile::tempdir().unwrap();
    assert_hermetic(root.path());
    let deadline = root.path().join("attention-evaluate-due");
    std::fs::write(&deadline, saved_due.to_string()).unwrap();

    let load = || -> i64 { std::fs::read_to_string(&deadline).unwrap().parse().unwrap() };
    let clock = TestClock::default();
    clock.now.store(REOPENED_UTC, Ordering::SeqCst);
    let jobs = AttentionPasses {
        clock: &clock,
        deadline: &deadline,
        attempts: Mutex::default(),
        saves: Mutex::default(),
    };
    let stop = CancellationToken::new();
    let driver = Driver::new(BTreeMap::from([(Job::EvaluateAttention, load())]));
    let mut running =
        std::pin::pin!(driver.run(&jobs, &clock, stop.clone(), Duration::from_secs(5)));

    let retry_offset_ms = first_offset_ms + 1_000;
    let first = REOPENED_UTC + first_offset_ms;
    let retry = REOPENED_UTC + retry_offset_ms;
    let replacement = retry + ATTENTION_PERIOD_MS;
    let mut elapsed = 0;
    for (at, expected) in [
        (0, &[][..]),
        (first_offset_ms - 1, &[]),
        (first_offset_ms, &[first]),
        (retry_offset_ms - 1, &[first]),
        (retry_offset_ms, &[first, retry]),
    ] {
        clock.now.store(REOPENED_UTC + at, Ordering::SeqCst);
        tokio::time::advance(Duration::from_millis(u64::try_from(at - elapsed).unwrap())).await;
        elapsed = at;
        assert!(futures::poll!(&mut running).is_pending());
        let stored = load();
        let saves = jobs.saves.lock().unwrap();
        assert_eq!(
            jobs.attempts.lock().unwrap().as_slice(),
            expected,
            "evaluation attempts at elapsed {at} ms (seeded due: {saved_due}, stored due: {stored}, saves: {saves:?})",
        );
        if at < retry_offset_ms {
            assert!(saves.is_empty(), "premature completion save at {at} ms");
            assert_eq!(stored, saved_due, "stored due at elapsed {at} ms");
        } else {
            assert_eq!(*saves, [(Job::EvaluateAttention, replacement)]);
            assert_eq!(stored, replacement, "stored due at elapsed {at} ms");
        }
    }

    stop.cancel();
    let stopped = running.await;
    assert_eq!(stopped.due[&Job::EvaluateAttention], replacement);
    assert_eq!(load(), replacement);
}

#[tokio::test(start_paused = true)]
async fn a_reopened_attention_evaluation_caps_its_saved_due_and_paces_one_failure() {
    check_reopened_attention_deadline(FINISH + ATTENTION_PERIOD_MS, 30_000).await;
}

#[tokio::test(start_paused = true)]
async fn a_reopened_attention_evaluation_already_within_one_period_paces_one_failure() {
    check_reopened_attention_deadline(REOPENED_UTC + ATTENTION_PERIOD_MS, 30_000).await;
}

#[tokio::test(start_paused = true)]
async fn a_reopened_attention_evaluation_keeps_a_five_second_due_and_paces_one_failure() {
    check_reopened_attention_deadline(REOPENED_UTC + 5_000, 5_000).await;
}

#[cfg(target_os = "linux")]
mod owner_preview {
    use super::*;
    use orch_engine::container::{
        PrunePreview, PrunePreviewError, PruneSession, preview_event_prune,
    };

    async fn preview(
        fixture: &Fixture,
        policy: Retention,
        older_than: Option<u32>,
    ) -> PrunePreview {
        preview_event_prune(
            &fixture.pruner.0,
            "p",
            &owner("p"),
            PruneSession::LocalSocket,
            policy,
            older_than,
            &CancellationToken::new(),
        )
        .await
        .unwrap()
    }

    async fn reopen(fixture: Fixture) -> Fixture {
        let Fixture {
            root,
            clock,
            pruner,
        } = fixture;
        pruner.0.close().await.unwrap();
        let pruner = open(root.path(), &clock);
        Fixture {
            root,
            clock,
            pruner,
        }
    }

    #[tokio::test]
    async fn counts_multiple_pages_and_preserves_runs_events_and_results_on_reopen() {
        let fixture = Fixture::new();
        // Cross the 64-run snapshot bound and the 1,000-row writer limit.
        for index in 0..65 {
            let events = if index == 64 { 1_001 } else { 2 };
            fixture
                .run("p", &format!("r-{index:02}"), RunStatus::Succeeded, events)
                .await;
        }
        fixture.run("q", "r-64", RunStatus::Succeeded, 4).await;
        fixture.at(FINISH + 400 * DAY);
        let view = fixture.pruner.0.read(owner("p")).await.unwrap();
        let before = view.get(EntityKind::Run, "r-64").await.unwrap().unwrap();
        drop(view);

        assert_eq!(
            preview(&fixture, Retention::default(), None).await,
            PrunePreview {
                runs: 65,
                events: 1_129,
                explanations: vec![],
            }
        );

        let fixture = reopen(fixture).await;
        let view = fixture.pruner.0.read(owner("p")).await.unwrap();
        let after = view.get(EntityKind::Run, "r-64").await.unwrap().unwrap();
        assert_eq!(after, before);
        assert_eq!(
            view.read_run_result("r-64").await.unwrap(),
            Some(RunResult {
                summary: "result of r-64".into(),
            })
        );
        assert_eq!(fixture.events("p", "r-64").await, 1_001);
        assert_eq!(fixture.events("q", "r-64").await, 4);
        let again = preview(&fixture, Retention::default(), None).await;
        assert_eq!((again.runs, again.events), (65, 1_129));
    }

    #[tokio::test]
    async fn keeps_the_per_class_floors_and_explains_never() {
        let fixture = Fixture::new();
        fixture.run("p", "success", RunStatus::Succeeded, 2).await;
        fixture.run("p", "failure", RunStatus::Failed, 3).await;
        let policy = Retention {
            success_days: Some(90),
            failed_days: Some(365),
        };

        fixture.at(FINISH + 180 * DAY);
        let at_cutoff = preview(&fixture, policy, Some(180)).await;
        assert_eq!((at_cutoff.runs, at_cutoff.events), (0, 0));
        fixture.at(FINISH + 180 * DAY + 1);
        let after_cutoff = preview(&fixture, policy, Some(180)).await;
        assert_eq!((after_cutoff.runs, after_cutoff.events), (1, 2));
        assert_eq!(
            after_cutoff.explanations,
            [
                "failed runs: kept for 365 days by configuration; --older-than 180 has no effect. To prune sooner, change retention.events.failed_days.",
            ]
        );

        fixture.at(FINISH + 365 * DAY + 1);
        let policy = Retention {
            success_days: None,
            ..policy
        };
        let mixed = preview(&fixture, policy, Some(30)).await;
        assert_eq!((mixed.runs, mixed.events), (1, 3));
        assert_eq!(
            mixed.explanations,
            [
                "successful runs: events are kept forever by configuration (never); --older-than 30 has no effect. To prune sooner, change retention.events.success_days.",
                "failed runs: kept for 365 days by configuration; --older-than 30 has no effect. To prune sooner, change retention.events.failed_days.",
            ]
        );
        let max = preview(&fixture, policy, Some(u32::MAX)).await;
        assert_eq!((max.runs, max.events), (0, 0));
        assert_eq!(
            max.explanations,
            [format!(
                "successful runs: events are kept forever by configuration (never); --older-than {} has no effect. To prune sooner, change retention.events.success_days.",
                u32::MAX,
            )]
        );

        let never = Retention {
            success_days: None,
            failed_days: None,
        };
        let report = preview(&fixture, never, None).await;
        assert_eq!((report.runs, report.events), (0, 0));
        assert_eq!(
            report.explanations,
            [
                "successful runs: events are kept forever by configuration (never). To prune sooner, change retention.events.success_days.",
                "failed runs: events are kept forever by configuration (never). To prune sooner, change retention.events.failed_days.",
            ]
        );
    }

    #[tokio::test]
    async fn refuses_wrong_project_principal_and_session_before_reading() {
        let fixture = Fixture::new();
        fixture.pruner.0.close().await.unwrap();
        let worker = Caller {
            principal: Principal::Worker {
                identity: "synthetic".into(),
            },
            ..owner("p")
        };
        let task = Caller {
            principal: Principal::Task {
                identity: "synthetic".into(),
                task: "t".into(),
                run: "r".into(),
                lineage: "l".into(),
                epoch: 1,
            },
            ..owner("p")
        };
        let cancel = CancellationToken::new();
        for (caller, session) in [
            (worker, PruneSession::LocalSocket),
            (task, PruneSession::LocalSocket),
            (owner("q"), PruneSession::LocalSocket),
            (owner("p"), PruneSession::Remote),
            (owner("p"), PruneSession::Mcp),
            (owner("p"), PruneSession::Agent),
        ] {
            let result = preview_event_prune(
                &fixture.pruner.0,
                "p",
                &caller,
                session,
                Retention::default(),
                None,
                &cancel,
            )
            .await;
            assert!(
                matches!(result, Err(PrunePreviewError::NotPermitted)),
                "{caller:?} {session:?}: {result:?}"
            );
        }
        let result = preview_event_prune(
            &fixture.pruner.0,
            "p",
            &owner("p"),
            PruneSession::LocalSocket,
            Retention::default(),
            None,
            &cancel,
        )
        .await;
        assert!(
            matches!(result, Err(PrunePreviewError::Store(_))),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn interruption_after_admission_leaves_a_fresh_preview_unchanged() {
        let fixture = Fixture::new();
        fixture.run("p", "r", RunStatus::Succeeded, 3).await;
        fixture.at(FINISH + 100 * DAY);
        let cancel = CancellationToken::new();
        // The storage cutoff sample cancels before the first snapshot replies.
        fixture.clock.preview_cancel.set(cancel.clone()).unwrap();
        let result = preview_event_prune(
            &fixture.pruner.0,
            "p",
            &owner("p"),
            PruneSession::LocalSocket,
            Retention::default(),
            None,
            &cancel,
        )
        .await;
        assert!(cancel.is_cancelled());
        assert!(
            matches!(result, Err(PrunePreviewError::Interrupted)),
            "{result:?}"
        );

        let fixture = reopen(fixture).await;
        assert_eq!(fixture.events("p", "r").await, 3);
        let report = preview(&fixture, Retention::default(), None).await;
        assert_eq!((report.runs, report.events), (1, 3));
    }
}
