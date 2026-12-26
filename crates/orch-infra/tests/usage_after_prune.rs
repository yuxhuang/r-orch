//! What the SQLite store still holds after event pruning and a reopen, for runs
//! of every finished status (spec R62, R86, R87). Every run is made up. It is
//! claimed, given events and finished through the storage port, then pruned by
//! `prune_retained_run_events` under the default ages.
use orch_core::{
    RunUsage,
    clock::iso_from_epoch_ms,
    store::{
        Caller, Entity, EntityKind, Lane, Principal, Record, Storage, StorageExt,
        events::{EventGap, SequencedEvent},
        finish::{FinishOutcome, ProjectTotals, RunFinish, RunOutcome, RunResult, TotalsDelta},
        leases::ClaimedRunOutcome,
    },
    test_support::{FIXED_NOW_MS, FixedClock, make_run},
};
use orch_domain::{RunEvent, RunEventType, RunStatus};
use orch_infra::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{SqliteStorage, StorageOptions},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

const BOUND: Duration = Duration::from_secs(30);
const DAY_MS: i64 = 86_400_000;
const SUCCESS_DAYS: u32 = 90;
const FAILED_DAYS: u32 = 365;
/// Older than both retention ages.
const PAST_BOTH: i64 = 400;
/// Older than the success age and younger than the failed age.
const BETWEEN: i64 = 100;
/// The one gap of every run, between its two events.
const GAP: EventGap = EventGap {
    after_seq: 1,
    dropped: 1,
};

#[derive(Clone, Copy, PartialEq)]
enum Events {
    Pruned,
    Kept,
}

/// One made-up run: how it ends, what it reported and what retention owes it.
struct Case {
    run: &'static str,
    /// `Preparing` and `Running` are never finished.
    status: RunStatus,
    age_days: i64,
    events: Events,
    /// Input, output, reasoning, cache read, cache write. `None` is unknown.
    tokens: [Option<i64>; 5],
    model: Option<&'static str>,
    cli_version: Option<&'static str>,
}

impl Case {
    fn finished(&self) -> bool {
        !matches!(self.status, RunStatus::Preparing | RunStatus::Running)
    }

    fn usage(&self) -> RunUsage {
        let [input, output, reasoning, cache_read, cache_write] = self.tokens;
        RunUsage {
            tokens_input: input,
            tokens_output: output,
            tokens_reasoning: reasoning,
            tokens_cache_read: cache_read,
            tokens_cache_write: cache_write,
            model: self.model.map(str::to_owned),
            adapter_version: self.cli_version.map(str::to_owned),
        }
    }

    fn result(&self) -> Option<RunResult> {
        self.finished().then(|| RunResult {
            summary: format!("{} synthetic result", self.run),
        })
    }

    fn seeded_events(&self) -> Vec<SequencedEvent> {
        [1, 3]
            .into_iter()
            .map(|seq| SequencedEvent {
                seq,
                event: RunEvent {
                    timestamp: iso_from_epoch_ms(FIXED_NOW_MS - self.age_days * DAY_MS),
                    event_type: RunEventType::AgentOutput,
                    data: serde_json::json!({ "text": format!("{} event {seq}", self.run) }),
                },
            })
            .collect()
    }
}

/// Over the failed, timed-out and cancelled runs that are pruned, each of the
/// five counters is seen as a count, as zero and as unknown.
fn cases() -> [Case; 10] {
    use Events::{Kept, Pruned};
    use RunStatus::{Cancelled, Failed, Preparing, Running, Succeeded, TimedOut};
    let case = |run, status, age_days, events, tokens, model, cli_version| Case {
        run,
        status,
        age_days,
        events,
        tokens,
        model,
        cli_version,
    };
    let z: Option<i64> = Some(0);
    let unknown: [Option<i64>; 5] = [None; 5];
    [
        case(
            "run_failed",
            Failed,
            PAST_BOTH,
            Pruned,
            [Some(101), z, None, Some(104), z],
            Some("synthetic-model-failed"),
            Some("synthetic-cli-failed 1.0"),
        ),
        case(
            "run_timed_out",
            TimedOut,
            PAST_BOTH,
            Pruned,
            [z, None, Some(303), z, None],
            None,
            Some("synthetic-cli-timed-out 2.0"),
        ),
        case(
            "run_cancelled",
            Cancelled,
            PAST_BOTH,
            Pruned,
            [None, Some(202), z, None, Some(505)],
            Some("synthetic-model-cancelled"),
            None,
        ),
        case(
            "run_cancelled_silent",
            Cancelled,
            PAST_BOTH,
            Pruned,
            unknown,
            None,
            None,
        ),
        case(
            "run_succeeded",
            Succeeded,
            BETWEEN,
            Pruned,
            [Some(11), Some(12), Some(13), Some(14), Some(15)],
            Some("synthetic-model-succeeded"),
            Some("synthetic-cli-succeeded 3.0"),
        ),
        case(
            "run_failed_recent",
            Failed,
            BETWEEN,
            Kept,
            [Some(21), z, None, Some(24), Some(25)],
            Some("synthetic-model-failed-recent"),
            Some("synthetic-cli-failed-recent 4.0"),
        ),
        case(
            "run_timed_out_recent",
            TimedOut,
            BETWEEN,
            Kept,
            [Some(31), None, Some(33), z, None],
            Some("synthetic-model-timed-out-recent"),
            None,
        ),
        case(
            "run_cancelled_recent",
            Cancelled,
            BETWEEN,
            Kept,
            [None, Some(42), z, None, Some(45)],
            None,
            Some("synthetic-cli-cancelled-recent 5.0"),
        ),
        case("run_running", Running, PAST_BOTH, Kept, unknown, None, None),
        case(
            "run_preparing",
            Preparing,
            PAST_BOTH,
            Kept,
            unknown,
            None,
            None,
        ),
    ]
}

fn caller() -> Caller {
    Caller {
        project: "synthetic-usage".into(),
        principal: Principal::Owner {
            identity: "synthetic-owner".into(),
        },
    }
}

fn open(data: &Arc<DataDir>) -> SqliteStorage {
    let options = StorageOptions {
        clock: Arc::new(FixedClock::at(FIXED_NOW_MS)),
        ..Default::default()
    };
    SqliteStorage::open(data.clone(), options).unwrap()
}

/// Claim, events and gap, then the finish of a run that has ended.
async fn seed(storage: &SqliteStorage, case: &Case) {
    let ended_at = iso_from_epoch_ms(FIXED_NOW_MS - case.age_days * DAY_MS);
    let mut run = make_run();
    run.id = case.run.into();
    run.task_id = format!("tsk_of_{}", case.run);
    run.agent_id = format!("agt_of_{}", case.run);
    run.started_at = ended_at.clone();
    run.status = if case.finished() {
        RunStatus::Running
    } else {
        case.status
    };
    let events = case.seeded_events();
    let end = case.result().map(|result| {
        let outcome = RunOutcome {
            status: case.status,
            finished_at: ended_at,
            error: (case.status != RunStatus::Succeeded)
                .then(|| format!("{} synthetic error", case.run)),
            error_kind: None,
            tokens: None,
        };
        let count = |n: Option<i64>| n.map(|n| u64::try_from(n).unwrap());
        let usage = case.usage();
        let totals = TotalsDelta {
            runs: 1,
            tokens_input: count(usage.tokens_input),
            tokens_output: count(usage.tokens_output),
            tokens_reasoning: count(usage.tokens_reasoning),
            tokens_cache_read: count(usage.tokens_cache_read),
            tokens_cache_write: count(usage.tokens_cache_write),
            ..Default::default()
        };
        (outcome, usage, result, totals)
    });
    let finished = storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let ClaimedRunOutcome::Granted { lease, .. } =
                unit.allocate_claimed_run(run, FIXED_NOW_MS)?
            else {
                panic!("a fresh claim is held");
            };
            unit.append_events(&lease.run, &lease.lineage, lease.epoch, &events)?;
            unit.record_event_gap(&lease.run, GAP.after_seq, GAP.dropped)?;
            let Some((outcome, usage, result, totals)) = end else {
                return Ok(None);
            };
            let finish = RunFinish {
                run: lease.run,
                lineage: lease.lineage,
                epoch: lease.epoch,
                outcome,
                usage,
                result: Some(result),
                task: None,
                agent: None,
                retry: None,
                totals,
                remove_workspace: false,
            };
            unit.finish_run(&finish, FIXED_NOW_MS).map(Some)
        })
        .await
        .unwrap();
    assert!(
        matches!(
            (case.finished(), &finished),
            (true, Some(FinishOutcome::Finished(_))) | (false, None)
        ),
        "{}: {finished:?}",
        case.run
    );
}

#[derive(Debug)]
struct Observed {
    record: Record,
    usage: Option<RunUsage>,
    result: Option<RunResult>,
    events: Vec<SequencedEvent>,
    gaps: Vec<EventGap>,
}

#[derive(Debug)]
struct Store {
    runs: BTreeMap<&'static str, Observed>,
    totals: ProjectTotals,
}

async fn observe(storage: &SqliteStorage) -> Store {
    let view = storage.read(caller()).await.unwrap();
    let mut runs = BTreeMap::new();
    for case in cases() {
        let id = case.run;
        let observed = Observed {
            record: view.get(EntityKind::Run, id).await.unwrap().expect(id),
            usage: view.read_run_usage(id).await.unwrap(),
            result: view.read_run_result(id).await.unwrap(),
            events: view.read_events(id, 0, 10).await.unwrap(),
            gaps: view.read_event_gaps(id).await.unwrap(),
        };
        runs.insert(id, observed);
    }
    Store {
        runs,
        totals: view.read_totals().await.unwrap(),
    }
}

/// Seed, reopen, look, prune, reopen and look again. Returns both looks.
async fn prune_between_reopens() -> (Store, Store) {
    tokio::time::timeout(BOUND, async {
        let root = tempfile::tempdir().unwrap();
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        let data = Arc::new(DataDir::acquire(&root.path().join("data"), &holder).unwrap());

        let storage = open(&data);
        for case in cases() {
            seed(&storage, &case).await;
        }
        storage.close().await.unwrap();
        drop(storage);

        let storage = open(&data);
        let before = observe(&storage).await;
        // Every run holds both its events now, so a run that has none after the
        // prune lost them to it.
        assert_eq!(
            read(&before, |run| run.events.clone()),
            by_run(Case::seeded_events),
            "events before pruning"
        );
        let pruned = storage
            .prune_retained_run_events(caller(), Some(SUCCESS_DAYS), Some(FAILED_DAYS))
            .await
            .unwrap();
        // Without this, a prune that did nothing would leave usage "surviving".
        assert_eq!(pruned, (5, 10), "(runs, events)");
        storage.close().await.unwrap();
        drop(storage);

        let storage = open(&data);
        let after = observe(&storage).await;
        storage.close().await.unwrap();
        (before, after)
    })
    .await
    .expect("the store did not answer in time")
}

/// One value per run, keyed by run id, so that a failure names the run.
fn by_run<T>(value: impl Fn(&Case) -> T) -> BTreeMap<&'static str, T> {
    cases().iter().map(|case| (case.run, value(case))).collect()
}

fn read<'a, T>(store: &'a Store, field: impl Fn(&'a Observed) -> T) -> BTreeMap<&'static str, T> {
    store
        .runs
        .iter()
        .map(|(run, observed)| (*run, field(observed)))
        .collect()
}

#[tokio::test]
async fn pruning_after_a_reopen_deletes_the_events_of_eligible_finished_runs_only() {
    let (_, after) = prune_between_reopens().await;
    let expected = by_run(|case| match case.events {
        Events::Pruned => Vec::new(),
        Events::Kept => case.seeded_events(),
    });
    assert_eq!(read(&after, |run| run.events.clone()), expected);
}

#[tokio::test]
async fn every_counter_model_and_cli_version_survive_prune_and_reopen_by_run() {
    let (_, after) = prune_between_reopens().await;
    // `Some(0)` and `None` differ: unknown must not come back as zero.
    let expected = by_run(|case| Some(case.usage()));
    assert_eq!(read(&after, |run| run.usage.clone()), expected);
}

#[tokio::test]
async fn results_of_finished_runs_survive_prune_and_reopen() {
    let (_, after) = prune_between_reopens().await;
    assert_eq!(read(&after, |run| run.result.clone()), by_run(Case::result));
}

#[tokio::test]
async fn run_records_keep_their_outcome_unchanged_across_prune_and_reopen() {
    let (before, after) = prune_between_reopens().await;
    assert_eq!(
        read(&after, |run| &run.record),
        read(&before, |run| &run.record)
    );
    let statuses = read(&after, |run| match &run.record.entity {
        Entity::Run(run) => run.status,
        other => panic!("not a run: {other:?}"),
    });
    assert_eq!(statuses, by_run(|case| case.status));
}

#[tokio::test]
async fn event_gaps_survive_prune_and_reopen() {
    let (_, after) = prune_between_reopens().await;
    assert_eq!(read(&after, |run| run.gaps.clone()), by_run(|_| vec![GAP]));
}

#[tokio::test]
async fn project_token_totals_are_unchanged_by_prune_and_reopen() {
    let (_, after) = prune_between_reopens().await;
    // The sums of the eight finished runs of `cases`.
    let expected = ProjectTotals {
        runs: 8,
        tokens_input: Some(164),
        tokens_output: Some(256),
        tokens_reasoning: Some(349),
        tokens_cache_read: Some(142),
        tokens_cache_write: Some(590),
        ..Default::default()
    };
    assert_eq!(after.totals, expected);
}
