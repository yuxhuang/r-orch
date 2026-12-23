use super::*;
use crate::orchestrator::lifecycle_v2::assembly::recovery_fixture::{
    self, ConnectionRole, OfflineDatabase, SqliteStorage, Synchronous, open_connection,
};
use orch_core::{
    process::{HeldChild, HeldSpawn, SpawnReservation},
    store::{Principal, intents::Intent, leases::ClaimedRunOutcome},
    test_support::{clock::FixedClock, make_agent, make_run, make_task},
};
use orch_domain::{RunStatus, TaskStatus};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

const PID: u32 = 1234;
const START: &str = "synthetic-start";

fn caller() -> Caller {
    Caller {
        project: "synthetic".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

struct Script {
    answers: Mutex<VecDeque<orch_core::Result<IdentifiedStop>>>,
    calls: Mutex<Vec<ProcessIdentity>>,
}

impl Script {
    fn new(answers: impl IntoIterator<Item = orch_core::Result<IdentifiedStop>>) -> Self {
        Self {
            answers: Mutex::new(answers.into_iter().collect()),
            calls: Mutex::default(),
        }
    }

    fn assert_calls(&self, count: usize) {
        assert!(self.answers.lock().unwrap().is_empty());
        assert_eq!(
            *self.calls.lock().unwrap(),
            vec![
                ProcessIdentity {
                    pid: PID,
                    start: ProcessStart::from_recorded(START).unwrap()
                };
                count
            ]
        );
    }
}

#[async_trait::async_trait]
impl HeldProcessManager for Script {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("process.stop replay must never launch")
    }

    fn observe(&self, _: u32) -> orch_core::Result<Option<ProcessStart>> {
        panic!("process.stop replay must use the identity-aware stop")
    }

    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        assert_eq!(grace, STOP_GRACE);
        self.calls.lock().unwrap().push(identity.clone());
        self.answers
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected stop")
    }
}

async fn seed(
    store: &dyn Storage,
    name: &'static str,
    pid: Option<u32>,
    start: Option<&'static str>,
) -> (Intent, Intent) {
    store
        .transaction(caller(), Lane::Entities, move |u| {
            let mut task = make_task();
            task.id = format!("tsk_{name}");
            task.status = TaskStatus::InProgress;
            let mut agent = make_agent();
            agent.id = format!("agt_{name}");
            task.assignee = Some(agent.id.clone());
            let mut run = make_run();
            run.id = format!("run_{name}");
            run.task_id = task.id.clone();
            run.agent_id = agent.id.clone();
            run.status = RunStatus::Running;
            run.pid = pid;
            run.process_start = start.map(str::to_owned);
            u.create(Entity::Task(Box::new(task)))?;
            u.create(Entity::Agent(Box::new(agent)))?;
            let ClaimedRunOutcome::Granted { lease, record } =
                u.allocate_claimed_run(run.clone(), 0)?
            else {
                panic!("fixture lease refused")
            };
            let launch = u.add_intent(
                &IntentPayload::ProcessStart {
                    run: run.id.clone(),
                },
                0,
            )?;
            let stop = u.add_intent(
                &IntentPayload::ProcessStop {
                    run: run.id.clone(),
                },
                1,
            )?;
            run.status = RunStatus::Cancelled;
            u.update(Entity::Run(Box::new(run)), record.revision)?;
            u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok((launch, stop))
        })
        .await
        .unwrap()
}

async fn sqlite() -> (
    tempfile::TempDir,
    Arc<SqliteStorage>,
    recovery_fixture::CommitControl,
) {
    let root = tempfile::tempdir().unwrap();
    let data = recovery_fixture::data(&root.path().join("data"));
    let (store, control) = recovery_fixture::sqlite(&data);
    (root, store, control)
}

async fn reopen(store: &SqliteStorage) -> SqliteStorage {
    OfflineDatabase::close(store.clone())
        .await
        .unwrap()
        .reopen(Default::default())
        .unwrap()
        .0
}

async fn read(store: &dyn Storage, id: u64) -> Intent {
    store
        .read(caller())
        .await
        .unwrap()
        .read_intent(id)
        .await
        .unwrap()
        .unwrap()
}

async fn replay(
    store: &dyn Storage,
    script: &Script,
    time: i64,
    after: u64,
    limit: usize,
) -> ReplayPage {
    replay_page(
        store,
        &caller(),
        script,
        &FixedClock::at(time),
        after,
        limit,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn confirmed_outcomes_finish_once_across_sqlite_restarts() {
    let (_root, store, _) = sqlite().await;
    let (launch, gone) = seed(store.as_ref(), "gone", Some(PID), Some(START)).await;
    let (_, reused) = seed(store.as_ref(), "reused", Some(PID), Some(START)).await;
    let (_, stopped) = seed(store.as_ref(), "stopped", Some(PID), Some(START)).await;
    assert!(
        store
            .read(caller())
            .await
            .unwrap()
            .read_leases()
            .await
            .unwrap()
            .is_empty()
    );

    let store = reopen(&store).await;
    let script = Script::new([
        Ok(IdentifiedStop::NotRunning),
        Ok(IdentifiedStop::Replaced),
        Ok(IdentifiedStop::Stopped),
    ]);
    assert_eq!(
        replay(&store, &script, 20, 0, 10).await,
        ReplayPage {
            next: None,
            finished: 3,
            retained: 0
        }
    );
    script.assert_calls(3);

    let store = reopen(&store).await;
    let script = Script::new([]);
    assert_eq!(
        replay(&store, &script, 30, 0, 10).await,
        ReplayPage::default()
    );
    script.assert_calls(0);
    for intent in [gone, reused, stopped] {
        assert_eq!(
            read(&store, intent.id).await,
            Intent {
                done_at: Some(20),
                ..intent
            }
        );
    }
    assert_eq!(read(&store, launch.id).await, launch);
    store.close().await.unwrap();
}

#[tokio::test]
async fn refused_and_uncertain_stops_leave_later_pages_free_to_progress() {
    let (_root, store, _) = sqlite().await;
    let (launch, first) = seed(store.as_ref(), "first", Some(PID), Some(START)).await;
    let (_, later) = seed(store.as_ref(), "later", Some(PID), Some(START)).await;
    let others = store
        .transaction(caller(), Lane::Entities, |u| {
            Ok([
                u.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: "tsk_first".into(),
                    },
                    1,
                )?,
                u.add_intent(
                    &IntentPayload::BlobDelete {
                        hash: "a".repeat(64),
                    },
                    1,
                )?,
            ])
        })
        .await
        .unwrap();
    let script = Script::new([
        Err(orch_core::Error::other(
            "cannot safely stop an unowned process",
        )),
        Ok(IdentifiedStop::NotRunning),
        Err(orch_core::Error::other("transient observation failure")),
        Err(orch_core::Error::other(
            "stop requested but exit unconfirmed",
        )),
        Err(orch_core::Error::other(
            "cannot safely stop an unowned process",
        )),
        Ok(IdentifiedStop::NotRunning),
    ]);
    let page = replay(store.as_ref(), &script, 10, 0, 2).await;
    assert_eq!(
        page,
        ReplayPage {
            next: Some(first.id),
            finished: 0,
            retained: 1
        }
    );
    let page = replay(store.as_ref(), &script, 10, page.next.unwrap(), 2).await;
    assert_eq!(
        page,
        ReplayPage {
            next: Some(later.id),
            finished: 1,
            retained: 0
        }
    );
    let page = replay(store.as_ref(), &script, 10, page.next.unwrap(), 2).await;
    assert_eq!(
        page,
        ReplayPage {
            next: Some(others[1].id),
            finished: 0,
            retained: 0
        }
    );
    assert_eq!(
        replay(store.as_ref(), &script, 10, page.next.unwrap(), 2).await,
        ReplayPage::default()
    );
    assert_eq!(read(store.as_ref(), later.id).await.done_at, Some(10));
    for time in [11, 12, 13] {
        assert_eq!(
            replay(store.as_ref(), &script, time, 0, 10).await.retained,
            1
        );
        assert_eq!(read(store.as_ref(), first.id).await, first);
    }
    assert_eq!(replay(store.as_ref(), &script, 14, 0, 10).await.finished, 1);
    assert_eq!(read(store.as_ref(), first.id).await.done_at, Some(14));
    for untouched in [launch, others[0].clone(), others[1].clone()] {
        assert_eq!(read(store.as_ref(), untouched.id).await, untouched);
    }
    script.assert_calls(6);
    store.close().await.unwrap();
}

#[tokio::test]
async fn completion_rollback_replays_the_effect_after_reopen() {
    let (_root, store, fault) = sqlite().await;
    let (_, stop) = seed(store.as_ref(), "rollback", Some(PID), Some(START)).await;
    recovery_fixture::roll_back_next_commit(&fault);
    let script = Script::new([Ok(IdentifiedStop::Stopped)]);
    assert_eq!(replay(store.as_ref(), &script, 10, 0, 10).await.retained, 1);
    assert_eq!(read(store.as_ref(), stop.id).await, stop);
    script.assert_calls(1);

    let store = reopen(&store).await;
    let script = Script::new([Ok(IdentifiedStop::NotRunning)]);
    assert_eq!(replay(&store, &script, 11, 0, 10).await.finished, 1);
    assert_eq!(read(&store, stop.id).await.done_at, Some(11));
    script.assert_calls(1);
    store.close().await.unwrap();
}

#[tokio::test]
async fn legacy_pid_finishes_but_missing_run_or_invalid_pid_remains_pending() {
    let (_root, store, _) = sqlite().await;
    let (_, legacy) = seed(store.as_ref(), "legacy", Some(PID), None).await;
    let (_, no_pid) = seed(store.as_ref(), "no_pid", None, None).await;
    let (_, zero) = seed(store.as_ref(), "zero", Some(0), Some(START)).await;
    let (_, overflow) = seed(store.as_ref(), "overflow", Some(u32::MAX), Some(START)).await;
    let (_, missing) = seed(store.as_ref(), "missing", Some(PID), Some(START)).await;
    store
        .transaction(caller(), Lane::Entities, |u| {
            let record = u.get(EntityKind::Run, "run_missing")?.unwrap();
            u.delete(EntityKind::Run, "run_missing", record.revision)
        })
        .await
        .unwrap();

    let script = Script::new([]);
    assert_eq!(
        replay(store.as_ref(), &script, 20, 0, 20).await,
        ReplayPage {
            next: None,
            finished: 1,
            retained: 4
        }
    );
    assert_eq!(read(store.as_ref(), legacy.id).await.done_at, Some(20));
    for row in [no_pid, zero, overflow, missing] {
        assert_eq!(read(store.as_ref(), row.id).await, row);
    }
    script.assert_calls(0);
    store.close().await.unwrap();
}

#[tokio::test]
async fn corrupt_sqlite_local_projection_cannot_grant_stop_or_completion() {
    for (start, change) in [
        (Some(START), "json_set(local, '$.pid', 4321)"),
        (
            Some(START),
            "json_set(local, '$.process_start', 'synthetic-other')",
        ),
        (Some(START), "json_remove(local, '$.process_start')"),
        (
            None,
            "json_set(local, '$.process_start', 'synthetic-start')",
        ),
        (Some(START), "json_set(local, '$.pid', 'bad')"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let data = recovery_fixture::data(&root.path().join("data"));
        let (store, _) = recovery_fixture::sqlite(&data);
        let (_, before) = seed(store.as_ref(), "before", Some(PID), Some(START)).await;
        let (_, corrupt) = seed(store.as_ref(), "corrupt", Some(PID), start).await;
        let (_, after) = seed(store.as_ref(), "after", Some(PID), Some(START)).await;
        store.close().await.unwrap();
        drop(store);
        {
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            assert_eq!(
                conn.execute(
                    &format!("UPDATE runs SET local={change} WHERE project_id='synthetic' AND id='run_corrupt'"),
                    [],
                ).unwrap(),
                1
            );
        }
        let (store, _) = recovery_fixture::sqlite(&data);
        let script = Script::new([
            Ok(IdentifiedStop::NotRunning),
            Ok(IdentifiedStop::NotRunning),
        ]);
        assert_eq!(
            replay(store.as_ref(), &script, 20, 0, 10).await,
            ReplayPage {
                next: None,
                finished: 1,
                retained: 2
            }
        );
        assert_eq!(read(store.as_ref(), before.id).await.done_at, Some(20));
        assert_eq!(read(store.as_ref(), corrupt.id).await, corrupt);
        // R140 latches the SQLite writer on projection corruption. Replay
        // reaches the later valid row, but its completion cannot be committed.
        assert_eq!(read(store.as_ref(), after.id).await, after);
        script.assert_calls(2);
        store.close().await.unwrap();
    }
}
