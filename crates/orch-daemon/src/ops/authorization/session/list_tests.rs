//! Inactive list replies through the session entry on both stores.

use std::sync::{Arc, Mutex};

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::leases::Lease;
use orch_core::store::{
    self, Caller, CommitEvidence, Entity, Lane, ReadSnapshot, Storage, StorageExt, WriteWork,
};
use orch_domain::{Run, RunStatus, Task, Team, TeamConfig, TeamStatus};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::page::{Cursor, Page, Positioned};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;
use serde_json::{Value, json};

use super::{
    Authenticated, Served, TeamListStorage, read_run_list, read_task_list, read_team_list,
};
use crate::ops::OpContext;
use crate::ops::authorization::tests::{
    PROJECT, Untouched, assert_refused, owner, session, storages, task, worker,
};
use crate::ops::read_reply::ReadReply;

/// 2026-01-10T00:00:00.000Z, well away from the system clock.
const NOW: i64 = 1_768_003_200_000;

/// Records the caller of every snapshot; a list writes nothing.
struct Reads<'a> {
    inner: &'a dyn Storage,
    opened: Mutex<Vec<Caller>>,
}

impl<'a> Reads<'a> {
    fn new(inner: &'a dyn Storage) -> Self {
        Self {
            inner,
            opened: Mutex::default(),
        }
    }

    fn take(&self) -> Vec<Caller> {
        std::mem::take(&mut self.opened.lock().unwrap())
    }
}

#[async_trait::async_trait]
impl Storage for Reads<'_> {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.opened.lock().unwrap().push(caller.clone());
        self.inner.read(caller).await
    }

    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> store::Result<()> {
        panic!("a list admitted a write");
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        panic!("a list admitted a daemon-owned write");
    }
}

fn cli() -> OpContext {
    session(CallerKind::Cli, SessionMode::Normal)
}

fn record(connection: &OpContext, caller: Caller, lease: Option<Lease>) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller,
        lease,
    }
}

fn served(now_ms: i64, lease: Option<&Lease>) -> Served<'_> {
    Served {
        project: PROJECT,
        lease,
        now_ms,
    }
}

/// A page by the sort `id`, with `filter` as the operation's own arguments.
fn list(
    op: &str,
    filter: Value,
    cursor: Option<&Cursor>,
    limit: usize,
    with_count: bool,
) -> RequestFrame3 {
    let mut args = filter;
    args["limit"] = json!(limit);
    args["sort"] = json!("id");
    args["with_count"] = json!(with_count);
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    RequestFrame3::parse(&json!({"id": 9, "req": {"op": op, "args": args}}).to_string()).unwrap()
}

/// The page of a reply that is one frame within the bound.
fn page<T: serde::de::DeserializeOwned>(reply: &ReadReply, commit_seq: u64) -> Page<Versioned<T>> {
    let mut lines = reply.lines();
    let line = lines.next().unwrap();
    assert!(line.len() <= MAX_FRAME_BYTES + 1);
    assert!(lines.next().is_none(), "a shortened page fits one frame");
    let mut frame: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(frame["id"], 9);
    assert_eq!(frame["commit_seq"], commit_seq);
    serde_json::from_value(frame["ok"].take()).unwrap()
}

fn stored_task(id: &str, goal: &str, status: &str, description: &str) -> Task {
    let time = iso_from_epoch_ms(NOW);
    serde_json::from_value(json!({
        "id": id, "title": id, "description": description, "status": status,
        "goalId": goal, "priority": 2, "created_at": time, "updated_at": time,
        "attempts": 0, "max_attempts": 1,
    }))
    .unwrap()
}

fn task_entity(task: Task) -> Entity {
    Entity::Task(Box::new(task))
}

/// `finished` is an offset from [`NOW`]; `None` is a run that is still going.
fn stored_run(id: &str, task: &str, agent: &str, finished: Option<i64>) -> Run {
    Run {
        id: id.into(),
        task_id: task.into(),
        agent_id: agent.into(),
        attempt: 1,
        status: RunStatus::Preparing,
        started_at: iso_from_epoch_ms(NOW - 7_200_000),
        finished_at: finished.map(|offset| iso_from_epoch_ms(NOW + offset)),
        workspace_path: "workspace".into(),
        prompt: "synthetic".into(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    }
}

#[tokio::test]
async fn task_list_shortened_walk_keeps_the_filter_order_positions_and_revisions() {
    let root = tempfile::tempdir().unwrap();
    let served = served(NOW, None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = record(&connection, caller.clone(), None);
    // Two of these rows do not fit one frame.
    let wide = "é".repeat(300_000);
    let kept = ["tsk_a", "tsk_b", "tsk_c"].map(|id| stored_task(id, "goal_a", "todo", &wide));

    for storage in storages(&root) {
        let [a, b, c] = kept.clone();
        // The order of the ids is neither that of the writes nor of the positions.
        let positions = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let c = unit.create(task_entity(c))?;
                unit.create(task_entity(stored_task(
                    "tsk_aa", "goal_b", "todo", "other",
                )))?;
                unit.create(task_entity(stored_task(
                    "tsk_bb", "goal_a", "done", "other",
                )))?;
                let b = unit.create(task_entity(b))?;
                let first = stored_task("tsk_a", "goal_a", "todo", "before update");
                let first = unit.create(task_entity(first))?;
                let a = unit.update(task_entity(a), first.revision)?;
                Ok([a.position, b.position, c.position])
            })
            .await
            .unwrap();
        let port = Reads::new(storage.as_ref());

        let mut cursor = None;
        for (index, revision) in [2, 1, 1].into_iter().enumerate() {
            let with_count = index != 1;
            let commit_seq = 10 + index as u64;
            let filter = json!({"status": "todo", "goal_id": "goal_a"});
            let request = list("task.list", filter, cursor.as_ref(), 100, with_count);
            let reply = read_task_list(
                &served,
                &connection,
                Some(&record),
                &port,
                &request,
                commit_seq,
            )
            .await
            .unwrap();
            assert_eq!(port.take(), std::slice::from_ref(&caller));

            let found: Page<Versioned<Positioned<Task>>> = page(&reply, commit_seq);
            assert_eq!(found.total, with_count.then_some(3));
            assert_eq!(found.items.len(), 1);
            let row = &found.items[0];
            assert_eq!(row.entity.entity, kept[index]);
            assert_eq!(row.entity.position.unwrap().get(), positions[index]);
            assert_eq!(row.revision.get(), revision);
            cursor = found.next_cursor;
            assert_eq!(cursor.is_some(), index < 2);
        }
    }
}

/// The interval is judged at the served time of the first page, and the cursor
/// carries that instant: a later served time moves only a new walk.
#[tokio::test]
async fn run_list_walk_keeps_the_served_cutoff_of_its_first_page() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    let caller = owner(PROJECT);
    let record = record(&connection, caller.clone(), None);
    let first_served = served(NOW, None);
    let later = served(NOW + 10_000, None);
    let kept = [
        stored_run("run_1", "tsk_1", "agt_1", Some(-500)),
        stored_run("run_2", "tsk_1", "agt_1", Some(-999)),
        stored_run("run_3", "tsk_1", "agt_1", None),
    ];

    for storage in storages(&root) {
        let rows = kept.clone();
        storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let [one, two, three] = rows;
                for run in [
                    three,
                    stored_run("run_0", "tsk_1", "agt_1", Some(-3_600_000)),
                    stored_run("run_4", "tsk_2", "agt_1", Some(-500)),
                    two,
                    stored_run("run_5", "tsk_1", "agt_2", Some(-500)),
                    one,
                ] {
                    unit.create(Entity::Run(Box::new(run)))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let port = Reads::new(storage.as_ref());
        let filter = json!({"task_id": "tsk_1", "agent_id": "agt_1", "since_ms": 1_000});

        let mut cursor = None;
        for (index, expected) in kept.iter().enumerate() {
            let served = if index == 0 { &first_served } else { &later };
            let commit_seq = 20 + index as u64;
            let request = list("run.list", filter.clone(), cursor.as_ref(), 1, true);
            let reply = read_run_list(
                served,
                &connection,
                Some(&record),
                &port,
                &request,
                commit_seq,
            )
            .await
            .unwrap();
            assert_eq!(port.take(), std::slice::from_ref(&caller));

            let found: Page<Versioned<Value>> = page(&reply, commit_seq);
            assert_eq!(found.total, Some(3));
            assert_eq!(found.items.len(), 1);
            // The whole stored run and no position: run rows are not positioned.
            assert_eq!(
                found.items[0].entity,
                serde_json::to_value(expected).unwrap()
            );
            assert_eq!(found.items[0].revision.get(), 1);
            cursor = found.next_cursor;
            assert_eq!(cursor.is_some(), index < 2);
        }

        let request = list("run.list", filter, None, 10, true);
        let reply = read_run_list(&later, &connection, Some(&record), &port, &request, 30)
            .await
            .unwrap();
        let found: Page<Versioned<Run>> = page(&reply, 30);
        let ids: Vec<_> = found
            .items
            .iter()
            .map(|row| row.entity.id.as_str())
            .collect();
        assert_eq!((ids, found.total), (vec!["run_3"], Some(1)));
    }
}

/// A cursor carries no authority: each page is admitted by itself, before the
/// store is opened.
#[tokio::test]
async fn task_and_run_lists_admit_the_principal_on_every_page() {
    let root = tempfile::tempdir().unwrap();
    let current = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let held = served(NOW, Some(&current));
    let expired = served(current.expires_at + 1, Some(&current));
    let connection = cli();
    let caller = owner(PROJECT);
    let owners = record(&connection, caller.clone(), None);
    let foreign_connection = record(&cli(), caller.clone(), None);
    let wrong_project = record(&connection, owner("other"), None);
    let a_worker = record(&connection, worker(), Some(current.clone()));
    let unleased_task = record(&connection, task(), None);
    let superseded = Lease {
        epoch: 2,
        ..current.clone()
    };
    let stale_task = record(&connection, task(), Some(superseded));
    let leased_task = record(&connection, task(), Some(current.clone()));

    for storage in storages(&root) {
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                for id in ["tsk_1", "tsk_2"] {
                    unit.create(task_entity(stored_task(id, "goal_a", "todo", "")))?;
                }
                for id in ["run_1", "run_2"] {
                    let run = stored_run(id, "tsk_1", "agt_1", None);
                    unit.create(Entity::Run(Box::new(run)))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let port = Reads::new(storage.as_ref());

        for (op, second_id) in [("task.list", "tsk_2"), ("run.list", "run_2")] {
            // Both entries behind one call, so that the cases below are written once.
            let read = async |served: &Served<'_>,
                              binding: Option<&Authenticated>,
                              storage: &dyn Storage,
                              request: &RequestFrame3| {
                if op == "task.list" {
                    read_task_list(served, &connection, binding, storage, request, 40).await
                } else {
                    read_run_list(served, &connection, binding, storage, request, 40).await
                }
            };
            let first = list(op, json!({}), None, 1, false);
            let reply = read(&held, Some(&owners), &port, &first).await.unwrap();
            let cursor = page::<Value>(&reply, 40).next_cursor.unwrap();
            assert_eq!(port.take(), std::slice::from_ref(&caller), "{op}");
            let next = list(op, json!({}), Some(&cursor), 1, false);

            for (served, binding) in [
                (&held, None),
                (&held, Some(&foreign_connection)),
                (&held, Some(&wrong_project)),
                (&held, Some(&a_worker)),
                (&held, Some(&unleased_task)),
                (&held, Some(&stale_task)),
                (&expired, Some(&leased_task)),
            ] {
                for request in [&first, &next] {
                    assert_refused(read(served, binding, &Untouched, request).await);
                }
            }

            let reply = read(&held, Some(&leased_task), &port, &next).await.unwrap();
            let found: Page<Versioned<Value>> = page(&reply, 40);
            assert_eq!(found.items[0].entity["id"], second_id, "{op}");
            assert_eq!(port.take(), [task()], "{op}");
        }
    }
}

/// Each entry serves its own operation alone.
#[tokio::test]
async fn a_task_or_run_list_entry_refuses_another_operation() {
    let served = served(NOW, None);
    let connection = cli();
    let record = record(&connection, owner(PROJECT), None);
    let tasks = list("task.list", json!({}), None, 1, false);
    let runs = list("run.list", json!({}), None, 1, false);

    for error in [
        read_task_list(&served, &connection, Some(&record), &Untouched, &runs, 0)
            .await
            .unwrap_err(),
        read_run_list(&served, &connection, Some(&record), &Untouched, &tasks, 0)
            .await
            .unwrap_err(),
    ] {
        assert_eq!(error.code, ErrorCode::InvalidArguments);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
}

#[tokio::test]
async fn team_list_reauthorizes_each_bounded_page_on_both_stores() {
    let root = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &root.path().join("sqlite"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    let sqlite = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let files = FileStorage::new(root.path().join("files"));
    let connection = cli();
    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW,
    };
    let held = served(NOW, Some(&lease));
    let expired = served(NOW + 1, Some(&lease));
    let caller = owner(PROJECT);
    let owner_record = record(&connection, caller.clone(), None);
    let task_record = record(&connection, task(), Some(lease.clone()));
    let worker_record = record(&connection, worker(), Some(lease.clone()));
    let wrong_connection = record(&cli(), caller.clone(), None);
    let teams = ["tm_a", "tm_b"].map(|id| Team {
        id: id.into(),
        name: id.into(),
        // Either row fits, but the two together exceed the frame bound.
        description: Some("é".repeat(300_000)),
        status: TeamStatus::Active,
        members: vec![],
        task_pool: vec![],
        lead_agent_id: "agt_1".into(),
        created_at: iso_from_epoch_ms(NOW),
        updated_at: iso_from_epoch_ms(NOW),
        config: TeamConfig::default(),
    });

    for (port, storage, charged) in [
        (&files as &dyn Storage, TeamListStorage::File(&files), false),
        (
            &sqlite as &dyn Storage,
            TeamListStorage::Sqlite(&sqlite),
            true,
        ),
    ] {
        let [a, b] = teams.clone();
        port.transaction(caller.clone(), Lane::Entities, move |unit| {
            unit.create(Entity::Team(Box::new(b)))?;
            let mut initial = a.clone();
            initial.description = None;
            let initial = unit.create(Entity::Team(Box::new(initial)))?;
            unit.update(Entity::Team(Box::new(a)), initial.revision)?;
            Ok(())
        })
        .await
        .unwrap();

        let first = list("team.list", json!({}), None, 2, true);
        let error = read_team_list(
            &held,
            &connection,
            Some(&owner_record),
            storage,
            &list("task.list", json!({}), None, 2, true),
            70,
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::InvalidArguments, Execution::NotExecuted)
        );

        let reply = read_team_list(&held, &connection, Some(&owner_record), storage, &first, 71)
            .await
            .unwrap();
        assert_eq!(reply.charge().is_some(), charged);
        let found: Page<Versioned<Value>> = page(&reply, 71);
        assert_eq!(found.total, Some(2));
        assert_eq!(found.items.len(), 1);
        assert_eq!(
            found.items[0].entity,
            serde_json::to_value(&teams[0]).unwrap()
        );
        assert_eq!(found.items[0].revision.get(), 2);
        drop(reply);

        let cursor = found.next_cursor.unwrap();
        let next = list("team.list", json!({}), Some(&cursor), 2, false);
        for (facts, binding) in [
            (&held, None),
            (&held, Some(&wrong_connection)),
            (&held, Some(&worker_record)),
            (&expired, Some(&task_record)),
        ] {
            assert_refused(read_team_list(facts, &connection, binding, storage, &next, 72).await);
        }

        let reply = read_team_list(&held, &connection, Some(&task_record), storage, &next, 73)
            .await
            .unwrap();
        assert_eq!(reply.charge().is_some(), charged);
        let found: Page<Versioned<Value>> = page(&reply, 73);
        assert_eq!(found.total, None);
        assert!(found.next_cursor.is_none());
        assert_eq!(found.items.len(), 1);
        assert_eq!(
            found.items[0].entity,
            serde_json::to_value(&teams[1]).unwrap()
        );
        assert_eq!(found.items[0].revision.get(), 1);
    }
}
