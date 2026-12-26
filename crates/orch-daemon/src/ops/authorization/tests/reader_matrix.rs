//! The T18 matrix (R52, R53) over the protocol 3 reads of stored data and of the
//! global config: for each one, who is answered, and who is refused before the
//! store is asked. `agent.list` is left out and has its own change. These cases
//! cover who is admitted, not which members a reply holds.
//!
//! The intent reads and `metrics.get` have their cases in the parent module, and
//! the `db.*` bindings and the build-embedded catalogues beside their code.

use orch_domain::GlobalConfig;

use super::super::LeaseState;
use super::super::read_context_reply::read_context_list;
use super::*;
use crate::ops::authored::attachment_reply::attachment_reply;
use crate::ops::event_reply::events_reply;
use crate::ops::get_reply::{get_reply, global_config_reply};
use crate::ops::peripheral_reply::history_reply;
use crate::ops::protocol3::team_list_reply;
use crate::ops::timings_reply::timings_reply;

const SEQ: u64 = 41;

/// The reply function a read goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    Get,
    List,
    History,
    /// `context.list` behind its own session entry.
    ContextList,
    /// The config is the caller's, so no store is asked.
    GlobalConfig,
    // These take the SQLite store itself, not the port.
    Events,
    Timings,
    Attachment,
    TeamList,
}

impl Reader {
    fn takes_sqlite(self) -> bool {
        matches!(
            self,
            Self::Events | Self::Timings | Self::Attachment | Self::TeamList
        )
    }
}

type Read = (Reader, &'static str, &'static str);

const READS: &[Read] = &[
    (Reader::Get, "task.get", r#"{"id":"tsk_1"}"#),
    (Reader::Get, "task.definition.get", r#"{"id":"tsk_1"}"#),
    (Reader::Get, "goal.get", r#"{"id":"goal_1"}"#),
    (Reader::Get, "goal.progress", r#"{"id":"goal_1"}"#),
    (Reader::Get, "agent.get", r#"{"id":"agt_1"}"#),
    (Reader::Get, "agent.definition.get", r#"{"id":"agt_1"}"#),
    (Reader::Get, "team.get", r#"{"id":"tm_1"}"#),
    (Reader::Get, "team.for_agent", r#"{"agent_id":"agt_1"}"#),
    (Reader::Get, "run.get", r#"{"id":"run_1"}"#),
    (Reader::Get, "context.get", r#"{"key":"k"}"#),
    (Reader::Get, "config.get", r#"{"key":"project.name"}"#),
    (Reader::Get, "config.definition.get", "{}"),
    (Reader::Get, "config.prompt_mode.get", "{}"),
    (Reader::List, "task.list", "{}"),
    (Reader::List, "goal.tasks", r#"{"id":"goal_1"}"#),
    (Reader::List, "goal.list", "{}"),
    (Reader::List, "team.list", "{}"),
    (Reader::List, "context.list", "{}"),
    (Reader::List, "run.list", "{}"),
    (Reader::List, "message.list", "{}"),
    (Reader::List, "message.inbox", r#"{"agent_id":"agt_1"}"#),
    (Reader::History, "run.history", "{}"),
    (Reader::ContextList, "context.list", "{}"),
    (Reader::GlobalConfig, "config.global.get", r#"{"key":"k"}"#),
    (Reader::GlobalConfig, "config.global.show", "{}"),
    (Reader::Events, "run.events", r#"{"run_id":"run_1"}"#),
    (
        Reader::Events,
        "run.events_tail",
        r#"{"run_id":"run_1","count":1}"#,
    ),
    (Reader::Timings, "run.timings", "{}"),
    (
        Reader::Attachment,
        "task.attachment.read",
        r#"{"task_id":"tsk_1","filename":"a.txt"}"#,
    ),
    (Reader::TeamList, "team.list", "{}"),
];

fn frame((_, op, args): Read) -> RequestFrame3 {
    RequestFrame3::parse(&format!(
        r#"{{"id":7,"req":{{"op":"{op}","args":{args}}}}}"#
    ))
    .unwrap()
}

/// The reply function behind an authority the caller already has.
async fn answer(
    reader: Reader,
    authority: &Authority<'_>,
    frame: &RequestFrame3,
    port: &dyn Storage,
    sqlite: &SqliteStorage,
) -> Result<(), ErrorBody> {
    match reader {
        Reader::Get => get_reply(port, authority, frame, SEQ).await.map(drop),
        Reader::List => dispatch_list_reply(port, authority, frame, SEQ)
            .await
            .map(drop),
        Reader::History => history_reply(port, authority, frame, SEQ).await.map(drop),
        Reader::ContextList => unreachable!("context.list makes its own authority"),
        Reader::GlobalConfig => {
            global_config_reply(authority, frame, &GlobalConfig::default(), SEQ).map(drop)
        }
        Reader::Events => events_reply(sqlite, authority, frame, SEQ).await.map(drop),
        Reader::Timings => timings_reply(sqlite, authority, frame, SEQ).await.map(drop),
        Reader::Attachment => attachment_reply(sqlite, authority, frame, SEQ)
            .await
            .map(drop),
        Reader::TeamList => team_list_reply(sqlite, authority, frame, SEQ)
            .await
            .map(drop),
    }
}

/// The read as a connection makes it: the session entry, then the reply.
async fn ask(
    read: Read,
    served: &Served<'_>,
    connection: &OpContext,
    record: &Authenticated,
    port: &dyn Storage,
    sqlite: &SqliteStorage,
) -> Result<(), ErrorBody> {
    let frame = &frame(read);
    if read.0 == Reader::ContextList {
        return read_context_list(served, connection, Some(record), port, frame, SEQ)
            .await
            .map(drop);
    }
    enter(
        served,
        connection,
        Some(record),
        Subject::Request(&frame.req),
        |authority| async move { answer(read.0, &authority, frame, port, sqlite).await },
    )?
    .await
}

fn open_sqlite(root: &tempfile::TempDir) -> SqliteStorage {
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
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
}

/// The rows that the reads of one entity need in order to answer.
async fn seed(storage: &dyn Storage) {
    const AT: &str = "2026-01-10T00:00:00.000Z";
    let rows = [
        stored_task("tsk_1"),
        serde_json::from_value(json!({"kind": "goal", "value": {
            "id": "goal_1", "title": "g", "description": "", "status": "active",
            "created_at": AT,
        }}))
        .unwrap(),
        serde_json::from_value(json!({"kind": "agent", "value": {
            "id": "agt_1", "name": "agt_1", "adapter": "shell", "role": "r", "config": {},
            "status": "idle",
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0},
        }}))
        .unwrap(),
        serde_json::from_value(json!({"kind": "team", "value": {
            "id": "tm_1", "name": "tm_1", "status": "active", "members": [], "task_pool": [],
            "lead_agent_id": "agt_1", "created_at": AT, "updated_at": AT,
            "config": {"auto_claim": false},
        }}))
        .unwrap(),
    ];
    for row in rows {
        storage
            .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                unit.create(row).map(|_| ())
            })
            .await
            .unwrap();
    }
}

/// The task principal whose token is that of `lease`.
fn task_of(lease: &Lease) -> Caller {
    Caller {
        principal: Principal::Task {
            identity: "task".into(),
            task: lease.task.clone(),
            run: lease.run.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
        },
        project: PROJECT.into(),
    }
}

/// The two that the matrix admits to a read: the owner, and a task at the very
/// deadline of the lease it holds.
fn admitted(lease: &Lease) -> [(Caller, Option<Lease>); 2] {
    [
        (owner(PROJECT), None),
        (task_of(lease), Some(lease.clone())),
    ]
}

#[tokio::test]
async fn the_owner_and_the_lease_holding_task_are_answered_from_one_snapshot_each() {
    let root = tempfile::tempdir().unwrap();
    let sqlite = open_sqlite(&root);
    let files = FileStorage::new(root.path().join("files"));
    let connection = cli();

    for (store, storage) in [
        ("file", &files as &dyn Storage),
        ("sqlite", &sqlite as &dyn Storage),
    ] {
        seed(storage).await;
        let lease = claim(storage, "run_1", NOW).await;
        let at_deadline = Served {
            now_ms: lease.expires_at,
            ..served(Some(&lease))
        };
        let port = Counted::new(storage);
        for (caller, bound) in admitted(&lease) {
            let record = authenticated(&connection, caller.clone(), bound);
            for &read in READS.iter().filter(|read| !read.0.takes_sqlite()) {
                let what = format!("{store}, {}, {:?}", read.1, caller.principal);
                ask(read, &at_deadline, &connection, &record, &port, &sqlite)
                    .await
                    .unwrap_or_else(|error| panic!("{what}: {error:?}"));
                let snapshots = match read.0 {
                    Reader::GlobalConfig => vec![],
                    _ => vec![caller.clone()],
                };
                assert_eq!(port.opens(), (snapshots, vec![]), "{what}");
            }
        }
    }
}

#[tokio::test]
async fn the_owner_and_the_lease_holding_task_are_answered_by_the_sqlite_only_reads() {
    let root = tempfile::tempdir().unwrap();
    let sqlite = open_sqlite(&root);
    seed(&sqlite).await;
    let lease = claim(&sqlite, "run_1", NOW).await;
    let at_deadline = Served {
        now_ms: lease.expires_at,
        ..served(Some(&lease))
    };
    let connection = cli();

    for (caller, bound) in admitted(&lease) {
        let record = authenticated(&connection, caller.clone(), bound);
        for &read in READS.iter().filter(|read| read.0.takes_sqlite()) {
            let what = format!("{}, {:?}", read.1, caller.principal);
            let result = ask(
                read,
                &at_deadline,
                &connection,
                &record,
                &Untouched,
                &sqlite,
            )
            .await;
            match read.0 {
                // The store found the task and no such attachment.
                Reader::Attachment => {
                    assert_eq!(result.unwrap_err().code, ErrorCode::NotFound, "{what}");
                }
                _ => result.unwrap_or_else(|error| panic!("{what}: {error:?}")),
            }
        }
    }
}

/// A connection and the daemon's facts for one call that no read may answer.
struct Refusal {
    what: &'static str,
    caller: Caller,
    bound: Option<Lease>,
    project: &'static str,
    current: Option<Lease>,
    now_ms: i64,
}

fn refusals(held: &Lease) -> Vec<Refusal> {
    let changed = |change: fn(&mut Lease)| {
        let mut lease = held.clone();
        change(&mut lease);
        lease
    };
    let newer = changed(|lease| lease.epoch += 1);
    // A task on its own held lease, from which each case departs in one fact.
    let holder = |what| Refusal {
        what,
        caller: task_of(held),
        bound: Some(held.clone()),
        project: PROJECT,
        current: Some(held.clone()),
        now_ms: NOW,
    };
    vec![
        Refusal {
            caller: worker(),
            ..holder("a worker that holds the lease")
        },
        Refusal {
            caller: owner("other"),
            bound: None,
            ..holder("an owner of another project")
        },
        Refusal {
            caller: owner(PROJECT),
            bound: None,
            project: "other",
            ..holder("an owner, and a daemon that serves another project")
        },
        Refusal {
            caller: Caller {
                project: "other".into(),
                ..task_of(held)
            },
            ..holder("a task of another project")
        },
        Refusal {
            now_ms: held.expires_at + 1,
            ..holder("a task one past its deadline")
        },
        Refusal {
            current: None,
            ..holder("a task whose lease was released")
        },
        Refusal {
            current: Some(newer.clone()),
            ..holder("a task whose lease has a newer epoch")
        },
        Refusal {
            current: Some(changed(|lease| lease.lineage = "restored".into())),
            ..holder("a task whose lease has another lineage")
        },
        Refusal {
            bound: None,
            ..holder("a task on a connection bound to no lease")
        },
        Refusal {
            bound: Some(newer.clone()),
            current: Some(newer.clone()),
            ..holder("a task whose own token is older than its connection's lease")
        },
        Refusal {
            caller: owner(PROJECT),
            current: Some(newer),
            ..holder("an owner bound to a superseded lease")
        },
    ]
}

/// A store that fails whatever asks it, so that a read which reaches it cannot
/// pass for one that was refused.
async fn closed_sqlite(root: &tempfile::TempDir) -> SqliteStorage {
    let sqlite = open_sqlite(root);
    sqlite.close().await.unwrap();
    sqlite
}

#[track_caller]
fn assert_not_permitted(result: Result<(), ErrorBody>, what: &str, op: &str) {
    let error = result.expect_err(&format!("{what}: {op} was answered"));
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::NotPermitted, Execution::NotExecuted),
        "{what}: {op}"
    );
}

#[tokio::test]
async fn a_refused_session_is_answered_by_no_read_and_no_store_is_asked() {
    let root = tempfile::tempdir().unwrap();
    let closed = closed_sqlite(&root).await;
    let connection = cli();

    // The control: an admitted call does reach the closed store, and fails there.
    let record = authenticated(&connection, owner(PROJECT), None);
    for &read in READS.iter().filter(|read| read.0.takes_sqlite()) {
        let error = ask(
            read,
            &served(None),
            &connection,
            &record,
            &Untouched,
            &closed,
        )
        .await
        .unwrap_err();
        assert_ne!(error.code, ErrorCode::NotPermitted, "{}", read.1);
    }

    for case in refusals(&held_lease()) {
        let facts = Served {
            project: case.project,
            lease: case.current.as_ref(),
            now_ms: case.now_ms,
        };
        let record = authenticated(&connection, case.caller, case.bound);
        for &read in READS {
            // Printed for the case that fails.
            println!("{}: {}", case.what, read.1);
            let result = ask(read, &facts, &connection, &record, &Untouched, &closed).await;
            assert_not_permitted(result, case.what, read.1);
        }
    }
}

/// Each reply function asks the matrix itself, so it refuses an authority that
/// did not come through the session entry.
#[tokio::test]
async fn a_forbidden_authority_handed_to_a_reply_function_reaches_no_store() {
    let root = tempfile::tempdir().unwrap();
    let closed = closed_sqlite(&root).await;
    let connection = cli();
    let held = held_lease();
    let newer = Lease {
        epoch: held.epoch + 1,
        ..held.clone()
    };
    fn presenting<'a>(current: &'a Lease, presented: &'a Lease) -> Option<LeaseState<'a>> {
        Some(LeaseState {
            current,
            lineage: &presented.lineage,
            epoch: presented.epoch,
            held_by_caller: true,
        })
    }
    let cases = [
        ("a worker", worker(), PROJECT, presenting(&held, &held)),
        ("another project's owner", owner("other"), PROJECT, None),
        ("another served project", owner(PROJECT), "other", None),
        ("a task with no lease", task_of(&held), PROJECT, None),
        (
            "a task presenting an older epoch",
            task_of(&held),
            PROJECT,
            presenting(&newer, &held),
        ),
        (
            "a task with an older token",
            task_of(&held),
            PROJECT,
            presenting(&newer, &newer),
        ),
        (
            "a task that does not hold the lease",
            task_of(&held),
            PROJECT,
            presenting(&held, &held).map(|lease| LeaseState {
                held_by_caller: false,
                ..lease
            }),
        ),
        (
            "an owner presenting an older epoch",
            owner(PROJECT),
            PROJECT,
            presenting(&newer, &held),
        ),
    ];

    for (what, caller, project, lease) in &cases {
        let authority = Authority {
            project,
            lease: *lease,
            ..authority(caller, &connection)
        };
        for &read in READS.iter().filter(|read| read.0 != Reader::ContextList) {
            // Printed for the case that fails.
            println!("{what}: {}", read.1);
            let result = answer(read.0, &authority, &frame(read), &Untouched, &closed).await;
            assert_not_permitted(result, what, read.1);
        }
    }
}

fn context_page(cursor: Option<&Cursor>) -> RequestFrame3 {
    let mut args = json!({"limit": 1, "sort": "id"});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    RequestFrame3::parse(&json!({"id": 7, "req": {"op": "context.list", "args": args}}).to_string())
        .unwrap()
}

fn one_context_row(reply: ReadReply, key: &str) -> Option<Cursor> {
    let mut lines = reply.lines();
    let mut frame: Value = serde_json::from_slice(&lines.next().unwrap()).unwrap();
    assert!(lines.next().is_none(), "small page fits one frame");
    let page: Page<Versioned<Value>> = serde_json::from_value(frame["ok"].take()).unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].entity["key"], key);
    page.next_cursor
}

#[tokio::test]
async fn context_continuation_reauthorizes_the_connection_and_lease_before_storage() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    let next_connection = cli();

    for storage in storages(&root) {
        let storage = storage.as_ref();
        storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                for key in ["second", "first"] {
                    unit.create(Entity::Context(orch_core::storage::ContextEntry {
                        key: key.into(),
                        value: "synthetic".into(),
                        created_at: "2026-01-10T00:00:00.000Z".into(),
                        updated_at: "2026-01-10T00:00:00.000Z".into(),
                        ttl_ms: None,
                        expires_at: None,
                    }))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let lease = claim(storage, "run_1", NOW).await;
        let held = served(Some(&lease));
        let record = authenticated(&connection, task_of(&lease), Some(lease.clone()));
        let port = Counted::new(storage);

        let first = read_context_list(
            &held,
            &connection,
            Some(&record),
            &port,
            &context_page(None),
            SEQ,
        )
        .await
        .unwrap();
        let cursor = one_context_row(first, "first").expect("the first page leaves a row");
        assert_eq!(port.opens(), (vec![record.caller.clone()], vec![]));
        let resume = context_page(Some(&cursor));

        // Change only the connection. The original lease is still held.
        assert_refused(
            read_context_list(
                &held,
                &next_connection,
                Some(&record),
                &Untouched,
                &resume,
                SEQ,
            )
            .await,
        );
        let second = read_context_list(&held, &connection, Some(&record), &port, &resume, SEQ)
            .await
            .unwrap();
        assert!(one_context_row(second, "second").is_none());
        assert_eq!(port.opens(), (vec![record.caller.clone()], vec![]));

        // Replace the lease through storage on both adapters. Keep the original
        // session record and use a time before its deadline.
        let released = lease.clone();
        storage
            .transaction(owner(PROJECT), Lane::Claims, move |unit| {
                unit.release_lease(&released.task, &released.lineage, released.epoch)
            })
            .await
            .unwrap();
        let replacement = claim(storage, "run_2", NOW + 1).await;
        assert!(replacement.epoch > lease.epoch);
        let current = Served {
            now_ms: NOW + 1,
            ..served(Some(&replacement))
        };
        assert!(current.now_ms < lease.expires_at);
        assert_refused(
            read_context_list(
                &current,
                &connection,
                Some(&record),
                &Untouched,
                &resume,
                SEQ,
            )
            .await,
        );

        // The cursor still leads to the same row when the new connection is
        // independently admitted using the current lease.
        let current_record = authenticated(
            &next_connection,
            task_of(&replacement),
            Some(replacement.clone()),
        );
        let second = read_context_list(
            &current,
            &next_connection,
            Some(&current_record),
            &port,
            &resume,
            SEQ,
        )
        .await
        .unwrap();
        assert!(one_context_row(second, "second").is_none());
        assert_eq!(port.opens(), (vec![current_record.caller], vec![]));
    }
}
