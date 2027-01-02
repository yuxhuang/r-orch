//! The R72 records under a concurrent writer and behind the owner check, and
//! the same records on the verifier's pin. They use the reader connection's hook
//! or the hook before the verified facts, so they are inside the storage.
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures::FutureExt as _;
use orch_core::store::{Entity, Lane, Principal, StorageExt};
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

use super::super::tests::without_admission_expiry;
use super::*;
use crate::{
    data_dir::DataDir,
    sqlite::{
        FailureSource, FindingName, RetryCheck, SqliteError, VerifyCheck, VerifyFinding,
        VerifyStop, connection::verify::IntegrityMode, verify,
    },
};

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

async fn task(storage: &SqliteStorage, id: &str) {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    storage
        .transaction(owner(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        })
        .await
        .unwrap();
}

/// One change to each fact the records are read from.
fn change_every_record(path: &std::path::Path) {
    let writer = rusqlite::Connection::open(path).unwrap();
    writer
        .execute_batch(
            "BEGIN;
             INSERT INTO task_labels(project_id,task_id,label) VALUES('p','first','late');
             INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at)
             VALUES('late','local_owner','synthetic',0);
             INSERT INTO daemon_config(key,value,revision)
             VALUES('generation','Ab_-0Ab_-0Ab_-0Ab_-0z',1);
             INSERT INTO maintenance_jobs(project_id,job,lineage,due_at,submission,step,pass_due,at)
             VALUES('p','leases.expire','00000000000000000000000000000000',10001,1,'complete',NULL,1);
             INSERT INTO daemon_config(key,value,revision)
             VALUES('import-complete:v1:p','{\"version\":1,\"project_id\":\"p\",\"project_dir_dev\":1,\"project_dir_ino\":2,\"completed_at\":3,\"legacy_files\":[]}',1);
             COMMIT;",
        )
        .unwrap();
}

#[tokio::test]
async fn a_writer_that_commits_during_the_read_changes_no_part_of_it() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let path = data.database_path();
    let armed = Arc::new(AtomicBool::new(false));
    let once = armed.clone();
    let storage = SqliteStorage::open(
        data.clone(),
        StorageOptions {
            read_connections: 1,
            reader_setup: Some(Box::new(move |connection| {
                let once = once.clone();
                let path = path.clone();
                connection
                    .authorizer(Some(move |ctx: AuthContext<'_>| {
                        // The last query of the database-wide facts: every
                        // record below it is still to be read.
                        if let AuthAction::Pragma {
                            pragma_name: "journal_mode",
                            ..
                        } = ctx.action
                            && once.swap(false, Ordering::SeqCst)
                        {
                            change_every_record(&path);
                        }
                        Authorization::Allow
                    }))
                    .unwrap();
            })),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    task(&storage, "first").await;

    armed.store(true, Ordering::SeqCst);
    let during = storage.database_records(owner()).await.unwrap();
    assert!(!armed.load(Ordering::SeqCst), "the writer never ran");
    let after = storage.database_records(owner()).await.unwrap();

    assert_eq!(during.generation, None);
    assert_eq!(during.lease_expiry, None);
    assert_eq!(during.import, None);
    let count = |rows: &[(&str, u64)], name: &str| {
        rows.iter()
            .find(|(table, _)| *table == name)
            .map(|(_, count)| *count)
    };
    assert_eq!(count(&during.project_rows, "task_labels"), Some(0));
    assert_eq!(count(&during.daemon_rows, "identity_tokens"), Some(0));

    assert!(after.generation.is_some());
    assert!(after.lease_expiry.is_some());
    assert!(after.import.is_some());
    assert_eq!(count(&after.project_rows, "task_labels"), Some(1));
    assert_eq!(count(&after.daemon_rows, "identity_tokens"), Some(1));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_worker_or_task_makes_the_reader_run_no_statement() {
    let (_temp, data) = crate::sqlite::test_data();
    let actions = Arc::new(Mutex::new(0_u64));
    let seen = actions.clone();
    let storage = SqliteStorage::open(
        Arc::new(data),
        StorageOptions {
            read_connections: 1,
            reader_setup: Some(Box::new(move |connection| {
                let seen = seen.clone();
                connection
                    .authorizer(Some(move |_: AuthContext<'_>| {
                        *seen.lock().unwrap() += 1;
                        Authorization::Allow
                    }))
                    .unwrap();
            })),
            ..without_admission_expiry()
        },
    )
    .unwrap();
    for principal in [
        Principal::Worker {
            identity: "synthetic".into(),
        },
        Principal::Task {
            identity: "synthetic".into(),
            task: "t".into(),
            run: "r".into(),
            lineage: "l".into(),
            epoch: 1,
        },
    ] {
        let caller = Caller {
            principal,
            ..owner()
        };
        let error = storage.database_records(caller).await.unwrap_err();
        assert!(matches!(error, StoreError::Unrepresentable), "{error}");
    }
    assert_eq!(*actions.lock().unwrap(), 0);
    // The same hook does see the owner's read.
    storage.database_records(owner()).await.unwrap();
    assert!(*actions.lock().unwrap() > 0);
    storage.close().await.unwrap();
}

fn caller_of(project: &str) -> Caller {
    Caller {
        project: project.into(),
        ..owner()
    }
}

fn options() -> VerifyOptions {
    VerifyOptions {
        quick: false,
        blobs: false,
        deadline: Instant::now() + Duration::from_secs(30),
        rows_per_walk: 1024,
    }
}

async fn create(storage: &SqliteStorage, project: &str, id: &str) -> u64 {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    storage
        .transaction(caller_of(project), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))
        })
        .await
        .unwrap()
        .position
}

async fn verified(storage: &SqliteStorage, project: &str) -> VerifiedStatus {
    storage
        .verified_status(caller_of(project), project, options())
        .await
        .unwrap()
}

fn tasks(facts: &VerifiedFacts) -> u64 {
    match facts {
        VerifiedFacts::Read(records) => records.status.tasks,
        other => panic!("the facts were not read: {other:?}"),
    }
}

fn failure_of(facts: &VerifiedFacts) -> String {
    match facts {
        VerifiedFacts::Failed(error) => error.to_string(),
        other => panic!("the facts did not fail: {other:?}"),
    }
}

/// One retry row whose attempt no writer stores.
fn plant_retry_fault(data: &DataDir) {
    rusqlite::Connection::open(data.database_path())
        .unwrap()
        .execute(
            "INSERT INTO retry_queue(project_id,task_id,attempt,due_at,error)
             VALUES ('p','a-bad',0,0,'{\"v\":1,\"inline\":\"ok\"}')",
            [],
        )
        .unwrap();
}

fn retry_fault() -> VerifyFinding {
    VerifyFinding::InvalidRetryRow {
        task: FindingName::Id("a-bad".into()),
        check: RetryCheck::Attempt,
        key_bytes: None,
    }
}

fn database() -> (tempfile::TempDir, Arc<DataDir>, SqliteStorage) {
    let (temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), without_admission_expiry()).unwrap();
    (temp, data, storage)
}

/// The reads are not two views that happen to agree: a task committed after the
/// walk and before the first status query is in neither.
#[tokio::test]
async fn a_commit_between_the_walk_and_the_status_is_in_neither() {
    let (_temp, _data, storage) = database();
    create(&storage, "p", "first").await;
    create(&storage, "p", "second").await;
    create(&storage, "q", "foreign").await;
    let committed = Arc::new(Mutex::new(None));
    let (writer, position) = (storage.clone(), committed.clone());
    let runtime = tokio::runtime::Handle::current();
    // The hook returns only once the writer has answered.
    storage.before_next_verified_facts(move || {
        let registered = writer.owner.shared.active_reads.oldest().is_some();
        let third = runtime.block_on(create(&writer, "p", "third"));
        *position.lock().unwrap() = Some((registered, third));
    });

    let during = verified(&storage, "p").await;

    let (registered, _) = committed.lock().unwrap().expect("the writer never ran");
    assert!(registered, "a checkpoint sees the held pin");
    assert_eq!(during.verification.pending(), []);
    assert_eq!(during.verification.findings(), []);
    assert_eq!(during.verification.stop(), None);
    assert_eq!(tasks(&during.facts), 2);
    assert_eq!(tasks(&verified(&storage, "p").await.facts), 3);
    assert_eq!(tasks(&verified(&storage, "q").await.facts), 1);
    assert_eq!(storage.owner.shared.active_reads.oldest(), None);
    storage.close().await.unwrap();
}

/// The facts are the ones `database_records` gives, not a shorter set.
#[tokio::test]
async fn the_facts_are_the_status_records() {
    let (_temp, data, storage) = database();
    create(&storage, "p", "first").await;
    change_every_record(&data.database_path());
    // The added label is a record the task does not hold, which the walk
    // reports as damage and which would latch.
    rusqlite::Connection::open(data.database_path())
        .unwrap()
        .execute("DELETE FROM task_labels", [])
        .unwrap();
    let VerifiedFacts::Read(records) = verified(&storage, "p").await.facts else {
        panic!("the facts were not read");
    };
    assert!(records.generation.is_some() && records.import.is_some());
    assert_eq!(*records, storage.database_records(owner()).await.unwrap());
    storage.close().await.unwrap();
}

/// A refused call answers on its first poll, so it has handed no work to the
/// blocking thread that reaches the database.
#[tokio::test]
async fn a_refused_caller_or_project_reaches_no_database() {
    let (_temp, _data, storage) = database();
    let reached = Arc::new(AtomicBool::new(false));
    let seen = reached.clone();
    storage.before_next_verified_facts(move || seen.store(true, Ordering::SeqCst));
    let worker = Caller {
        principal: Principal::Worker {
            identity: "synthetic".into(),
        },
        ..owner()
    };
    let task = Caller {
        principal: Principal::Task {
            identity: "synthetic".into(),
            task: "t".into(),
            run: "r".into(),
            lineage: "l".into(),
            epoch: 1,
        },
        ..owner()
    };
    for (caller, admitted) in [
        (worker, "p"),
        (task, "p"),
        (caller_of("q"), "p"),
        (owner(), "q"),
    ] {
        let answer = storage
            .verified_status(caller, admitted, options())
            .now_or_never()
            .expect("a refusal does not wait");
        assert!(
            matches!(answer, Err(StoreError::Unrepresentable)),
            "{answer:?}"
        );
    }
    assert!(!reached.load(Ordering::SeqCst));
    verified(&storage, "p").await;
    assert!(
        reached.load(Ordering::SeqCst),
        "the owner does reach the facts"
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn damage_reads_no_status_fact() {
    let (_temp, data, storage) = database();
    rusqlite::Connection::open(data.database_path())
        .unwrap()
        .execute_batch(
            "CREATE TABLE synthetic_check(value INTEGER CHECK(value > 0)) STRICT;
             PRAGMA ignore_check_constraints=ON;
             INSERT INTO synthetic_check VALUES (-7);",
        )
        .unwrap();
    let reached = Arc::new(AtomicBool::new(false));
    let seen = reached.clone();
    storage.before_next_verified_facts(move || seen.store(true, Ordering::SeqCst));

    let report = verified(&storage, "p").await;

    assert_eq!(
        report.verification.stop(),
        Some(VerifyStop::IntegrityDamage)
    );
    assert_eq!(
        report.verification.findings(),
        [VerifyFinding::IntegrityDamage {}]
    );
    assert!(
        matches!(report.facts, VerifiedFacts::NotRead),
        "{:?}",
        report.facts
    );
    assert!(!reached.load(Ordering::SeqCst));
    assert!(storage.failure_state().failure().is_some(), "R140");
    assert_eq!(storage.owner.shared.active_reads.oldest(), None);
    storage.close().await.unwrap();
}

/// The walk ends well inside the deadline, and the deadline passes before the
/// status queries: no part of the status is returned.
#[tokio::test]
async fn a_deadline_that_passes_during_the_facts_returns_none_of_them() {
    let (_temp, data, storage) = database();
    plant_retry_fault(&data);
    let deadline = Instant::now() + Duration::from_secs(5);
    let reached = Arc::new(AtomicBool::new(false));
    let seen = reached.clone();
    storage.before_next_verified_facts(move || {
        seen.store(true, Ordering::SeqCst);
        std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
    });

    let report = storage
        .verified_status(
            owner(),
            "p",
            VerifyOptions {
                deadline,
                ..options()
            },
        )
        .await
        .unwrap();

    assert!(
        reached.load(Ordering::SeqCst),
        "the walk did not get to the facts"
    );
    assert_eq!(
        report.verification.stop(),
        Some(VerifyStop::SnapshotExpired)
    );
    assert_eq!(report.verification.findings(), [retry_fault()]);
    assert!(failure_of(&report.facts).contains("snapshot_expired"));
    assert_eq!(storage.owner.shared.active_reads.oldest(), None);
    assert!(storage.failure_state().failure().is_none());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_status_fact_that_cannot_be_read_keeps_the_findings() {
    let (_temp, data, storage) = database();
    plant_retry_fault(&data);
    rusqlite::Connection::open(data.database_path())
        .unwrap()
        .execute(
            "INSERT INTO daemon_config(key,value,revision) VALUES('generation','short',1)",
            [],
        )
        .unwrap();

    let report = verified(&storage, "p").await;

    assert_eq!(report.verification.findings(), [retry_fault()]);
    assert_eq!(report.verification.stop(), None);
    assert!(failure_of(&report.facts).contains("damaged generation"));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn each_damaged_status_record_keeps_its_type_without_the_stored_value() {
    use DamagedStatusRecord::*;
    for (record, damage) in [
        (
            Generation,
            "UPDATE daemon_config SET value='planted value' WHERE key='generation'",
        ),
        (
            Import,
            "UPDATE daemon_config SET value='planted value' WHERE key='import-complete:v1:p'",
        ),
        (
            LeaseExpiry,
            "UPDATE maintenance_jobs SET lineage='planted value' WHERE job='leases.expire'",
        ),
        (
            LeaseLineage,
            "UPDATE daemon_config SET value='planted value' WHERE key='lineage'",
        ),
    ] {
        let (_temp, data, storage) = database();
        task(&storage, "fixture-task").await;
        change_every_record(&data.database_path());
        let connection =
            rusqlite::Connection::open(data.database_path()).expect("synthetic database");
        connection
            .pragma_update(None, "ignore_check_constraints", true)
            .expect("plant a damaged record");
        connection.execute_batch(damage).expect("damage one record");
        assert_eq!(connection.changes(), 1);
        let error = storage
            .database_records(owner())
            .await
            .expect_err("whole snapshot refused");
        assert_eq!(DamagedStatusRecord::from_store_error(&error), Some(record));
        assert!(!format!("{error:?}").contains("planted value"));
        assert_eq!(storage.owner.shared.active_reads.oldest(), None);
        storage.close().await.expect("close synthetic storage");
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_writer_commits_after_status_snapshot_retirement_while_legacy_read_waits() {
    use crate::import::preflight::{BoundLegacyState, LegacyState};
    use sha2::{Digest, Sha256};
    use std::cell::Cell;

    let (_temp, data, storage) = database();
    task(&storage, "fixture-task").await;
    let project = tempfile::tempdir().expect("invented project");
    let legacy = project.path().join(".orchestry");
    std::fs::create_dir(&legacy).expect("create legacy directory");
    std::fs::write(legacy.join("state.json"), b"recorded").expect("write fixture file");
    let binding = BoundLegacyState::bind(project.path()).expect("bind legacy directory");
    let file = LegacyFile {
        path: "state.json".into(),
        size: 8,
        sha256: format!("{:x}", Sha256::digest(b"recorded")),
    };
    let writer = rusqlite::Connection::open(data.database_path()).expect("open synthetic database");
    writer.execute(
        r#"INSERT INTO daemon_config(key,value,revision)
         VALUES('import-complete:v1:p','{"version":1,"project_id":"p","project_dir_dev":1,"project_dir_ino":2,"completed_at":3,"legacy_files":["state.json"]}',1)"#,
        [],
    ).expect("seed import marker");
    writer
        .execute(
            "INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at)
         VALUES('p','legacy_file_v1',?1,?2,3)",
            (file.entity_id().expect("manifest id"), file.sha256),
        )
        .expect("seed recorded file");
    drop(writer);

    let records = storage
        .database_records(owner())
        .await
        .expect("read one snapshot");
    assert_eq!(storage.owner.shared.active_reads.oldest(), None);
    let (_, files) = records.import.expect("recorded import");
    let (entered, mut comparing) = tokio::sync::mpsc::unbounded_channel();
    let (release, wait) = std::sync::mpsc::sync_channel(1);
    let scan = tokio::task::spawn_blocking(move || {
        let start = Instant::now();
        let checked = Cell::new(false);
        binding.compare(
            &files,
            start + Duration::from_secs(5),
            || {
                if !checked.replace(true) {
                    entered.send(()).expect("signal held comparison");
                    wait.recv_timeout(Duration::from_secs(5))
                        .expect("release held comparison");
                }
                start
            },
            || false,
        )
    });
    tokio::time::timeout(Duration::from_secs(5), comparing.recv())
        .await
        .expect("legacy worker entered")
        .expect("entry signal");
    task(&storage, "committed-before-legacy-read").await;
    release.send(()).expect("release legacy worker");
    let answer = scan
        .await
        .expect("legacy worker joined")
        .expect("legacy comparison");
    assert_eq!(answer[0].state, LegacyState::Unchanged { bytes: 8 });
    assert_eq!(records.status.tasks, 1);
    assert_eq!(
        storage
            .database_records(owner())
            .await
            .expect("read after commit")
            .status
            .tasks,
        2
    );
    storage.close().await.expect("close synthetic database");
}

/// A walk that ends at its own limit leaves the pin sound, so the facts are read
/// and the stop says what is missing.
#[tokio::test]
async fn a_walk_limit_stops_the_walk_and_not_the_facts() {
    let (_temp, data, storage) = database();
    create(&storage, "p", "first").await;
    plant_retry_fault(&data);
    let report = storage
        .verified_status(
            owner(),
            "p",
            VerifyOptions {
                rows_per_walk: 0,
                ..options()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.verification.stop(), Some(VerifyStop::RowLimit));
    assert!(
        report
            .verification
            .pending()
            .contains(&VerifyCheck::Retries)
    );
    assert_eq!(tasks(&report.facts), 1);
    storage.close().await.unwrap();
}

/// R140: a fatal result anywhere during the read takes the status with it, while
/// one from before the read does not (issue 389).
#[tokio::test]
async fn a_fatal_result_during_the_facts_returns_none_of_them() {
    let (_temp, data, storage) = database();
    plant_retry_fault(&data);
    let state = storage.failure_state();
    storage.before_next_verified_facts(move || {
        state.observe(
            FailureSource::Tool,
            &SqliteError::from(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
                None,
            )),
        );
    });

    let report = verified(&storage, "p").await;
    assert_eq!(report.verification.findings(), [retry_fault()]);
    assert!(failure_of(&report.facts).contains("storage_unavailable"));

    assert_eq!(tasks(&verified(&storage, "p").await.facts), 0);
    storage.close().await.unwrap();
}

/// Closing the storage, or a caller that stops waiting, cancels the call that is
/// on its pin.
#[tokio::test]
async fn closing_or_leaving_cancels_the_call() {
    for close in [true, false] {
        let (_temp, _data, storage) = database();
        let (entered, at_hook) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (answer, cancelled) = tokio::sync::oneshot::channel();
        *storage.owner.before_facts.lock().unwrap() = Some(Box::new(move |cancel| {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(30)).unwrap();
            answer.send(cancel.is_cancelled()).unwrap();
        }));
        let call = {
            let storage = storage.clone();
            tokio::spawn(async move { storage.verified_status(owner(), "p", options()).await })
        };
        // A call that never gets to its facts keeps the sender, so bound the wait.
        tokio::time::timeout(Duration::from_secs(30), at_hook)
            .await
            .expect("the call did not get to its facts")
            .unwrap();
        if close {
            storage.close().await.unwrap();
        } else {
            call.abort();
            while !call.is_finished() {
                tokio::task::yield_now().await;
            }
        }
        release.send(()).unwrap();
        assert!(cancelled.await.unwrap(), "close={close}");
        if close {
            let report = call.await.unwrap().unwrap();
            assert_eq!(report.verification.stop(), Some(VerifyStop::Cancelled));
            assert!(failure_of(&report.facts).contains("snapshot_expired"));
        } else {
            assert!(call.await.unwrap_err().is_cancelled());
            storage.close().await.unwrap();
        }
    }
}

/// An index that no longer holds what its definition says: `integrity_check`
/// compares the two and `quick_check` does not.
#[tokio::test]
async fn the_options_choose_the_integrity_check_and_the_blob_walk() {
    for (quick, stop) in [(true, None), (false, Some(VerifyStop::IntegrityDamage))] {
        let (_temp, data, storage) = database();
        rusqlite::Connection::open(data.database_path())
            .unwrap()
            .execute_batch(
                "CREATE TABLE synthetic_index(a INTEGER, b INTEGER) STRICT;
                 CREATE INDEX synthetic_by ON synthetic_index(a);
                 INSERT INTO synthetic_index VALUES (1,2);
                 PRAGMA writable_schema=ON;
                 UPDATE sqlite_schema SET sql='CREATE INDEX synthetic_by ON synthetic_index(b)'
                  WHERE name='synthetic_by';",
            )
            .unwrap();
        let report = storage
            .verified_status(owner(), "p", VerifyOptions { quick, ..options() })
            .await
            .unwrap();
        assert_eq!(report.verification.stop(), stop, "quick={quick}");
        storage.close().await.unwrap();
    }
    let (_temp, _data, storage) = database();
    let report = storage
        .verified_status(
            owner(),
            "p",
            VerifyOptions {
                blobs: true,
                ..options()
            },
        )
        .await
        .unwrap();
    assert_eq!(report.verification.pending(), []);
    storage.close().await.unwrap();
}

fn record<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// One record of every family that names itself, written through the port.
async fn every_family(storage: &SqliteStorage) {
    task(storage, "a").await;
    let now = "2026-11-20T10:00:00.000Z";
    let entities = [
        Entity::Agent(Box::new(record(serde_json::json!({
            "id": "agent", "name": "agent", "adapter": "codex", "config": {}, "status": "idle",
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0}
        })))),
        Entity::Team(Box::new(record(serde_json::json!({
            "id": "team", "name": "team", "status": "active",
            "members": [{"agent_id": "agent", "role": "lead", "joined_at": "opaque"}],
            "task_pool": ["a"], "lead_agent_id": "agent", "created_at": "opaque",
            "updated_at": now, "config": {"auto_claim": false}
        })))),
        Entity::Run(Box::new(record(serde_json::json!({
            "id": "run", "task_id": "a", "agent_id": "agent", "attempt": 1,
            "status": "succeeded", "started_at": now, "finished_at": now,
            "workspace_path": "/synthetic", "prompt": "prompt"
        })))),
        Entity::Context(record(serde_json::json!({
            "key": "context", "value": "v", "created_at": now, "updated_at": now
        }))),
        Entity::Config(record(serde_json::json!({"key": "config", "value": "1"}))),
        Entity::Template(record(serde_json::json!({"name": "template", "body": "b"}))),
        Entity::Goal(Box::new(record(serde_json::json!({
            "id": "goal", "title": "t", "description": "d", "status": "active",
            "created_at": now
        })))),
        Entity::Message(Box::new(record(serde_json::json!({
            "id": "message", "channel": "direct", "from_agent_id": "agent",
            "to_agent_id": "agent", "subject": "s", "body": "b",
            "created_at": now, "status": "pending"
        })))),
    ];
    for entity in entities {
        storage
            .transaction(owner(), Lane::Entities, move |unit| {
                unit.create(entity)?;
                Ok(())
            })
            .await
            .unwrap();
    }
}

fn damage(data: &DataDir, sql: &str) {
    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
    conn.pragma_update(None, "foreign_keys", false).unwrap();
    conn.execute_batch(sql).unwrap();
}

/// Whether a real write is admitted and leaves its row.
async fn a_write_is_admitted(storage: &SqliteStorage, data: &DataDir) -> bool {
    let mut next = orch_core::test_support::make_task();
    next.id = "next".into();
    let written = storage
        .transaction(owner(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(next)))?;
            Ok(())
        })
        .await;
    let stored: bool = rusqlite::Connection::open(data.database_path())
        .unwrap()
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM tasks WHERE id='next')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(written.is_ok(), stored, "{written:?}");
    stored
}

fn invalid_records(verified: &VerifiedStatus) -> Vec<&VerifyFinding> {
    verified
        .verification
        .findings()
        .iter()
        .filter(|finding| {
            matches!(
                finding,
                VerifyFinding::InvalidTaskRecord { .. } | VerifyFinding::InvalidEntityRecord { .. }
            )
        })
        .collect()
}

/// R140: a live task or entity proved corrupt fails the writer as a Tool
/// result, observed once, whether its record or its identity is what is wrong.
#[tokio::test]
async fn a_live_task_or_entity_proved_corrupt_refuses_the_next_write_after_one_observation() {
    // An identity that is not UTF-8, on the record and on the rows that name it.
    let unreadable = |table: &str, key: &str| {
        format!(
            "UPDATE {table} SET {key}=CAST(X'ff' AS TEXT);
             UPDATE entity_details SET entity_key=CAST(X'ff' AS TEXT) WHERE entity_key='{table}'"
        )
    };
    let renamed = |table: &str, key: &str, family: &str| {
        unreadable(table, key).replace(
            &format!("WHERE entity_key='{table}'"),
            &format!("WHERE family='{family}'"),
        )
    };
    let task_id = |id: &str| {
        format!(
            "UPDATE task_details SET task_id={id} WHERE task_id='a';
             UPDATE tasks SET id={id} WHERE id='a'"
        )
    };
    let cases = [
        (
            "task record",
            "UPDATE task_details SET detail_sha256='not-a-digest'".to_owned(),
        ),
        (
            "task id over the bound",
            task_id("printf('%.*c',65537,'a')"),
        ),
        ("task id not UTF-8", task_id("CAST(X'ff' AS TEXT)")),
        ("agent", renamed("agents", "id", "agent")),
        ("team", renamed("teams", "id", "team")),
        // A run's identity never reaches its record: the lease walk reads it
        // first and ends there. The test below holds that case.
        (
            "run record",
            "UPDATE entity_details SET detail_sha256=printf('%064d',0) WHERE family='run'"
                .to_owned(),
        ),
        ("context", renamed("context_entries", "key", "context")),
        ("config", renamed("project_config", "key", "config")),
        ("template", renamed("templates", "name", "template")),
        ("goal", renamed("goals", "id", "goal")),
    ];
    for (case, sql) in cases {
        let (_temp, data, storage) = database();
        every_family(&storage).await;
        damage(&data, &sql);
        let state = &storage.owner.shared.state;
        let before = state.fatal_observations();

        let verified = verified(&storage, "p").await;

        assert_eq!(invalid_records(&verified).len(), 1, "{case}");
        let failure = state
            .failure()
            .unwrap_or_else(|| panic!("{case}: no latch"));
        assert_eq!(failure.source, FailureSource::Tool, "{case}");
        assert_eq!(state.fatal_observations(), before + 1, "{case}");
        assert!(!a_write_is_admitted(&storage, &data).await, "{case}");
        storage.close().await.unwrap();
    }
}

/// A run whose row gets a claim tuple, so that the lease walk reads past it.
const CLAIMED: &str = "UPDATE runs SET run_no=1,counted=0,epoch=1;
    INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES ('p','a',2);";

/// The lease `a` holds on that run.
const LEASED: &str = "INSERT INTO leases(project_id,task_id,run_id,agent_id,worker_id,epoch,
        lineage,state,granted_at,renewed_at,expires_at)
    VALUES ('p','a','run','agent','worker',1,'lineage','active',0,0,1);";

/// R140: the lease walk ends before any record is read, so what it proves about
/// a live run fails the writer there, once however many rows show it.
#[tokio::test]
async fn a_live_run_the_lease_walk_proves_corrupt_refuses_the_next_write_after_one_observation() {
    let unreadable_id = "UPDATE runs SET id=CAST(X'ff' AS TEXT);
         UPDATE entity_details SET entity_key=CAST(X'ff' AS TEXT) WHERE family='run';";
    let cases = [
        ("identity not UTF-8", unreadable_id.to_owned()),
        (
            "task identity not UTF-8",
            "UPDATE runs SET task_id=CAST(X'ff' AS TEXT);".to_owned(),
        ),
        // Two findings of one run, from its identity and from its claim.
        (
            "task length that no task has",
            format!(
                "{CLAIMED} UPDATE runs SET task_id_form=1,task_id=printf('%064d',0),
                    task_id_sha256=printf('%064d',0),task_id_bytes=67108865;"
            ),
        ),
        (
            "unrecognized status of a leased run",
            format!("{CLAIMED} {LEASED} UPDATE runs SET status='unrecognized';"),
        ),
        (
            "leased status and identity of two rows",
            format!(
                "{CLAIMED} {LEASED} UPDATE runs SET status='unrecognized';
                 INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
                    VALUES ('p',CAST(X'ff' AS TEXT),'a','agent','failed',1);"
            ),
        ),
    ];
    for (case, sql) in cases {
        let (_temp, data, storage) = database();
        every_family(&storage).await;
        damage(&data, &sql);
        let state = &storage.owner.shared.state;
        let before = state.fatal_observations();

        let verified = verified(&storage, "p").await;

        assert_eq!(
            verified.verification.stop(),
            Some(VerifyStop::ReadFailed),
            "{case}"
        );
        let failure = state
            .failure()
            .unwrap_or_else(|| panic!("{case}: no latch"));
        assert_eq!(failure.source, FailureSource::Tool, "{case}");
        assert_eq!(state.fatal_observations(), before + 1, "{case}");
        assert!(!a_write_is_admitted(&storage, &data).await, "{case}");
        storage.close().await.unwrap();
    }
}

/// One verification whose report holds at most `limit` findings.
fn verified_with_room_for(limit: usize, data: &DataDir, storage: &SqliteStorage) -> verify::Report {
    let shared = &storage.owner.shared;
    let caller = owner();
    let request = verify::Request {
        caller: &caller,
        admitted_project: "p",
        mode: IntegrityMode::Full,
        blobs: false,
        bounds: verify::Bounds {
            deadline: Instant::now() + Duration::from_secs(120),
            expired: Arc::default(),
            cancel: CancellationToken::new(),
            rows_per_walk: 1024,
        },
        failure: &shared.state,
        active: &shared.active_reads,
        before_finish: None,
        finding_limit: Some(limit),
    };
    verify::verify_then(data, &request, |_| ()).0
}

/// A digest that no object and no registration has.
fn unregistered(digit: char) -> String {
    digit.to_string().repeat(64)
}

/// One walk of the verifier with a fault of its own.
struct Walk {
    case: String,
    /// What proves a live record corrupt. Empty where the walk decodes no record.
    proof: String,
    /// One ordinary fault that the report meets before that proof.
    ahead: String,
    /// `ahead` is planted with a report of no room too: it is the walk's own.
    always_ahead: bool,
    /// Observations of the proof with room for no finding, for one and for all.
    observed: [u64; 3],
}

fn walks() -> Vec<Walk> {
    let stale = |family: &str| {
        format!(
            "UPDATE entity_details SET detail_sha256=printf('%064d',0) WHERE family='{family}';"
        )
    };
    let stale_task = "UPDATE task_details SET detail_sha256='not-a-digest';".to_owned();
    let ordinary_message = "UPDATE messages SET position=0;".to_owned();
    let walk = |case: &str, proof: String, ahead: String| Walk {
        case: case.into(),
        proof,
        ahead,
        always_ahead: false,
        observed: [1, 1, 1],
    };
    let mut walks = vec![
        // The same lease names an epoch that its run does not hold.
        walk(
            "leases",
            format!(
                "{CLAIMED} {LEASED} UPDATE leases SET epoch=2;
                UPDATE runs SET status='unrecognized';"
            ),
            "INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES ('p','0',2);
             INSERT INTO leases(project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,
                    granted_at,renewed_at,expires_at)
                VALUES ('p','0','absent','other','worker',1,'lineage','active',0,0,1);"
                .to_owned(),
        ),
        walk("tasks", stale_task.clone(), ordinary_message.clone()),
        walk("entities", stale("goal"), ordinary_message.clone()),
        walk(
            "blobs of an entity",
            format!(
                "INSERT INTO entity_blob_refs VALUES ('p','goal',0,'goal','/title',0,'{}',1);",
                unregistered('f')
            ),
            format!(
                "INSERT INTO task_attachments VALUES ('p','a','one','{}');",
                unregistered('0')
            ),
        ),
        walk(
            "blobs of a task",
            format!(
                "INSERT INTO task_blob_refs VALUES ('p','a','/title',0,'{}',1);",
                unregistered('f')
            ),
            format!(
                "INSERT INTO task_attachments VALUES ('p','a','one','{}');",
                unregistered('0')
            ),
        ),
        // The orphan walk follows the task records in one function.
        Walk {
            always_ahead: true,
            ..walk(
                "orphans",
                stale_task,
                "INSERT INTO task_labels VALUES ('p','ghost','x');".to_owned(),
            )
        },
        // A retry row is no record, and the walk that names it comes before the
        // positions: with no room it ends before any record is decoded.
        Walk {
            always_ahead: true,
            observed: [0, 1, 1],
            ..walk(
                "retries",
                "UPDATE goals SET position=0;".to_owned(),
                "INSERT INTO retry_queue(project_id,task_id,attempt,due_at,error)
                    VALUES ('p','a',1,0,'not a document');"
                    .to_owned(),
            )
        },
        // The missing index is named before any id is read. Each of the two
        // records is observed where the report has room for both.
        Walk {
            always_ahead: true,
            observed: [0, 1, 2],
            ..walk(
                "fold keys",
                "DROP INDEX tasks_id_ascii_case;
                 CREATE TEMP TABLE copy AS SELECT * FROM tasks WHERE id='a';
                 UPDATE copy SET id=CAST(X'41ff' AS TEXT), position=2;
                 INSERT INTO tasks SELECT * FROM copy;
                 UPDATE copy SET id=CAST(X'61ff' AS TEXT), position=3;
                 INSERT INTO tasks SELECT * FROM copy;
                 UPDATE counters SET value=3 WHERE name='position:task';"
                    .to_owned(),
                String::new(),
            )
        },
    ];
    // Every family of record that holds a position, with the finding of its
    // table and with a finding of its own row ahead of it.
    for (table, counter) in [
        ("agents", "position:agent"),
        ("context_entries", "position:context"),
        ("goals", "position:goal"),
        ("project_config", "position:config"),
        ("runs", "position:run"),
        ("tasks", "position:task"),
        ("teams", "position:team"),
        ("templates", "position:template"),
    ] {
        let zero = format!("UPDATE {table} SET position=0;");
        walks.push(walk(
            &format!("positions of {table}"),
            zero.clone(),
            format!("UPDATE counters SET value=-1 WHERE name='{counter}';"),
        ));
        walks.push(Walk {
            always_ahead: true,
            ..walk(
                &format!("positions of {table}, no counter"),
                zero,
                format!("DELETE FROM counters WHERE name='{counter}';"),
            )
        });
    }
    // An identity that only the position walk has decoded when it must stop.
    walks.push(walk(
        "positions, identity",
        "UPDATE agents SET position=0, id=CAST(X'ff' AS TEXT);".to_owned(),
        "UPDATE counters SET value=-1 WHERE name='position:agent';".to_owned(),
    ));
    walks.push(Walk {
        always_ahead: true,
        ..walk(
            "positions, identity beyond the counter",
            "UPDATE agents SET position=9, id=CAST(X'ff' AS TEXT);".to_owned(),
            "DELETE FROM counters WHERE name='position:config';".to_owned(),
        )
    });
    walks
}

/// R140: what a walk decodes that proves a live record corrupt reaches the
/// writer's failure state before the report can refuse a finding, and once
/// however many walks meet the record.
#[tokio::test]
async fn every_walk_hands_a_proven_record_over_before_the_report_refuses_a_finding() {
    let mut wrong = Vec::new();
    for walk in walks() {
        // The full report is where a second walk meets the record again.
        for (limit, expected) in [0, 1, 100].into_iter().zip(walk.observed) {
            let (_temp, data, storage) = database();
            every_family(&storage).await;
            damage(&data, &walk.proof);
            if walk.always_ahead || limit == 1 {
                damage(&data, &walk.ahead);
            }
            let state = &storage.owner.shared.state;
            let before = state.fatal_observations();

            verified_with_room_for(limit, &data, &storage);

            let observed = state.fatal_observations() - before;
            let source = state.failure().map(|failure| failure.source);
            let admitted = a_write_is_admitted(&storage, &data).await;
            let latched = (expected > 0).then_some(FailureSource::Tool);
            if (observed, source, admitted) != (expected, latched, expected == 0) {
                wrong.push(format!(
                    "{} with room for {limit}: {observed} observations, latch {source:?}, \
                     write admitted {admitted}",
                    walk.case
                ));
            }
            storage.close().await.unwrap();
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// R140: the fold-key walk reads the shared id of its representative, so one
/// over the inline bound is proved there, although it is well-formed UTF-8. The
/// fold decode proves nothing of an id at the bound.
#[tokio::test]
async fn a_shared_fold_key_over_the_bound_is_handed_over_before_the_report_refuses_it() {
    use crate::blob::{BlobHash, INLINE_TEXT_MAX_BYTES};

    let mut wrong = Vec::new();
    // At the bound there is no room for all: what the task reader then says of
    // these two ids is not this walk's decode.
    for (length, observations) in [
        (INLINE_TEXT_MAX_BYTES + 1, &[(0, 0), (1, 1), (100, 2)][..]),
        (INLINE_TEXT_MAX_BYTES, &[(0, 0), (1, 0)][..]),
    ] {
        // Two tasks of healthy positions whose ids differ in the case of their
        // first letter. The uppercase one is the group's `min(id)`.
        let rest = "x".repeat(length - 1);
        let sql = format!(
            "DROP INDEX tasks_id_ascii_case;
             CREATE TEMP TABLE copy AS SELECT * FROM tasks WHERE id='a';
             UPDATE copy SET id='B{rest}', position=2;
             INSERT INTO tasks SELECT * FROM copy;
             UPDATE copy SET id='b{rest}', position=3;
             INSERT INTO tasks SELECT * FROM copy;
             UPDATE counters SET value=3 WHERE name='position:task';"
        );
        let shared = BlobHash::of(format!("B{rest}").as_bytes()).to_string();
        for &(limit, expected) in observations {
            let (_temp, data, storage) = database();
            every_family(&storage).await;
            damage(&data, &sql);
            let state = &storage.owner.shared.state;
            let before = state.fatal_observations();

            let report = verified_with_room_for(limit, &data, &storage);

            let case = format!("{length} bytes with room for {limit}");
            let findings = report.findings();
            // R117's finding stays ahead of the keys it no longer holds apart.
            let mut named = vec![
                VerifyFinding::MissingTaskFoldIndex {},
                VerifyFinding::DuplicateTaskFoldKey {
                    task: FindingName::Sha256(shared.clone()),
                },
            ];
            // The record walk then names both ids over the bound.
            if length > INLINE_TEXT_MAX_BYTES {
                let unnamed = || VerifyFinding::InvalidTaskRecord {
                    task: FindingName::Unavailable,
                };
                named.extend([unnamed(), unnamed()]);
            }
            named.truncate(limit);
            assert!(findings.starts_with(&named), "{case}: {findings:?}");
            if limit < 100 {
                assert_eq!(findings.len(), limit, "{case}");
                assert_eq!(report.stop(), Some(VerifyStop::FindingLimit), "{case}");
            }
            let json = serde_json::to_string(findings).unwrap();
            assert!(
                !json.contains(&rest[..64]),
                "{case}: the id is not redacted"
            );
            let observed = state.fatal_observations() - before;
            let source = state.failure().map(|failure| failure.source);
            let admitted = a_write_is_admitted(&storage, &data).await;
            let latched = (expected > 0).then_some(FailureSource::Tool);
            if (observed, source, admitted) != (expected, latched, expected == 0) {
                wrong.push(format!(
                    "{case}: {observed} observations, latch {source:?}, write admitted {admitted}"
                ));
            }
            storage.close().await.unwrap();
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same decodes where no live record is proved corrupt: a message, a row of
/// no record and a position that only the counter disputes.
#[tokio::test]
async fn a_walk_that_proves_no_live_record_corrupt_admits_the_next_write() {
    let reference = |family: &str, key: &str| {
        format!(
            "INSERT INTO entity_blob_refs VALUES ('p','{family}',0,'{key}','/title',0,'{}',1);",
            unregistered('f')
        )
    };
    for (case, sql) in [
        (
            "message position",
            "UPDATE messages SET position=0;".to_owned(),
        ),
        ("message reference", reference("message", "message")),
        ("orphan entity reference", reference("goal", "ghost")),
        (
            "orphan task reference",
            format!(
                "INSERT INTO task_blob_refs VALUES ('p','ghost','/title',0,'{}',1);",
                unregistered('f')
            ),
        ),
        (
            "attachment",
            format!(
                "INSERT INTO task_attachments VALUES ('p','a','one','{}');",
                unregistered('f')
            ),
        ),
        (
            "position beyond the counter",
            "UPDATE agents SET position=9;".to_owned(),
        ),
        (
            "lease of another epoch",
            format!("{CLAIMED} {LEASED} UPDATE leases SET epoch=2;"),
        ),
    ] {
        for limit in [0, 1, 100] {
            let (_temp, data, storage) = database();
            every_family(&storage).await;
            damage(&data, &sql);

            verified_with_room_for(limit, &data, &storage);

            let state = &storage.owner.shared.state;
            assert!(state.failure().is_none(), "{case} with room for {limit}");
            assert!(
                a_write_is_admitted(&storage, &data).await,
                "{case} with room for {limit}"
            );
            storage.close().await.unwrap();
        }
    }
}

/// A damaged lease or epoch counter is not a corrupt record: the walk is just as
/// incomplete and the writer goes on.
#[tokio::test]
async fn an_unreadable_lease_or_counter_row_is_named_and_the_next_write_is_admitted() {
    for (case, sql) in [
        (
            "lease",
            format!("{CLAIMED} {LEASED} UPDATE leases SET run_id=CAST(X'ff' AS TEXT);"),
        ),
        (
            "counter",
            "INSERT INTO task_epochs(project_id,task_id,next_epoch)
                VALUES ('p',CAST(X'ff' AS TEXT),1);"
                .to_owned(),
        ),
    ] {
        let (_temp, data, storage) = database();
        every_family(&storage).await;
        damage(&data, &sql);

        let verified = verified(&storage, "p").await;

        assert_eq!(
            verified.verification.stop(),
            Some(VerifyStop::ReadFailed),
            "{case}"
        );
        assert!(storage.owner.shared.state.failure().is_none(), "{case}");
        assert!(a_write_is_admitted(&storage, &data).await, "{case}");
        storage.close().await.unwrap();
    }
}

/// A corrupt message is named and stays an ordinary result: the writer goes on.
#[tokio::test]
async fn a_live_message_proved_corrupt_is_named_and_the_next_write_is_admitted() {
    for (case, sql) in [
        (
            "record",
            "UPDATE entity_details SET detail_sha256=printf('%064d',0) WHERE family='message'",
        ),
        (
            "identity not UTF-8",
            "UPDATE messages SET id=CAST(X'ff' AS TEXT);
             UPDATE entity_details SET entity_key=CAST(X'ff' AS TEXT) WHERE family='message'",
        ),
    ] {
        let (_temp, data, storage) = database();
        every_family(&storage).await;
        damage(&data, sql);

        let verified = verified(&storage, "p").await;

        assert_eq!(invalid_records(&verified).len(), 1, "{case}");
        assert!(storage.owner.shared.state.failure().is_none(), "{case}");
        assert!(a_write_is_admitted(&storage, &data).await, "{case}");
        storage.close().await.unwrap();
    }
}
