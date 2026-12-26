//! T22 (R72): the facts of `orch db status` that the database itself holds,
//! through the public storage. Synthetic rows only; no daemon and no external
//! CLI. Nothing in the product calls this read.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use orch_core::store::expiry::{ExpiryEffect, ExpiryJob, ExpiryStepKind};
use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt, StoreError};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::import::completion::{ImportComplete, LegacyFile};
use orch_infra::sqlite::{SqliteStorage, StorageOptions, Synchronous};
use rusqlite::Connection;

const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
const AT: i64 = 1_700_000_000_000;

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

struct Env {
    _root: tempfile::TempDir,
    data: Arc<DataDir>,
    storage: SqliteStorage,
}

impl Env {
    fn new() -> Self {
        Self::with(StorageOptions::default())
    }

    fn with(options: StorageOptions) -> Self {
        let root = tempfile::tempdir().unwrap();
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        Self {
            _root: root,
            data,
            storage,
        }
    }

    /// A connection of the test's own, to seed and to damage rows.
    fn raw(&self) -> Connection {
        Connection::open(self.data.database_path()).unwrap()
    }

    fn lineage(&self) -> String {
        self.raw()
            .query_row(
                "SELECT value FROM daemon_config WHERE key='lineage'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    async fn task(&self, project: &str, id: &str) {
        let mut task = orch_core::test_support::make_task();
        task.id = id.into();
        self.storage
            .transaction(owner(project), Lane::Entities, move |unit| {
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .unwrap();
    }
}

fn counts(rows: &[(&'static str, u64)]) -> BTreeMap<&'static str, u64> {
    let map: BTreeMap<_, _> = rows.iter().copied().collect();
    assert_eq!(map.len(), rows.len(), "a table is counted twice: {rows:?}");
    map
}

fn labels(raw: &Connection, project: &str, count: usize) {
    for index in 0..count {
        raw.execute(
            "INSERT INTO task_labels(project_id,task_id,label) VALUES(?1,'t',?2)",
            (project, format!("label-{index}")),
        )
        .unwrap();
    }
}

fn events(raw: &Connection, project: &str, count: i64) {
    for seq in 1..=count {
        raw.execute(
            "INSERT INTO run_events(project_id,run_id,seq,at,type,payload)
             VALUES(?1,'run',?2,0,'agent_output','{}')",
            (project, seq),
        )
        .unwrap();
    }
}

fn attention(raw: &Connection, project: &str, id: &str) {
    raw.execute(
        "INSERT INTO attention(id,project_id,kind,subject_kind,subject_id,severity,title,opened_at,
                               revision,facts_json)
         VALUES(?1,?2,'synthetic','task',?1,'warning','synthetic',0,1,'{}')",
        (id, project),
    )
    .unwrap();
}

/// The expiry job's table is not in the shipped schema, so a test installs it.
fn install_jobs(raw: &Connection) {
    raw.execute_batch(include_str!(
        "../src/sqlite/migrations/013_maintenance_jobs.sql"
    ))
    .unwrap();
}

/// A completed pass of the lease expiry job: its due follows from `pass_due`.
fn completed_job(raw: &Connection, project: &str, lineage: &str, submission: i64, at: i64) {
    raw.execute(
        "INSERT INTO maintenance_jobs(project_id,job,lineage,due_at,submission,step,pass_due,at)
         VALUES(?1,'leases.expire',?2,?3,?4,'complete',NULL,?5)",
        (project, lineage, at + 10_000, submission, at),
    )
    .unwrap();
}

fn marker(raw: &Connection, project: &str, value: &str) {
    raw.execute(
        "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
        (ImportComplete::key(project), value),
    )
    .unwrap();
}

fn manifest(raw: &Connection, project: &str, entity: &str, id: &str, hash: &str, at: i64) {
    raw.execute(
        "INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at)
         VALUES(?1,?2,?3,?4,?5)",
        (project, entity, id, hash, at),
    )
    .unwrap();
}

fn completion(project: &str) -> ImportComplete {
    ImportComplete {
        version: 1,
        project_id: project.into(),
        project_dir_dev: 7,
        project_dir_ino: 9,
        completed_at: AT,
        legacy_files: vec!["state.json".into(), "tasks/_index.json".into()],
    }
}

fn legacy_files() -> Vec<LegacyFile> {
    vec![
        LegacyFile {
            path: "state.json".into(),
            size: 11,
            sha256: "a".repeat(64),
        },
        LegacyFile {
            path: "tasks/_index.json".into(),
            size: 22,
            sha256: "b".repeat(64),
        },
    ]
}

fn imported(raw: &Connection, project: &str) {
    marker(
        raw,
        project,
        &serde_json::to_string(&completion(project)).unwrap(),
    );
    for file in legacy_files() {
        manifest(
            raw,
            project,
            "legacy_file_v1",
            &file.entity_id().unwrap(),
            &file.sha256,
            AT,
        );
    }
}

#[tokio::test]
async fn a_new_database_says_what_it_does_not_hold_and_counts_every_table() {
    let env = Env::new();
    let records = env.storage.database_records(owner("p")).await.unwrap();
    assert_eq!(
        records.status,
        env.storage.database_status(owner("p")).await.unwrap()
    );
    assert_eq!(records.generation, None);
    assert!(records.lease_expiry.is_none());
    assert_eq!(records.import, None);
    // Without the job's table even the lease expiry has no run to report.
    assert_eq!(
        records.unrecorded_jobs,
        [
            "leases.expire",
            "intents.perform",
            "attention.evaluate",
            "request_keys.expire",
            "context.expire",
            "messages.expire",
            "wal.checkpoint",
            "events.prune",
            "blobs.sweep",
            "attention.expire",
            "db.optimize",
        ]
    );

    // Every table of the schema is counted: a project's under its project, a
    // table without a project for the daemon, so that a later migration
    // cannot leave one out unseen.
    let raw = env.raw();
    let tables: Vec<(String, bool)> = raw
        .prepare(
            "SELECT m.name, EXISTS(SELECT 1 FROM pragma_table_info(m.name) WHERE name='project_id')
               FROM sqlite_schema AS m
              WHERE m.type='table' AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let scoped: BTreeSet<&str> = tables
        .iter()
        .filter(|(_, scoped)| *scoped)
        .map(|(name, _)| name.as_str())
        .collect();
    let unscoped: BTreeSet<&str> = tables
        .iter()
        .filter(|(_, scoped)| !scoped)
        .map(|(name, _)| name.as_str())
        .collect();
    let project = counts(&records.project_rows);
    let daemon = counts(&records.daemon_rows);
    assert_eq!(project.keys().copied().collect::<BTreeSet<_>>(), scoped);
    // These also keep rows of no project, under an empty project id.
    let mut expected = unscoped;
    expected.extend(["attention", "counters", "intents", "request_keys"]);
    assert_eq!(daemon.keys().copied().collect::<BTreeSet<_>>(), expected);
    assert!(project.values().all(|count| *count == 0), "{project:?}");
    assert_eq!(daemon["identities"], 2);
    assert_eq!(daemon["daemon_config"], 1);
    assert_eq!(
        daemon["schema_migrations"],
        u64::from(records.status.schema_version)
    );

    // With the table and no row, the lease expiry has a place and no run yet.
    install_jobs(&raw);
    let installed = env.storage.database_records(owner("p")).await.unwrap();
    assert_eq!(installed.unrecorded_jobs, &records.unrecorded_jobs[1..]);
    assert_eq!(installed.lease_expiry, None);
    assert_eq!(counts(&installed.project_rows)["maintenance_jobs"], 0);
    env.storage.close().await.unwrap();
}

#[tokio::test]
async fn synthetic_facts_are_those_of_the_callers_project_and_of_the_daemon() {
    let env = Env::with(StorageOptions {
        synchronous: Synchronous::Full,
        ..StorageOptions::default()
    });
    env.task("p", "one").await;
    env.task("p", "two").await;
    for id in ["one", "two", "three"] {
        env.task("other", id).await;
    }
    let lineage = env.lineage();
    let raw = env.raw();
    install_jobs(&raw);
    labels(&raw, "p", 3);
    labels(&raw, "other", 5);
    events(&raw, "p", 4);
    events(&raw, "other", 1);
    attention(&raw, "p", "1");
    attention(&raw, "p", "2");
    attention(&raw, "other", "3");
    attention(&raw, "", "4");
    raw.execute(
        "INSERT INTO intents(project_id,id,kind,payload,created_at) VALUES('',1,'synthetic','{}',0)",
        [],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO identity_tokens(id,identity_id,token_sha256,created_at)
         VALUES('token','local_owner','synthetic',0)",
        [],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO daemon_config(key,value,revision) VALUES('generation',?1,3)",
        [GENERATION],
    )
    .unwrap();
    completed_job(&raw, "p", &lineage, 4, AT);
    completed_job(&raw, "other", &lineage, 8, AT + 1);
    imported(&raw, "p");
    manifest(&raw, "p", "task", "one", &"c".repeat(64), AT);

    let records = env.storage.database_records(owner("p")).await.unwrap();
    assert_eq!(records.status.tasks, 2);
    assert_eq!(records.status.writer_sync, Synchronous::Full);
    assert_eq!(records.generation.as_deref(), Some(GENERATION));
    let project = counts(&records.project_rows);
    for (table, expected) in [
        ("tasks", 2),
        ("task_labels", 3),
        ("run_events", 4),
        ("attention", 2),
        ("intents", 0),
        ("maintenance_jobs", 1),
        ("import_manifest", 3),
        ("runs", 0),
    ] {
        assert_eq!(project[table], expected, "{table}");
    }
    let daemon = counts(&records.daemon_rows);
    for (table, expected) in [
        ("attention", 1),
        ("counters", 1),
        ("intents", 1),
        ("request_keys", 0),
        ("identities", 2),
        ("identity_tokens", 1),
        // The lineage, the generation and the completion record.
        ("daemon_config", 3),
    ] {
        assert_eq!(daemon[table], expected, "{table}");
    }
    let run = records.lease_expiry.unwrap();
    assert!(run.current_lineage);
    assert_eq!(
        run.job,
        ExpiryJob {
            lineage: lineage.clone(),
            due_at: Some(AT + 10_000),
            submission: 4,
            pass_due: None,
            step: ExpiryStepKind::Complete,
            at: AT,
        }
    );
    assert_eq!(records.import, Some((completion("p"), legacy_files())));

    let other = env.storage.database_records(owner("other")).await.unwrap();
    assert_eq!(other.status.tasks, 3);
    assert_eq!(counts(&other.project_rows)["task_labels"], 5);
    assert_eq!(counts(&other.project_rows)["run_events"], 1);
    assert_eq!(counts(&other.project_rows)["import_manifest"], 0);
    assert_eq!(other.lease_expiry.unwrap().job.submission, 8);
    // Another project's import is not this one's.
    assert_eq!(other.import, None);
    // The daemon's facts are the same for both.
    assert_eq!(other.generation, records.generation);
    assert_eq!(other.daemon_rows, records.daemon_rows);
    env.storage.close().await.unwrap();
}

#[tokio::test]
async fn an_expiry_step_of_an_earlier_lineage_is_reported_as_history() {
    let env = Env::new();
    let earlier = "0".repeat(32);
    assert_ne!(env.lineage(), earlier);
    let raw = env.raw();
    install_jobs(&raw);
    raw.execute(
            "INSERT INTO maintenance_jobs(project_id,job,lineage,due_at,submission,step,pass_due,
                                          task_id,run_id,agent_id,epoch,effect,finding,at)
             VALUES('p','leases.expire',?1,50,2,'row',50,'task','run','agent',6,'cancel_owned',NULL,40)",
            [&earlier],
        )
        .unwrap();
    let run = env
        .storage
        .database_records(owner("p"))
        .await
        .unwrap()
        .lease_expiry
        .unwrap();
    assert!(!run.current_lineage);
    assert_eq!(run.job.lineage, earlier);
    assert_eq!(run.job.at, 40);
    assert_eq!(
        run.job.step,
        ExpiryStepKind::Row {
            task: "task".into(),
            run: "run".into(),
            agent: "agent".into(),
            epoch: 6,
            effect: ExpiryEffect::CancelOwned,
            finding: None,
        }
    );
    env.storage.close().await.unwrap();
}

#[tokio::test]
async fn anyone_but_the_owner_is_refused_before_anything_is_opened() {
    let env = Env::new();
    env.storage.close().await.unwrap();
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
            project: "p".into(),
            principal,
        };
        let refused = env.storage.database_records(caller).await;
        assert!(
            matches!(refused, Err(StoreError::Unrepresentable)),
            "{:?}",
            refused.err()
        );
    }
    // The owner reaches the closed storage and fails for that instead.
    let closed = env.storage.database_records(owner("p")).await;
    assert!(
        matches!(closed, Err(StoreError::Backend(_))),
        "{:?}",
        closed.err()
    );
}

#[tokio::test]
async fn a_damaged_or_unreadable_fact_refuses_the_whole_read() {
    let hash = "a".repeat(64);
    let record = serde_json::to_string(&completion("p")).unwrap();
    let elsewhere = serde_json::to_string(&completion("other")).unwrap();
    let state = legacy_files()[0].entity_id().unwrap();
    type Damage<'a> = Box<dyn Fn(&Connection) + 'a>;
    let generation = |value: String| -> Damage<'_> {
        Box::new(move |raw: &Connection| {
            raw.execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES('generation',?1,1)",
                [&value],
            )
            .unwrap();
        })
    };
    let cases: Vec<(&str, Damage<'_>)> = vec![
        (
            "generation of another shape",
            generation("synthetic".into()),
        ),
        ("overlong generation", generation(GENERATION.repeat(4))),
        (
            "expiry lineage",
            Box::new(|raw| {
                install_jobs(raw);
                completed_job(raw, "p", &"Z".repeat(32), 1, AT);
            }),
        ),
        (
            "record that is not JSON",
            Box::new(|raw| marker(raw, "p", "{")),
        ),
        (
            "record of another project",
            Box::new(|raw| marker(raw, "p", &elsewhere)),
        ),
        (
            "overlong record",
            Box::new(|raw| marker(raw, "p", &format!("{record}{}", " ".repeat(4096)))),
        ),
        (
            "record without its manifests",
            Box::new(|raw| marker(raw, "p", &record)),
        ),
        (
            "manifest without a record",
            Box::new(|raw| manifest(raw, "p", "legacy_file_v1", &state, &hash, AT)),
        ),
        (
            "manifest of another time",
            Box::new(|raw| {
                imported(raw, "p");
                raw.execute(
                    "UPDATE import_manifest SET imported_at=imported_at+1 WHERE entity_id=?1",
                    [&state],
                )
                .unwrap();
            }),
        ),
        (
            "manifest of an unknown file",
            Box::new(|raw| {
                imported(raw, "p");
                manifest(raw, "p", "legacy_file_v1", r#"["other.json",1]"#, &hash, AT);
            }),
        ),
        (
            "unfinished import",
            Box::new(|raw| {
                raw.execute(
                    "INSERT INTO daemon_config(key,value,revision) VALUES('import:p','{}',1)",
                    [],
                )
                .unwrap();
            }),
        ),
        (
            "missing table",
            Box::new(|raw| {
                raw.execute_batch("ALTER TABLE results RENAME TO fixture_results")
                    .unwrap();
            }),
        ),
    ];
    for (name, damage) in cases {
        let env = Env::new();
        env.storage.database_records(owner("p")).await.unwrap();
        damage(&env.raw());
        let refused = env.storage.database_records(owner("p")).await;
        assert!(
            matches!(refused, Err(StoreError::Backend(_))),
            "{name}: {:?}",
            refused.map(|records| records.import)
        );
        env.storage.close().await.unwrap();
    }
}
