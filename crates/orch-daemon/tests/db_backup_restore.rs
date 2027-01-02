//! A backup followed by a restore is one restorable point (G3, R75, R76): every
//! row, blob and repository, through the public `restore_offline` entry, on an
//! invented project in a temporary directory. No daemon runs and nothing is
//! dispatched. Linux, as the listener observation is.
//!
//! Rows, schema and blobs are taken from the source before the backup, and the
//! backup is held to them. The expected database is derived from that source and
//! the restore rules, never from the restored one. Only the values the restore
//! makes up (lineage, generation and its stamp time) are read from its outcome
//! or bounded by the clock.
#![cfg(target_os = "linux")]

#[path = "db_backup_restore/carried.rs"]
mod carried;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::finish::{RunFinish, RunOutcome, TaskFinish, TotalsDelta};
use orch_core::store::intents::IntentPayload;
use orch_core::store::leases::restart::{PeerReservation, ReservationClose};
use orch_core::store::leases::{ClaimedRunOutcome, Lease};
use orch_core::store::retries::Retry;
use orch_core::store::{
    Caller, Entity, EntityKind, Lane, Principal, Record, StorageExt, StoreError,
};
use orch_daemon::{OfflinePlace, RestoreOutcome, RestoreRequest, restore_offline};
use orch_domain::{Run, RunStatus, TaskStatus};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionHandle, ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions,
    Synchronous, migrations::migrate, open_connection,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Twenty-one characters, as a stored generation is.
const GENERATION: &str = "synthetic-generation1";
const STAMP: &str = "2026-01-01T00:00:00.000Z";
const NOW: i64 = 1_767_225_600_000;
/// What R41 writes on a run whose process is gone.
const CLOSED: &str = "supervised process ended; finish requires recovery";
/// Longer than the 64 KiB that stays inline, so each is stored as a blob.
const BIG: usize = 70_000;

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: STAMP.into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// The mode is set again, whatever the runner's umask is.
fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("a fixture's mode");
}

fn private_dir(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("a synthetic directory");
    set_mode(path, 0o700);
}

fn task(id: &str, description: &str, status: &str, assignee: Option<&str>) -> Entity {
    Entity::Task(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "Invented task", "description": description, "status": status,
            "priority": 2, "labels": [], "assignee": assignee, "attempts": 1, "max_attempts": 3,
            "workspace_mode": "shared", "created_at": STAMP, "updated_at": STAMP
        }))
        .expect("a valid invented task"),
    ))
}

fn agent(id: &str, current: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "shell", "status": "running", "autonomous": true,
            "current_task": current, "config": {"command": "/synthetic/never-run"},
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0}
        }))
        .expect("a valid invented agent"),
    ))
}

fn run(id: &str, task: &str, agent: &str) -> Run {
    serde_json::from_value(json!({
        "id": id, "task_id": task, "agent_id": agent, "attempt": 1, "status": "preparing",
        "started_at": STAMP, "workspace_path": "", "prompt": ""
    }))
    .expect("a valid invented run")
}

fn now_ms() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970");
    i64::try_from(since.as_millis()).expect("milliseconds that fit")
}

fn hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A value as [`Database`] holds it: its storage class and its SQL literal.
fn text(value: &str) -> String {
    format!("text:'{}'", value.replace('\'', "''"))
}

fn integer(value: i64) -> String {
    format!("integer:{value}")
}

fn null() -> String {
    "null:NULL".into()
}

fn untext(value: &str) -> String {
    value
        .strip_prefix("text:'")
        .and_then(|value| value.strip_suffix('\''))
        .unwrap_or_else(|| panic!("not a text: {value}"))
        .replace("''", "'")
}

fn number(value: &str) -> i64 {
    value
        .strip_prefix("integer:")
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("not an integer: {value}"))
}

type Row = BTreeMap<String, String>;
/// Rows by the values of their primary key.
type Table = BTreeMap<Vec<String>, Row>;

#[derive(Debug, Clone, PartialEq)]
struct Database {
    version: i64,
    schema: Vec<String>,
    tables: BTreeMap<String, Table>,
}

fn strings(conn: &ConnectionHandle<'_>, sql: &str) -> Vec<String> {
    conn.prepare(sql)
        .expect("a query")
        .query_map([], |row| row.get(0))
        .expect("rows")
        .collect::<Result<_, _>>()
        .expect("texts")
}

fn read(conn: &ConnectionHandle<'_>) -> Database {
    let version = conn
        .query_row("PRAGMA user_version", [], |row| row.get(0))
        .expect("the schema version");
    let schema = strings(
        conn,
        "SELECT type||' '||name||' '||tbl_name||' '||coalesce(sql,'') FROM sqlite_schema
         ORDER BY type, name",
    );
    let mut tables = BTreeMap::new();
    for name in strings(conn, "SELECT name FROM sqlite_schema WHERE type='table'") {
        let columns = strings(
            conn,
            &format!("SELECT name FROM pragma_table_info('{name}') ORDER BY cid"),
        );
        let mut key = strings(
            conn,
            &format!("SELECT name FROM pragma_table_info('{name}') WHERE pk>0 ORDER BY pk"),
        );
        if key.is_empty() {
            key = columns.clone();
        }
        // `quote` ends a text at its first NUL, so such a text is read as the
        // hex of all its bytes.
        let select = columns
            .iter()
            .map(|c| {
                format!(
                    "typeof(\"{c}\")||':'||CASE WHEN typeof(\"{c}\")='text'
                     AND instr(CAST(\"{c}\" AS BLOB),x'00')>0 THEN hex(\"{c}\")
                     ELSE quote(\"{c}\") END"
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let mut statement = conn
            .prepare(&format!("SELECT {select} FROM \"{name}\""))
            .expect("a query");
        let rows = statement
            .query_map([], |row| {
                columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| Ok((c.clone(), row.get(i)?)))
                    .collect()
            })
            .expect("rows");
        let mut table = Table::new();
        for row in rows {
            let row: Row = row.expect("a row");
            let at = key.iter().map(|c| row[c].clone()).collect();
            assert!(table.insert(at, row).is_none(), "{name} repeats a key");
        }
        tables.insert(name, table);
    }
    Database {
        version,
        schema,
        tables,
    }
}

/// A database outside the data directory, read from a copy so that the original
/// is not written.
fn read_copy(source: &Path, scratch: &Path) -> Database {
    let data = DataDir::acquire(scratch, &holder()).expect("a new directory");
    for (from, to) in [("orch.db", "orch.db"), ("orch.db-wal", "orch.db-wal")] {
        let from = source.join(from);
        if from.exists() {
            let to = data.database_path().with_file_name(to);
            fs::copy(from, &to).expect("a copy");
            set_mode(&to, 0o600);
        }
    }
    let conn =
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).expect("a connection");
    read(&conn)
}

/// Everything below `root`, each file with the SHA-256 of its bytes and each
/// directory with none.
fn tree(root: &Path) -> BTreeMap<PathBuf, Option<String>> {
    fn walk(root: &Path, at: &Path, found: &mut BTreeMap<PathBuf, Option<String>>) {
        for entry in fs::read_dir(at).expect("a directory") {
            let path = entry.expect("an entry").path();
            let name = path.strip_prefix(root).expect("a child").to_owned();
            if path.is_dir() {
                found.insert(name, None);
                walk(root, &path, found);
            } else {
                found.insert(name, Some(hex(&fs::read(&path).expect("a file"))));
            }
        }
    }
    let mut found = BTreeMap::new();
    walk(root, root, &mut found);
    found
}

/// The blob files alone, each held to its own name.
fn blobs(root: &Path) -> BTreeMap<PathBuf, String> {
    tree(&root.join("sha256"))
        .into_iter()
        .filter_map(|(path, hash)| hash.map(|hash| (path, hash)))
        .inspect(|(path, hash)| {
            assert_eq!(
                path.file_name().and_then(|n| n.to_str()),
                Some(hash.as_str())
            );
        })
        .collect()
}

struct Project {
    base: PathBuf,
    _temp: tempfile::TempDir,
}

impl Project {
    fn data(&self) -> PathBuf {
        self.base.join("data")
    }

    fn open(&self) -> (SqliteStorage, Arc<DataDir>) {
        let data = Arc::new(DataDir::acquire(&self.data(), &holder()).expect("the directory"));
        let storage =
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("the storage");
        (storage, data)
    }

    fn live(&self) -> Database {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        read(&conn)
    }

    async fn restore(&self, backup: &Path) -> RestoreOutcome {
        let place = OfflinePlace {
            project: self.base.join("project"),
            data_home: self.base.join("home"),
            data_dir: Some(self.data()),
            tmp_dir: self.base.join("tmp"),
            socket: None,
        };
        let request = RestoreRequest::Restore {
            backup: backup.to_owned(),
            yes: true,
            stop_runs: false,
            assume_stopped: Vec::new(),
        };
        restore_offline(place, request, &mut |_| Ok(true)).await
    }

    /// A restore refuses to replace a database with an open peer reservation,
    /// so the live open one is closed after the backup, which keeps it open.
    fn close_reservation(&self) {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).expect("a writer");
        let closed = conn
            .execute(
                "UPDATE peer_reservations SET state='closed' WHERE state<>'closed'",
                [],
            )
            .expect("the synthetic closure");
        assert_eq!(closed, 1);
    }

    /// A migrated data directory that holds the project row and no work.
    fn empty() -> Self {
        let temp = tempfile::tempdir().expect("a temporary directory");
        let base = temp.path().canonicalize().expect("its canonical path");
        set_mode(&base, 0o700);
        let directory = base.join("project");
        private_dir(&directory);
        private_dir(&directory.join(".orchestry"));
        fs::write(directory.join(".orch-project"), b"p\n").expect("the pointer file");
        set_mode(&directory.join(".orch-project"), 0o600);

        let project = Self { base, _temp: temp };
        let data = Arc::new(DataDir::acquire(&project.data(), &holder()).expect("a new directory"));
        let mut conn =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).expect("a writer");
        migrate(&data, &mut conn).expect("the schema");
        conn.execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .expect("the project row");
        conn.execute(
            "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)",
            [directory.to_str().expect("a text path")],
        )
        .expect("the recorded directory");
        drop(conn);
        drop(data);
        project
    }

    /// Two leased attempts, one local with its restart binding and one of a peer
    /// with its open reservation, beside a finished peer attempt with its closed
    /// reservation, a large unleased task, two pending intents and dispatch
    /// saved on.
    async fn new() -> Self {
        let project = Self::empty();
        let (storage, data) = project.open();
        let (local, session) = storage
            .transaction(caller(), Lane::Claims, |unit| {
                unit.create(task("tsk_local", "", "in_progress", Some("agt_local")))?;
                unit.create(agent("agt_local", "tsk_local"))?;
                unit.create(task("tsk_peer", "", "in_progress", Some("agt_peer")))?;
                unit.create(task("tsk_big", &"a".repeat(BIG), "todo", None))?;
                unit.create(task("tsk_done", "", "in_progress", Some("agt_done")))?;

                let mut claim = |id: &str, task: &str, agent: &str| -> Result<Lease, StoreError> {
                    match unit.allocate_claimed_run(run(id, task, agent), NOW)? {
                        ClaimedRunOutcome::Granted { lease, .. } => Ok(lease),
                        ClaimedRunOutcome::Held(held) => panic!("held by {held:?}"),
                    }
                };
                let local = claim("run_local", "tsk_local", "agt_local")?;
                let peer = claim("run_peer", "tsk_peer", "agt_peer")?;
                let done = claim("run_done", "tsk_done", "agt_done")?;

                let session = unit.begin_restart_session()?;
                // The earlier attempt: reserved, finished and closed by the
                // product's own writers, so the backup holds a closed row.
                let finished = PeerReservation {
                    lease: done.clone(),
                    session: session.sequence,
                    controller_id: "synthetic-controller".into(),
                    alias: "synthetic-done-peer".into(),
                    execution_key: "synthetic-done-execution".into(),
                };
                unit.reserve_peer(&session, &finished)?;
                let Some(Record {
                    entity: Entity::Task(mut next),
                    revision,
                    ..
                }) = unit.get(EntityKind::Task, "tsk_done")?
                else {
                    panic!("the finished task is missing");
                };
                next.status = TaskStatus::Done;
                let closed = unit.close_peer(
                    &session,
                    &finished,
                    &RunFinish {
                        run: done.run,
                        lineage: done.lineage,
                        epoch: done.epoch,
                        outcome: RunOutcome {
                            status: RunStatus::Succeeded,
                            finished_at: STAMP.into(),
                            error: None,
                            error_kind: None,
                            tokens: None,
                        },
                        usage: Default::default(),
                        result: None,
                        task: Some(TaskFinish {
                            next: *next,
                            expected: revision,
                        }),
                        agent: None,
                        retry: None,
                        totals: TotalsDelta {
                            runs: 1,
                            tasks_completed: 1,
                            ..Default::default()
                        },
                        remove_workspace: false,
                    },
                    NOW,
                )?;
                assert!(matches!(closed, ReservationClose::Settled(_)), "{closed:?}");
                unit.reserve_peer(
                    &session,
                    &PeerReservation {
                        lease: peer.clone(),
                        session: session.sequence,
                        controller_id: "synthetic-controller".into(),
                        alias: "synthetic-peer".into(),
                        execution_key: "synthetic-execution".into(),
                    },
                )?;
                unit.put_retry(&Retry {
                    task: "tsk_local".into(),
                    attempt: 1,
                    due_at: NOW,
                    error: "invented prior failure".into(),
                })?;
                unit.add_intent(
                    &IntentPayload::ProcessStop {
                        run: "run_local".into(),
                    },
                    NOW,
                )?;
                unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: "tsk_big".into(),
                    },
                    NOW,
                )?;
                Ok((local, session.sequence))
            })
            .await
            .expect("the invented work");
        storage
            .saved_dispatch(caller())
            .expect("the owner's saved state")
            // Storage alone: no engine exists that could give work out.
            .save(true)
            .await
            .expect("dispatch saved on");
        storage.close().await.expect("a closed storage");
        drop(data);

        // The product binds only what a running supervisor has verified, and
        // none runs here, so the local attempt's binding is written directly.
        let data = DataDir::acquire(&project.data(), &holder()).expect("the data directory");
        let conn =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).expect("a writer");
        let evidence = json!({
            "kind": "local", "boot_id": "synthetic-boot", "pid": 1, "start_ticks": 1
        })
        .to_string();
        let written = conn
            .execute(
                "INSERT INTO restart_bindings(project_id,task_id,agent_id,run_id,lineage,epoch,
                     expires_at,session,evidence)
                 SELECT project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,?1,?2
                 FROM leases WHERE task_id=?3",
                (session, evidence, &local.task),
            )
            .expect("the synthetic binding");
        assert_eq!(written, 1);
        drop(conn);
        drop(data);
        project
    }
}

/// The peer reservation of `task`, which has exactly one.
fn reservation_of<'a>(database: &'a Database, task: &str) -> &'a Row {
    let mut found = database.tables["peer_reservations"]
        .values()
        .filter(|row| row["task_id"] == text(task));
    let row = found.next().expect("a reservation");
    assert!(found.next().is_none(), "two reservations of {task}");
    row
}

/// The one row of `table` whose columns hold these values.
fn row<'a>(database: &'a mut Database, table: &str, wanted: &[(&str, String)]) -> &'a mut Row {
    let mut found = database
        .tables
        .get_mut(table)
        .unwrap_or_else(|| panic!("no table {table}"))
        .values_mut()
        .filter(|row| wanted.iter().all(|(c, v)| row.get(*c) == Some(v)));
    let row = found.next().unwrap_or_else(|| panic!("no row in {table}"));
    assert!(found.next().is_none(), "two rows in {table}");
    row
}

fn set(row: &mut Row, column: &str, value: String) {
    let old = row.insert(column.into(), value);
    assert!(old.is_some(), "no column {column}");
}

fn bump(row: &mut Row) {
    let next = number(&row["revision"]) + 1;
    set(row, "revision", integer(next));
}

/// Apply `change` to the expected detail document and require the restored one
/// to hold exactly that, with its own length and hash. The stored text is then
/// taken over, as the order of its keys is not part of the rule.
fn detail(
    expected: &mut Database,
    restored: &Database,
    table: &str,
    wanted: &[(&str, String)],
    change: impl FnOnce(&mut serde_json::Map<String, Value>),
) {
    let mut restored = restored.clone();
    let actual = row(&mut restored, table, wanted).clone();
    let target = row(expected, table, wanted);
    let parse = |row: &Row| -> Value {
        serde_json::from_str(&untext(&row["detail"])).expect("a detail document")
    };
    let mut document = parse(target);
    change(document.as_object_mut().expect("an object"));
    assert_eq!(parse(&actual), document, "{table}");
    let stored = untext(&actual["detail"]);
    set(target, "detail", actual["detail"].clone());
    set(
        target,
        "detail_bytes",
        integer(i64::try_from(stored.len()).expect("a short document")),
    );
    set(target, "detail_sha256", text(&hex(stored.as_bytes())));
}

/// What a restore may change in the `source` of its backup, by the rules of R77,
/// R100, R41, R44 and E854, and nothing else.
fn expected(
    source: &Database,
    restored: &Database,
    lineage: &str,
    generation: &str,
    at: i64,
) -> Database {
    let mut expected = source.clone();
    let key = |key: &str| [("key", text(key))];

    let stored = row(&mut expected, "daemon_config", &key("lineage"));
    set(stored, "value", text(lineage));
    bump(stored);
    let config = expected.tables.get_mut("daemon_config").expect("the table");
    let before = config
        .get(&vec![text("generation")])
        .map_or(0, |row| number(&row["revision"]));
    config.insert(
        vec![text("generation")],
        Row::from([
            ("key".into(), text("generation")),
            ("value".into(), text(generation)),
            ("revision".into(), integer(before + 1)),
        ]),
    );
    let switch = row(&mut expected, "daemon_config", &key("dispatch"));
    set(switch, "value", text("off"));
    bump(switch);
    let config = expected.tables.get_mut("daemon_config").expect("the table");
    let origin = vec![text("dispatch-reason")];
    assert!(
        !config.contains_key(&origin),
        "saved on, so without a reason"
    );
    config.insert(
        origin,
        Row::from([
            ("key".into(), text("dispatch-reason")),
            ("value".into(), text("restore")),
            ("revision".into(), integer(1)),
        ]),
    );

    // R100: every lease ends and no binding or open reservation is left.
    for table in ["leases", "restart_bindings"] {
        let rows = expected.tables.get_mut(table).expect(table);
        assert!(!rows.is_empty(), "{table} was not seeded");
        rows.clear();
    }
    for table in ["retry_queue", "retry_blob_refs"] {
        expected
            .tables
            .get_mut(table)
            .expect(table)
            .retain(|_, row| row["task_id"] != text("tsk_local"));
    }
    let reservation = row(
        &mut expected,
        "peer_reservations",
        &[("task_id", text("tsk_peer"))],
    );
    assert_ne!(reservation["state"], text("closed"));
    set(reservation, "state", text("closed"));
    let stop = row(&mut expected, "intents", &[("kind", text("process.stop"))]);
    assert_eq!(stop["done_at"], null());
    set(stop, "done_at", integer(at));

    let iso = iso_from_epoch_ms(at);
    for (id, task) in [("run_local", "tsk_local"), ("run_peer", "tsk_peer")] {
        let run = row(&mut expected, "runs", &[("id", text(id))]);
        set(run, "status", text("cancelled"));
        set(run, "finished_at", integer(at));
        set(run, "error", text(CLOSED));
        set(run, "error_form", integer(0));
        set(run, "error_sha256", null());
        set(run, "error_bytes", null());
        set(run, "error_kind", null());
        bump(run);
        let wanted = [("family", text("run")), ("entity_key", text(id))];
        detail(&mut expected, restored, "entity_details", &wanted, |run| {
            run.insert("status".into(), json!("cancelled"));
            run.insert("finished_at".into(), json!(iso));
            run.insert("error".into(), json!(CLOSED));
            run.remove("error_kind");
        });

        let closed = row(&mut expected, "tasks", &[("id", text(task))]);
        set(closed, "status", text("cancelled"));
        set(closed, "updated_at", integer(at));
        bump(closed);
        let wanted = [("task_id", text(task))];
        detail(&mut expected, restored, "task_details", &wanted, |task| {
            task.insert("status".into(), json!("cancelled"));
            task.insert("updated_at".into(), json!(iso));
        });
    }

    let freed = row(&mut expected, "agents", &[("id", text("agt_local"))]);
    set(freed, "status", text("idle"));
    set(freed, "current_task", null());
    set(freed, "current_task_form", integer(0));
    set(freed, "current_task_sha256", null());
    set(freed, "current_task_bytes", null());
    bump(freed);
    let wanted = [("family", text("agent")), ("entity_key", text("agt_local"))];
    detail(
        &mut expected,
        restored,
        "entity_details",
        &wanted,
        |agent| {
            agent.insert("status".into(), json!("idle"));
            agent.remove("current_task");
        },
    );
    expected
}

#[tokio::test]
async fn backup_then_restore_round_trips_database_blobs_and_repos() {
    let project = Project::new().await;
    let data = project.data();

    // The source as it stands before anything copies it.
    let source = project.live();
    let source_blobs = blobs(&data.join("blobs"));
    assert!(!source_blobs.is_empty(), "no blob in the source");
    let finished_reservation = reservation_of(&source, "tsk_done").clone();
    assert_eq!(finished_reservation["state"], text("closed"));
    assert_ne!(reservation_of(&source, "tsk_peer")["state"], text("closed"));

    let (storage, lock) = project.open();
    let worker = storage.clone();
    let made = tokio::task::spawn_blocking(move || {
        worker.backup(caller(), &DeletionExclusion::default(), GENERATION)
    })
    .await
    .expect("the backup's thread")
    .expect("a full backup");
    let backup = data.join("backups").join(made);
    // Written after the backup: a restore takes all of it away.
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            unit.create(task("tsk_later", &"b".repeat(BIG), "todo", None))?;
            Ok(())
        })
        .await
        .expect("a later task");
    storage.close().await.expect("a closed storage");
    drop(lock);

    let saved = read_copy(&backup, &project.base.join("read-backup"));
    assert_eq!(saved.version, source.version);
    assert_eq!(saved.schema, source.schema);
    // Both directions, table by table, so a failure names one.
    assert_eq!(
        saved.tables.keys().collect::<Vec<_>>(),
        source.tables.keys().collect::<Vec<_>>()
    );
    for (name, table) in &source.tables {
        assert_eq!(&saved.tables[name], table, "{name} in the backup");
    }
    assert_eq!(blobs(&backup.join("blobs")), source_blobs);
    let replaced_blobs = blobs(&data.join("blobs"));
    assert!(replaced_blobs.len() > source_blobs.len(), "no later blob");
    assert_eq!(tree(&backup.join("repos")), BTreeMap::new());

    let open = project.live();
    let refused = project.restore(&backup).await;
    assert_eq!(refused.exit_code, 1, "{}", refused.detail);
    assert!(
        refused.detail.contains("open peer reservation"),
        "{}",
        refused.detail
    );
    assert_eq!(project.live(), open, "a refusal changes no row");
    project.close_reservation();
    let replaced = project.live();
    let later = |database: &Database| {
        database.tables["tasks"]
            .values()
            .any(|row| row["id"] == text("tsk_later"))
    };
    assert!(later(&replaced) && !later(&source));

    let started = now_ms();
    let outcome = project.restore(&backup).await;
    let finished = now_ms();
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    assert_eq!(outcome.ended_leases, Some(2));
    let lineage = outcome.lineage.expect("a new lineage");
    let generation = outcome.generation.expect("a new generation");
    assert_ne!(generation, GENERATION);

    let restored = project.live();
    let mut probe = restored.clone();
    let stop = row(&mut probe, "intents", &[("kind", text("process.stop"))]);
    let at = number(&stop["done_at"]);
    assert!(
        (started..=finished).contains(&at),
        "the stamp {at} is outside {started}..={finished}"
    );

    assert_eq!(
        reservation_of(&restored, "tsk_done"),
        &finished_reservation,
        "an already closed reservation is kept byte for byte"
    );
    let expected = expected(&source, &restored, &lineage, &generation, at);
    assert_eq!(restored.version, expected.version);
    assert_eq!(restored.schema, expected.schema);
    // Both directions, table by table, so a failure names one.
    assert_eq!(
        restored.tables.keys().collect::<Vec<_>>(),
        expected.tables.keys().collect::<Vec<_>>()
    );
    for (name, table) in &expected.tables {
        assert_eq!(&restored.tables[name], table, "{name}");
    }

    assert_eq!(blobs(&data.join("blobs")), source_blobs);
    assert_eq!(tree(&data.join("repos")), BTreeMap::new());
    // Taking the data directory's lock makes empty directories, so no file is
    // what empty means.
    let spool = tree(&data.join("spool"));
    assert!(spool.values().all(Option::is_none), "{spool:?}");
    assert_eq!(
        fs::read_to_string(data.join("generation")).expect("the generation file"),
        generation
    );

    // The replaced state is kept, with what the restore took away.
    let kept = data
        .join("backups")
        .join(outcome.pre_restore.expect("the replaced state"));
    assert_eq!(read_copy(&kept, &project.base.join("read-kept")), replaced);
    assert_eq!(blobs(&kept.join("blobs")), replaced_blobs);
}
