//! The record, orphan, fold-key, registration and blob-byte checks of R73.

use std::{collections::BTreeMap, fs, path::Path};

use orch_core::store::Entity;
use rusqlite::{
    params,
    trace::{TraceEvent, TraceEventCodes},
};
use serde_json::{Value, json};

use super::super::super::{
    agent_team_run, cctg, retry_message::Messages, task_sql::TaskSql, task_sql::writes::TaskWrite,
};
use super::*;
use crate::blob::BlobHash;

fn value<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn task(id: &str) -> orch_domain::Task {
    value(json!({
        "id": id, "title": "sample", "description": "", "status": "todo", "priority": 1,
        "labels": ["b", "a"], "depends_on": [],
        "created_at": "2026-11-20T10:00:00.000Z", "updated_at": "2026-11-20T10:00:00.000Z",
        "attempts": 0, "max_attempts": 3
    }))
}

/// One record of every family that the walk reads, written by the product.
fn seed(data: &DataDir, tasks: &[&str]) {
    let mut conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let principal = owner().principal;
    let caller = owner();
    let tx = conn.transaction().unwrap();
    let mut write = TaskWrite::new(
        TaskSql {
            tx: &tx,
            project: "p",
            state: FailureState::new(),
            source: FailureSource::Writer,
            disk: &disk,
        },
        &principal,
    );
    for id in tasks {
        write.create(task(id)).unwrap();
    }
    let mut natives = agent_team_run::NativeSql::new(&tx, &disk, "p", 0);
    for entity in [
        Entity::Agent(Box::new(value(json!({
            "id": "agent", "name": "agent", "adapter": "codex", "config": {}, "status": "idle",
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0}
        })))),
        Entity::Team(Box::new(value(json!({
            "id": "team", "name": "team", "status": "active",
            "members": [{"agent_id": "agent", "role": "lead", "joined_at": "opaque"}],
            "task_pool": ["a"], "lead_agent_id": "agent", "created_at": "opaque",
            "updated_at": "2026-11-20T10:00:00.000Z", "config": {"auto_claim": false}
        })))),
        Entity::Run(Box::new(value(json!({
            "id": "run", "task_id": "a", "agent_id": "agent", "attempt": 1,
            "status": "succeeded", "started_at": "2026-11-20T10:00:00.000Z",
            "finished_at": "2026-11-20T10:01:00.000Z",
            "workspace_path": "/synthetic", "prompt": "prompt",
            "tokens": {"input": 4242, "output": 2, "reasoning": 0, "cache_read": 0,
                       "cache_write": 0, "total": 4244}
        })))),
    ] {
        natives.create(entity).unwrap();
    }
    let mut others = cctg::NativeSql::new(&tx, &disk, "p", Some(&principal), 0);
    for entity in [
        Entity::Context(value(json!({
            "key": "context", "value": "v",
            "created_at": "2026-11-20T10:00:00.000Z", "updated_at": "2026-11-20T10:00:00.000Z"
        }))),
        Entity::Config(value(json!({"key": "config", "value": "1"}))),
        Entity::Template(value(json!({"name": "template", "body": "b"}))),
        Entity::Goal(Box::new(value(json!({
            "id": "goal", "title": "t", "description": "d", "status": "active",
            "created_at": "2026-11-20T10:00:00.000Z"
        })))),
    ] {
        others.create(entity).unwrap();
    }
    Messages::new(&tx, &caller, &disk)
        .create(
            &value(json!({
                "id": "message", "channel": "direct", "from_agent_id": "agent",
                "to_agent_id": "agent", "subject": "s", "body": "b",
                "created_at": "2026-11-20T10:00:00.000Z", "status": "pending"
            })),
            0,
        )
        .unwrap();
    tx.commit().unwrap();
}

fn check(data: &DataDir, blobs: bool, failure: &FailureState) -> Report {
    let active = ActiveReads::default();
    let caller = owner();
    let mut options = request(&caller, failure, &active, IntegrityMode::Full);
    options.blobs = blobs;
    verify(data, &options)
}

#[track_caller]
fn assert_complete(report: &Report) {
    assert_eq!(report.pending, []);
    assert_eq!(report.stop, None);
}

fn id(value: &str) -> Name {
    Name::Id(value.into())
}

/// Puts `text` in place of a stored inline detail, with its own length and
/// digest unless `digest` names another.
fn put_detail(conn: &Connection, table: &str, key: &str, id: &str, text: &str, digest: &str) {
    let changed = conn
        .execute(
            &format!(
                "UPDATE {table} SET detail=?1,detail_bytes=?2,detail_sha256=?3 WHERE {key}=?4"
            ),
            params![text, text.len() as i64, digest, id],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

fn detail_of(conn: &Connection, table: &str, key: &str, id: &str) -> String {
    conn.query_row(
        &format!("SELECT detail FROM {table} WHERE {key}=?1"),
        [id],
        |row| row.get(0),
    )
    .unwrap()
}

fn stale(conn: &Connection, table: &str, key: &str, id: &str) {
    let text = detail_of(conn, table, key, id);
    let other = BlobHash::of(b"another value").to_string();
    put_detail(conn, table, key, id, &text, &other);
}

#[test]
fn every_check_finishes_on_a_healthy_database() {
    let (_temp, data) = database();
    seed(&data, &["a", "b"]);
    for blobs in [false, true] {
        let failure = FailureState::new();
        let report = check(&data, blobs, &failure);
        assert_eq!(report.findings.items, [], "blobs: {blobs}");
        assert_complete(&report);
        assert!(failure.failure().is_none());
    }
}

#[test]
fn every_corrupt_task_is_named_beside_a_healthy_alternate_form() {
    let (_temp, data) = database();
    seed(&data, &["a", "b", "c", "d"]);
    let conn = writer(&data.database_path());
    // The same value in another valid spelling, with its own length and digest.
    let stored = detail_of(&conn, "task_details", "task_id", "a");
    let spelled =
        serde_json::to_string_pretty(&serde_json::from_str::<Value>(&stored).unwrap()).unwrap();
    assert_ne!(spelled, stored);
    put_detail(
        &conn,
        "task_details",
        "task_id",
        "a",
        &spelled,
        &BlobHash::of(spelled.as_bytes()).to_string(),
    );
    stale(&conn, "task_details", "task_id", "b");
    conn.execute("DELETE FROM task_details WHERE task_id='c'", [])
        .unwrap();
    conn.execute(
        "DELETE FROM task_labels WHERE task_id='d' AND label='a'",
        [],
    )
    .unwrap();
    drop(conn);
    let failure = FailureState::new();
    let report = check(&data, false, &failure);
    assert_eq!(
        report.findings.items,
        [
            Finding::InvalidTaskRecord { task: id("b") },
            Finding::InvalidTaskRecord { task: id("c") },
            Finding::InvalidTaskRecord { task: id("d") },
        ]
    );
    assert_complete(&report);
    let latched = failure.failure().expect("a corrupt live task latches");
    assert_eq!(latched.source, FailureSource::Tool);
}

#[test]
fn every_corrupt_task_is_named_across_pages_after_the_live_writer_latches() {
    let (_temp, data) = database();
    let page = usize::from(super::super::records::TASK_PAGE_SIZE);
    let ids: Vec<_> = (0..2 * page + 2).map(|n| format!("task-{n:04}")).collect();
    // Insert in reverse ID order so a rowid cursor cannot stand in for ID order.
    create_tasks(&data, ids.iter().rev().map(|id| task(id)).collect());
    let conn = writer(&data.database_path());
    let alternate = &ids[page];
    let canonical = detail_of(&conn, "task_details", "task_id", alternate);
    let spelled = respelled(&canonical);
    assert_ne!(canonical, spelled);
    put_detail(
        &conn,
        "task_details",
        "task_id",
        alternate,
        &spelled,
        &digest_of(&spelled),
    );
    let corrupt = [0, page - 1, page + 1, 2 * page - 1, 2 * page, 2 * page + 1];
    for index in corrupt {
        stale(&conn, "task_details", "task_id", &ids[index]);
    }
    drop(conn);

    let failure = FailureState::new();
    let active = ActiveReads::default();
    let page_opens = Arc::new(Mutex::new(Vec::new()));
    let seen = page_opens.clone();
    let observed_failure = failure.clone();
    let (report, read) = run(
        &data,
        &request(&owner(), &failure, &active, IntegrityMode::Full),
        || {
            let mut reader = open_reader(&data)?;
            reader.trace_v2(
                TraceEventCodes::SQLITE_TRACE_STMT,
                Some(move |event: TraceEvent<'_>| {
                    if let TraceEvent::Stmt(_, sql) = event
                        && sql.starts_with("SELECT CASE WHEN octet_length(id) <= ")
                    {
                        seen.lock()
                            .expect("page observations")
                            .push(observed_failure.fatal_observations());
                    }
                }),
            )?;
            Ok(reader)
        },
        |_| panic!("a live fatal observation suppresses the follow-on read"),
    );
    assert!(read.is_none());
    assert_complete(&report);
    assert_eq!(
        report.findings.items,
        corrupt.map(|index| Finding::InvalidTaskRecord {
            task: id(&ids[index]),
        })
    );
    assert_eq!(failure.fatal_observations(), corrupt.len() as u64);
    // Each page after the first starts with the preceding faults already latched.
    assert_eq!(*page_opens.lock().expect("page observations"), [0, 2, 4]);
    assert_eq!(
        failure
            .failure()
            .expect("the first corrupt Task latches")
            .source,
        FailureSource::Tool
    );
}

/// Reverses every object's member order at every depth. Array order is typed data.
fn reversed(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .rev()
                .map(|(key, value)| (key.clone(), reversed(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(reversed).collect()),
        other => other.clone(),
    }
}

/// The same value in a valid spelling that the writer never emits.
fn respelled(canonical: &str) -> String {
    let value: Value = serde_json::from_str(canonical).unwrap();
    serde_json::to_string_pretty(&reversed(&value)).unwrap()
}

fn digest_of(text: &str) -> String {
    BlobHash::of(text.as_bytes()).to_string()
}

fn create_tasks(data: &DataDir, tasks: Vec<orch_domain::Task>) {
    let mut conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let principal = owner().principal;
    let tx = conn.transaction().unwrap();
    let mut write = TaskWrite::new(
        TaskSql {
            tx: &tx,
            project: "p",
            state: FailureState::new(),
            source: FailureSource::Writer,
            disk: &disk,
        },
        &principal,
    );
    for task in tasks {
        write.create(task).unwrap();
    }
    tx.commit().unwrap();
}

/// The stored whole detail of a task, whether inline or in one object.
fn whole_detail(data: &DataDir, conn: &Connection, id: &str) -> String {
    let inline: Option<String> = conn
        .query_row(
            "SELECT detail FROM task_details WHERE task_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    inline.unwrap_or_else(|| {
        let hash: String = conn
            .query_row(
                "SELECT sha256 FROM task_blob_refs WHERE task_id=?1 AND locator=''",
                [id],
                |row| row.get(0),
            )
            .unwrap();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        String::from_utf8(disk.get(&hash.parse().unwrap()).unwrap()).unwrap()
    })
}

/// Puts `text` in one object as the task's whole detail, under `digest`.
fn put_aggregate(data: &DataDir, conn: &Connection, id: &str, text: &str, digest: &str) {
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let hash = disk.put(text.as_bytes()).unwrap().to_string();
    let size = text.len() as i64;
    conn.execute(
        "INSERT OR IGNORE INTO blobs VALUES ('p',?1,?2,'disk',0,NULL)",
        params![hash, size],
    )
    .unwrap();
    conn.execute(
        "DELETE FROM task_blob_refs WHERE task_id=?1 AND locator=''",
        [id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO task_blob_refs VALUES ('p',?1,'',0,?2,?3)",
        params![id, hash, size],
    )
    .unwrap();
    let changed = conn
        .execute(
            "UPDATE task_details SET detail=NULL,detail_bytes=?1,detail_sha256=?2
             WHERE task_id=?3",
            params![size, digest, id],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

/// V-1 to V-4: other member order, tags, whitespace and escapes, other aggregate
/// bytes, and a stored length that crosses 65,536 bytes.
#[test]
fn every_alternate_form_of_a_task_is_admitted_and_left_as_stored() {
    let (temp, data) = database();
    let mut tagged = task("tagged");
    tagged.description = "d".repeat(65537);
    let mut aggregate = task("aggregate");
    aggregate.labels = vec!["small".repeat(100); 200];
    let mut crossing = task("crossing");
    crossing.labels = (0..6000).map(|n| format!("{n:04}")).collect();
    create_tasks(&data, vec![task("spelled"), tagged, aggregate, crossing]);
    let conn = writer(&data.database_path());

    let canonical = whole_detail(&data, &conn, "spelled");
    let escaped = respelled(&canonical).replacen("\"sample\"", "\"\\u0073ample\"", 1);
    assert!(escaped.contains("\\u0073ample"), "{escaped}");
    put_detail(
        &conn,
        "task_details",
        "task_id",
        "spelled",
        &escaped,
        &digest_of(&escaped),
    );

    let canonical = whole_detail(&data, &conn, "tagged");
    let other = respelled(&canonical);
    assert!(
        other.contains("\"chunks\""),
        "the fixture has a tagged text"
    );
    put_detail(
        &conn,
        "task_details",
        "task_id",
        "tagged",
        &other,
        &digest_of(&other),
    );

    for id in ["aggregate", "crossing"] {
        let canonical = whole_detail(&data, &conn, id);
        let other = respelled(&canonical);
        assert_ne!(other, canonical);
        assert_eq!(canonical.len() > 65536, id == "aggregate", "{id}");
        assert!(other.len() > 65536, "{id}");
        put_aggregate(&data, &conn, id, &other, &digest_of(&other));
    }
    drop(conn);

    let before = files(temp.path());
    let failure = FailureState::new();
    let report = check(&data, false, &failure);
    assert_eq!(report.findings.items, []);
    assert_complete(&report);
    assert!(failure.failure().is_none());
    assert_eq!(files(temp.path()), before);
}

/// V-5 and V-6: a stale length, a digest that is not one and a stale whole
/// digest of an aggregate, each beside a healthy task.
#[test]
fn a_stale_length_digest_or_whole_digest_is_named_for_each_task() {
    let (_temp, data) = database();
    // Only an aggregate's length can be stale: the schema checks an inline one.
    let aggregate = |id| {
        let mut aggregate = task(id);
        aggregate.labels = vec!["small".repeat(100); 200];
        aggregate
    };
    create_tasks(
        &data,
        vec![aggregate("a"), task("b"), aggregate("c"), task("d")],
    );
    let conn = writer(&data.database_path());
    let changed = conn
        .execute(
            "UPDATE task_details SET detail_bytes=detail_bytes+1 WHERE task_id='a'",
            [],
        )
        .unwrap();
    assert_eq!(changed, 1);
    let stored = detail_of(&conn, "task_details", "task_id", "b");
    put_detail(
        &conn,
        "task_details",
        "task_id",
        "b",
        &stored,
        "not-a-digest",
    );
    let stored = whole_detail(&data, &conn, "c");
    put_aggregate(&data, &conn, "c", &respelled(&stored), &digest_of(&stored));
    drop(conn);
    let failure = FailureState::new();
    let report = check(&data, false, &failure);
    assert_eq!(
        report.findings.items,
        [
            Finding::InvalidTaskRecord { task: id("a") },
            Finding::InvalidTaskRecord { task: id("b") },
            Finding::InvalidTaskRecord { task: id("c") },
        ]
    );
    assert_complete(&report);
    assert_eq!(failure.failure().unwrap().source, FailureSource::Tool);
}

#[test]
fn rows_of_a_task_that_does_not_exist_are_named_as_orphans() {
    let (_temp, data) = database();
    seed(&data, &["a"]);
    let conn = writer(&data.database_path());
    conn.execute_batch(
        "INSERT INTO task_details SELECT project_id,'ghost',format,detail,detail_bytes,detail_sha256
           FROM task_details WHERE task_id='a';
         INSERT INTO task_labels VALUES ('p','labelled','x'),('p','labelled','y');
         INSERT INTO task_scopes VALUES ('p','scoped','x');
         INSERT INTO task_dependencies VALUES ('p','dependent','a');",
    )
    .unwrap();
    let blob = DiskBlobStore::open(data.root()).unwrap().put(b"x").unwrap();
    conn.execute(
        "INSERT INTO blobs VALUES ('p',?1,1,'disk',0,NULL)",
        [blob.to_string()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO task_blob_refs VALUES ('p','referred','/title',0,?1,1)",
        [blob.to_string()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO task_attachments VALUES ('p','attached','name',?1)",
        [blob.to_string()],
    )
    .unwrap();
    drop(conn);
    let failure = FailureState::new();
    let report = check(&data, false, &failure);
    assert_eq!(
        report.findings.items,
        [
            Finding::OrphanTaskDetail { task: id("ghost") },
            Finding::OrphanTaskBlobRef {
                task: id("referred")
            },
            Finding::OrphanMember {
                row: id("attached")
            },
            Finding::OrphanMember {
                row: id("dependent")
            },
            Finding::OrphanMember {
                row: id("labelled")
            },
            Finding::OrphanMember { row: id("scoped") },
        ]
    );
    assert_complete(&report);
    // An orphan is a fault to report, not a live record proved corrupt.
    assert!(failure.failure().is_none());
}

#[test]
fn every_corrupt_entity_record_and_entity_orphan_is_named() {
    let (_temp, data) = database();
    seed(&data, &["a"]);
    let conn = writer(&data.database_path());
    for id in [
        "agent", "team", "run", "context", "config", "template", "goal", "message",
    ] {
        stale(&conn, "entity_details", "entity_key", id);
    }
    conn.execute_batch(
        "INSERT INTO entity_details SELECT project_id,family,key_form,'ghost',format,detail,
           detail_bytes,detail_sha256 FROM entity_details WHERE family='goal';
         INSERT INTO team_members(team_id,role,joined_at_text,project_id,ordinal)
           VALUES ('gone','r','opaque','p',0);",
    )
    .unwrap();
    let blob = DiskBlobStore::open(data.root()).unwrap().put(b"x").unwrap();
    conn.execute(
        "INSERT INTO blobs VALUES ('p',?1,1,'disk',0,NULL)",
        [blob.to_string()],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO entity_blob_refs VALUES ('p','context',0,'lost','/value',0,?1,1)",
        [blob.to_string()],
    )
    .unwrap();
    drop(conn);
    let failure = FailureState::new();
    let report = check(&data, false, &failure);
    assert_eq!(
        report.findings.items,
        [
            Finding::InvalidEntityRecord { row: id("agent") },
            Finding::InvalidEntityRecord { row: id("team") },
            Finding::InvalidEntityRecord { row: id("run") },
            Finding::InvalidEntityRecord { row: id("context") },
            Finding::InvalidEntityRecord { row: id("config") },
            Finding::InvalidEntityRecord {
                row: id("template")
            },
            Finding::InvalidEntityRecord { row: id("goal") },
            Finding::InvalidEntityRecord { row: id("message") },
            Finding::OrphanEntityDetail { row: id("ghost") },
            Finding::OrphanEntityBlobRef { row: id("lost") },
            Finding::OrphanMember { row: id("gone") },
        ]
    );
    assert_complete(&report);
    assert!(failure.failure().is_some());
}

#[test]
fn a_missing_fold_index_and_each_shared_fold_key_are_named() {
    let (_temp, data) = database();
    seed(&data, &["a"]);
    let conn = writer(&data.database_path());
    conn.execute_batch(
        "DROP INDEX tasks_id_ascii_case;
         INSERT INTO tasks(project_id,id,title,description,status,priority,attempts,max_attempts,
           position,created_by_kind,created_at,updated_at,revision)
           SELECT project_id,'A',title,description,status,priority,attempts,max_attempts,
             position+1000,created_by_kind,created_at,updated_at,revision FROM tasks WHERE id='a';
         UPDATE counters SET value=value+1000 WHERE name='position:task';",
    )
    .unwrap();
    drop(conn);
    let report = check(&data, false, &FailureState::new());
    assert_eq!(
        report.findings.items,
        [
            Finding::MissingTaskFoldIndex {},
            Finding::DuplicateTaskFoldKey { task: id("A") },
            Finding::InvalidTaskRecord { task: id("A") },
        ]
    );
    assert_complete(&report);
}

#[test]
fn each_named_blob_without_a_registration_is_named_once() {
    let (_temp, data) = database();
    seed(&data, &["a"]);
    let conn = writer(&data.database_path());
    let hash = |text: &str| BlobHash::of(text.as_bytes()).to_string();
    // Two rows of one table and one of another name the first object.
    conn.execute(
        "INSERT INTO task_attachments VALUES ('p','a','one',?1),('p','a','two',?1)",
        [hash("shared")],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO entity_blob_refs VALUES ('p','config',0,'config','/value',0,?1,1)",
        [hash("shared")],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO task_blob_refs VALUES ('p','a','/title',0,?1,1)",
        [hash("task")],
    )
    .unwrap();
    conn.execute(
        "UPDATE runs SET prompt_sha256=?1",
        [hash("prompt of a run")],
    )
    .unwrap();
    drop(conn);
    let report = check(&data, false, &FailureState::new());
    let mut expected = [hash("shared"), hash("task"), hash("prompt of a run")];
    expected.sort();
    let missing: Vec<_> = report
        .findings
        .items
        .iter()
        .filter(|finding| matches!(finding, Finding::MissingBlobRegistration { .. }))
        .collect();
    let expected = expected.map(|hash| Finding::MissingBlobRegistration {
        blob: Name::Sha256(hash),
    });
    assert_eq!(missing, expected.iter().collect::<Vec<_>>());
    assert!(!report.pending.contains(&Check::BlobRegistrations));
}

#[test]
fn a_blob_of_the_wrong_size_or_hash_or_with_no_file_is_named_only_with_blobs() {
    let (_temp, data) = database();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let conn = writer(&data.database_path());
    let register = |hash: &BlobHash, size: i64| {
        conn.execute(
            "INSERT INTO blobs VALUES ('p',?1,?2,'disk',0,NULL)",
            params![hash.to_string(), size],
        )
        .unwrap();
    };
    let good = disk.put(b"good").unwrap();
    register(&good, 4);
    let short = disk.put(b"short").unwrap();
    register(&short, 6);
    let changed = disk.put(b"changed").unwrap();
    register(&changed, 7);
    let text = changed.to_string();
    let object = data
        .database_path()
        .parent()
        .unwrap()
        .join("blobs/sha256")
        .join(&text[..2])
        .join(&text[2..4])
        .join(&text);
    fs::set_permissions(&object, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
    fs::write(&object, b"CHANGED").unwrap();
    let absent = BlobHash::of(b"absent");
    register(&absent, 6);
    drop(conn);

    let report = check(&data, false, &FailureState::new());
    assert_eq!(report.findings.items, []);
    assert_complete(&report);

    let failure = FailureState::new();
    let report = check(&data, true, &failure);
    let mut expected = vec![
        (short.to_string(), "size"),
        (changed.to_string(), "hash"),
        (absent.to_string(), "missing"),
    ];
    expected.sort();
    let expected: Vec<_> = expected
        .into_iter()
        .map(|(hash, kind)| match kind {
            "size" => Finding::BlobSizeMismatch { hash },
            "hash" => Finding::BlobHashMismatch { hash },
            _ => Finding::MissingBlob { hash },
        })
        .collect();
    assert_eq!(report.findings.items, expected);
    assert_complete(&report);
    // Object damage proves nothing about the database.
    assert!(failure.failure().is_none());
}

/// Every file below `root` but the shared-memory index, with its bytes.
fn files(root: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if !path.to_string_lossy().ends_with("-shm") {
                let bytes = fs::read(&path).unwrap();
                // An empty log is what opening a reader leaves.
                if !bytes.is_empty() {
                    found.insert(path, bytes);
                }
            }
        }
    }
    found
}

#[test]
fn a_verification_of_faulty_records_and_objects_changes_no_file() {
    let (temp, data) = database();
    seed(&data, &["a", "b"]);
    let conn = writer(&data.database_path());
    stale(&conn, "task_details", "task_id", "a");
    stale(&conn, "entity_details", "entity_key", "goal");
    conn.execute(
        "INSERT INTO blobs VALUES ('p',?1,1,'disk',0,NULL)",
        [BlobHash::of(b"gone").to_string()],
    )
    .unwrap();
    drop(conn);
    let before = files(temp.path());
    let report = check(&data, true, &FailureState::new());
    assert_eq!(report.findings.items.len(), 3);
    assert_eq!(files(temp.path()), before);
}

#[test]
fn a_result_without_a_run_is_not_reported_and_an_out_of_range_token_count_is() {
    let (_temp, data) = database();
    seed(&data, &["a"]);
    let conn = writer(&data.database_path());
    conn.execute(
        "INSERT INTO results(project_id,run_id,task_id,created_at) VALUES ('p','deleted','a',0)",
        [],
    )
    .unwrap();
    let report = check(&data, false, &FailureState::new());
    assert_eq!(report.findings.items, []);
    assert_complete(&report);
    let stored = detail_of(&conn, "entity_details", "entity_key", "run");
    for token in ["-4242", "18446744073709551616"] {
        let changed = stored.replacen("4242", token, 1);
        assert_ne!(changed, stored);
        put_detail(
            &conn,
            "entity_details",
            "entity_key",
            "run",
            &changed,
            &BlobHash::of(changed.as_bytes()).to_string(),
        );
        let report = check(&data, false, &FailureState::new());
        assert_eq!(
            report.findings.items,
            [Finding::InvalidEntityRecord { row: id("run") }],
            "{token}"
        );
    }
}

/// R117: the index is what it enforces, however its statement is spelled.
#[test]
fn the_fold_index_is_judged_by_its_uniqueness_keys_and_collation() {
    for (ddl, sound) in [
        (
            "create unique index tasks_id_ascii_case
             on tasks (\"project_id\" asc, id collate nocase)",
            true,
        ),
        (
            "CREATE INDEX tasks_id_ascii_case ON tasks(project_id, id COLLATE NOCASE)",
            false,
        ),
        (
            "CREATE UNIQUE INDEX tasks_id_ascii_case ON tasks(project_id, id COLLATE NOCASE)
             WHERE status <> 'done'",
            false,
        ),
        (
            "CREATE UNIQUE INDEX tasks_id_ascii_case ON tasks(id COLLATE NOCASE, project_id)",
            false,
        ),
        (
            "CREATE UNIQUE INDEX tasks_id_ascii_case ON tasks(project_id, id)",
            false,
        ),
        (
            "CREATE UNIQUE INDEX tasks_id_ascii_case
             ON tasks(project_id, id COLLATE NOCASE, status)",
            false,
        ),
        (
            "CREATE UNIQUE INDEX tasks_id_ascii_case
             ON tasks(project_id COLLATE NOCASE, id COLLATE NOCASE)",
            false,
        ),
        // SQLite gives an expression key no column name.
        (
            "CREATE UNIQUE INDEX tasks_id_ascii_case
             ON tasks(project_id, id COLLATE NOCASE, lower(status))",
            false,
        ),
        (
            "CREATE UNIQUE INDEX tasks_id_ascii_case
             ON tasks(revision + 0, project_id, id COLLATE NOCASE)",
            false,
        ),
    ] {
        let (_temp, data) = database();
        seed(&data, &["a"]);
        let conn = writer(&data.database_path());
        conn.execute_batch("DROP INDEX tasks_id_ascii_case")
            .unwrap();
        conn.execute_batch(ddl).unwrap();
        drop(conn);
        let report = check(&data, false, &FailureState::new());
        let expected: &[Finding] = if sound {
            &[]
        } else {
            &[Finding::MissingTaskFoldIndex {}]
        };
        assert_eq!(report.findings.items, expected, "{ddl}");
        assert_complete(&report);
    }
}

/// A registration whose digest cannot be read has no finding of its own: the
/// object check stays unfinished, the other findings stay, and the stored text
/// is in neither.
#[test]
fn a_registration_with_an_unreadable_digest_leaves_the_object_check_unfinished() {
    let (_temp, data) = database();
    seed(&data, &["a"]);
    let conn = writer(&data.database_path());
    let absent = BlobHash::of(b"absent").to_string();
    conn.execute(
        "INSERT INTO blobs VALUES ('p',?1,6,'disk',0,NULL),('p','stored-marker',1,'disk',0,NULL)",
        [&absent],
    )
    .unwrap();
    drop(conn);
    let failure = FailureState::new();
    let report = check(&data, true, &failure);
    assert_eq!(report.pending, [Check::BlobBytes]);
    assert_eq!(report.stop, Some(Stop::ChecksMissing));
    assert_eq!(
        report.findings.items,
        [Finding::MissingBlob { hash: absent }]
    );
    let text = serde_json::to_string(&report.findings.items).unwrap();
    assert!(!text.contains("stored-marker"), "{text}");
    assert!(failure.failure().is_none());
}

/// R140: the reader that proves a fault observes it, once. The walk only stops.
#[test]
fn a_fatal_admission_result_is_not_observed_a_second_time() {
    let caller = owner();
    let failure = FailureState::new();
    let active = ActiveReads::default();
    let options = request(&caller, &failure, &active, IntegrityMode::Quick);
    let error = SqliteError::Sql(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CORRUPT),
        None,
    ));
    failure.observe(FailureSource::Tool, &error);
    let stop = super::super::records::admitted(&options, Err(error)).err();
    assert_eq!(stop, Some(Stop::ReadFailed));
    assert_eq!(failure.fatal_observations(), 1);
}

/// A walk that cannot finish has no finding to name, and the copy is still
/// refused.
#[test]
fn a_copy_whose_walk_cannot_finish_is_refused_as_incomplete() {
    type Damage = fn(&Connection) -> rusqlite::Result<usize>;
    let cases: [(CopyWalks, Damage); 3] = [
        (CopyWalks::Tasks, |conn| {
            conn.execute("DROP TABLE task_dependencies", [])
        }),
        (CopyWalks::TasksAndRetries, |conn| {
            conn.execute("DROP TABLE task_dependencies", [])
        }),
        (CopyWalks::TasksAndRetries, |conn| {
            conn.execute("DROP TABLE retry_queue", [])
        }),
    ];
    for (walks, damage) in cases {
        let (_temp, data) = database();
        seed(&data, &["a"]);
        let path = data.database_path();
        check_copy(&path, data.root(), walks).unwrap();
        damage(&writer(&path)).unwrap();
        let refused = check_copy(&path, data.root(), walks).unwrap_err();
        assert!(
            matches!(refused, CopyRefused::Incomplete),
            "{walks:?}: {refused}"
        );
    }
}

/// The seeded database has no project row, so only the Task rows name it.
#[test]
fn a_copy_without_its_project_row_still_has_its_tasks_checked() {
    let (_temp, data) = database();
    seed(&data, &["a"]);
    let path = data.database_path();
    check_copy(&path, data.root(), CopyWalks::Tasks).unwrap();
    stale(&writer(&path), "task_details", "task_id", "a");
    let refused = check_copy(&path, data.root(), CopyWalks::Tasks).unwrap_err();
    assert!(
        matches!(&refused, CopyRefused::Record { task, .. } if task == "a"),
        "{refused}"
    );
}
