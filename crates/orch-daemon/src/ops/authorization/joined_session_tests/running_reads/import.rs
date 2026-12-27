//! Hosted-only 6D proof over an offline import and the inactive joined owner.

use std::collections::BTreeMap;
use std::fs;
use std::io::{ErrorKind, Read};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::{Entity, EntityKind, Lane, StorageExt};
use orch_engine::container::{EngineSeams, NativeRuntime};
use orch_infra::data_dir::DataDir;
use orch_infra::data_dir::confined::{ConfinedDir, FileAccess};
use orch_infra::process::EnvSnapshot;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_proto::error::{ErrorBody, ErrorCode};
use orch_proto::v3::db_status::DbStatusFrame;

use crate::ops::authorization::joined_reads::status::AdmittedStatus;
use crate::ops::read_reply::ReadReply;
use crate::ops::state_projection::DaemonProcess;

use super::{
    AdmittedRead, COMMIT, Cell, NOW, ServedProject, Value, answer, assert_refused, cli, frame,
    holder, json, open_storage, owner, record, result, served_facts, stop_and_reopen, task_row,
    within,
};
use crate::import::{ImportRequest, import_offline, stop_after_import_rows};
use crate::ops::authorization::{db_status::DbStatusBinding, joined_reads::native_error};

const FIRST: &str = "tsk_zulu";
const SECOND: &str = "tsk_alpha";
const RUN: &str = "run_import_history";
const OTHER: &str = "synthetic-other";
const FILE: &str = "sample.bin";
const ATTACHMENT: &[u8] = b"\x00family 27\xff";
const LEGACY_ONLY: &str = "invented non-public settings decoy";
const LEGACY_DESCRIPTION: &str = "Imported orchard";
const SQLITE_DESCRIPTION: &str = "Description served from SQLite";

fn write(root: &Path, name: &str, bytes: impl AsRef<[u8]>) {
    let path = root.join(name);
    fs::create_dir_all(path.parent().expect("fixture file has a parent"))
        .expect("fixture parent is created");
    fs::write(path, bytes).expect("fixture file is written");
}

fn source(root: &Path, cap: Option<u64>) -> PathBuf {
    let source = root.join("source");
    let state = source.join(".orchestry");
    let mut config = format!(
        "project: {{name: orchard, description: {LEGACY_DESCRIPTION}}}\nfamily27_note: {LEGACY_ONLY}\n"
    );
    if let Some(cap) = cap {
        config.push_str(&format!("scheduling: {{max_concurrent_agents: {cap}}}\n"));
    }
    write(&state, "config.yml", config);
    write(
        &state,
        "state.json",
        br#"{"version":1,"onboardingCompleted":true,"running":{},"claimed":[],"retry_queue":[]}"#,
    );
    for (id, title) in [
        (FIRST, "First in the legacy index"),
        (SECOND, "Second in the legacy index"),
    ] {
        let mut task = format!(
            "id: {id}\ntitle: {title}\ndescription: invented task\nstatus: todo\npriority: 2\n\
             created_at: '2026-01-01T00:00:00.000Z'\nupdated_at: '2026-01-01T00:00:00.000Z'\n\
             attempts: 0\nmax_attempts: 3\n"
        );
        if id == FIRST {
            task.push_str("attachments: [sample.bin]\n");
        }
        write(&state, &format!("tasks/{id}.yml"), task);
    }
    write(
        &state,
        "tasks/_index.json",
        json!([{"id": FIRST}, {"id": SECOND}]).to_string(),
    );
    write(&state, "attachments/tsk_zulu/sample.bin", ATTACHMENT);
    write(
        &state,
        "runs/run_import_history.json",
        json!({
            "id": RUN, "task_id": SECOND, "agent_id": "agt_historical",
            "attempt": 1, "status": "failed", "started_at": "2026-01-01T00:00:00.000Z",
            "finished_at": "2026-01-01T00:00:01.000Z", "workspace_path": "", "prompt": "invented"
        })
        .to_string(),
    );
    write(
        &state,
        "runs/run_import_history.jsonl",
        b"{\"timestamp\":\"2026-01-01T00:00:00.000Z\",\"type\":\"done\",\"data\":{\"number\":1}}\n\
          {\"timestamp\":\"2026-01-01T00:00:01.000Z\",\"type\":\"done\",\"data\":{\"number\":2}}\n",
    );
    source.canonicalize().expect("the invented source resolves")
}

/// Compare directory entries as well as bytes. Only the root-level import pointer
/// has its own assertion, since successful import is required to publish it.
fn source_bytes(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn collect(root: &Path, dir: &Path, files: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in fs::read_dir(dir).expect("the source directory is readable") {
            let entry = entry.expect("the source entry is readable");
            let path = entry.path();
            let relative = path.strip_prefix(root).expect("the entry is under source");
            if relative == Path::new(".orch-project") {
                continue;
            }
            let kind = entry.file_type().expect("the entry kind is readable");
            if kind.is_dir() {
                files.insert(relative.to_owned(), None);
                collect(root, &path, files);
            } else {
                assert!(kind.is_file(), "unexpected source entry: {relative:?}");
                files.insert(
                    relative.to_owned(),
                    Some(fs::read(&path).expect("source bytes")),
                );
            }
        }
    }

    let mut files = BTreeMap::new();
    collect(root, root, &mut files);
    files
}

fn request(root: &Path, source: &Path, resume: bool) -> ImportRequest {
    ImportRequest {
        source: source.to_owned(),
        data_home: root.join("home"),
        data_dir: Some(root.join("destination")),
        tmp_dir: root.join("tmp"),
        socket: None,
        dry_run: false,
        resume,
        confirm_preapproval: false,
        assume_stopped: Vec::new(),
        memory_limit: None,
    }
}

fn guard_committed_tasks(data: &Path, project: &str) {
    let directory =
        DataDir::acquire(data, &holder()).expect("interrupted import released its lock");
    let db = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the interrupted fixture database");
    for id in [FIRST, SECOND] {
        let committed: bool = db
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM tasks AS t
                    JOIN import_manifest AS m
                      ON m.project_id = t.project_id AND m.entity_id = t.id
                    WHERE t.project_id = ?1 AND t.id = ?2 AND m.entity = 'task'
                )",
                [project, id],
                |row| row.get(0),
            )
            .expect("read the task and its durable import receipt");
        assert!(committed, "{id} committed before interruption");
    }

    // These are the only tasks in the fixture so far. Guard deletion and
    // insertion, including replacement, without changing either task's payload.
    db.execute_batch(
        "CREATE TRIGGER family27_no_task_delete BEFORE DELETE ON tasks
         BEGIN SELECT RAISE(ABORT, 'resume deleted a committed task'); END;
         CREATE TRIGGER family27_no_task_insert BEFORE INSERT ON tasks
         BEGIN SELECT RAISE(ABORT, 'resume reinserted a committed task'); END;",
    )
    .expect("install durable fixture guards for the committed tasks");
}

fn check_retention_guards(data: &Path) {
    let directory = DataDir::acquire(data, &holder()).expect("resumed import released its lock");
    let db = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
        .expect("reopen the resumed fixture database");
    // Dropping the task table or replacing the database also loses the guards.
    let guards: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_schema
             WHERE type = 'trigger' AND tbl_name = 'tasks'
               AND name IN ('family27_no_task_delete', 'family27_no_task_insert')",
            [],
            |row| row.get(0),
        )
        .expect("read the durable guards after resume");
    assert_eq!(guards, 2, "resume kept the guarded task table");
    db.execute_batch(
        "DROP TRIGGER family27_no_task_delete;
         DROP TRIGGER family27_no_task_insert;",
    )
    .expect("remove the fixture guards before seeding the other project");
}

async fn finish_import(root: &Path, source: &Path, data: &Path, project: &str, resume: bool) {
    fs::create_dir(root.join("tmp")).expect("private import scratch directory");
    if resume {
        let cancel = Arc::new(AtomicBool::new(false));
        let stopped = Box::pin(stop_after_import_rows(
            request(root, source, false),
            cancel.clone(),
        ))
        .await;
        assert!(
            cancel.load(Ordering::Relaxed),
            "the importer reached the committed rows boundary"
        );
        assert_eq!(
            (stopped.exit_code, stopped.unfinished),
            (1, true),
            "{}",
            stopped.detail
        );
        assert!(stopped.imported >= 2, "the first call committed a prefix");
        assert!(
            matches!(
                fs::symlink_metadata(source.join(".orch-project")),
                Err(error) if error.kind() == ErrorKind::NotFound
            ),
            "unfinished import publishes no pointer"
        );
        guard_committed_tasks(data, project);
    }

    let done = Box::pin(import_offline(
        request(root, source, resume),
        Arc::default(),
    ))
    .await;
    assert_eq!(
        (done.exit_code, done.unfinished),
        (0, false),
        "{}",
        done.detail
    );
    if resume {
        check_retention_guards(data);
    }
}

async fn distinguish_sqlite_settings(data: &Path, project: &str) {
    let storage = open_storage(data);
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            let row = unit
                .get(EntityKind::Config, "project.description")?
                .expect("SQLite held the imported description");
            let Entity::Config(mut entry) = row.entity else {
                panic!("project.description must be a configuration entry");
            };
            assert_eq!(
                entry.value,
                json!(LEGACY_DESCRIPTION).to_string(),
                "SQLite held the original imported description"
            );
            entry.value = json!(SQLITE_DESCRIPTION).to_string();
            unit.update(Entity::Config(entry), row.revision)?;
            Ok(())
        })
        .await
        .expect("change the imported description only in SQLite");
    storage
        .close()
        .await
        .expect("the settings writer closes before startup");
}

/// Give the other project the same task ID.
async fn seed_other(data: &Path) {
    let storage = open_storage(data);
    storage
        .transaction(owner(OTHER), Lane::Entities, |unit| {
            let mut foreign = task_row(FIRST, "Foreign task decoy", "todo");
            foreign.goal_id = None;
            unit.create(Entity::Task(Box::new(foreign)))?;
            Ok(())
        })
        .await
        .expect("the other project has the overlapping task ID");
    storage
        .close()
        .await
        .expect("the other project's writer closes");
}

async fn start_import(root: &Path, source: &Path, data: &Path, project: &str) -> NativeRuntime {
    // This executable is only pinned by startup. The marker would expose a
    // launch if the inactive build ever did give the image work.
    let image = root.join("unused-held-image");
    write(
        root,
        "unused-held-image",
        b"#!/bin/sh\n: > \"$HOME/unexpected-start\"\nexit 127\n",
    );
    fs::set_permissions(&image, fs::Permissions::from_mode(0o700))
        .expect("the unused image is executable");
    let metadata = source.metadata().expect("canonical source identity");
    let key = project.to_owned();
    Box::pin(NativeRuntime::build_checked(
        source.to_owned(),
        Arc::new(DataDir::acquire(data, &holder()).expect("the importer released its lock")),
        owner(project),
        image,
        EnvSnapshot {
            base: vec![("HOME".into(), root.as_os_str().into())],
            forced: Vec::new(),
        },
        EngineSeams {
            global_config_path: Some(root.join("global.yml")),
            claude_prompt_directory: Some(root.join("claude-prompts")),
            ..Default::default()
        },
        move |completion| async move {
            let (completion, _) = completion.expect("startup sees actual import completion");
            assert_eq!(completion.project_id, key);
            assert_eq!(
                (completion.project_dir_dev, completion.project_dir_ino),
                (metadata.dev(), metadata.ino())
            );
            Ok(())
        },
    ))
    .await
    .expect("checked startup admits the imported project")
}

fn owner_result(request: &str, reply: Result<ReadReply, ErrorBody>) -> Value {
    let reply = reply.unwrap_or_else(|error| panic!("{request}: admitted read failed: {error:?}"));
    result(Ok(reply))
}

async fn check_owner_replies(runtime: &NativeRuntime, project: &str, cap: Option<u64>) {
    let connection = cli();
    let authenticated = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    let asked = Cell::new(0);
    let tasks = frame(
        "task.list",
        json!({"limit": 1, "sort": "position", "with_count": true}),
    );
    let foreign = record(&connection, owner(OTHER), None);
    assert_refused(
        answer(
            &served,
            &connection,
            Some(&foreign),
            &tasks,
            &asked,
            |caller, work| runtime.read(caller, work),
        )
        .await,
        ErrorCode::NotPermitted,
        "foreign owner is refused before asking storage",
    );
    assert_eq!(asked.get(), 0);

    let read = async |name, request| {
        owner_result(
            name,
            answer(
                &served,
                &connection,
                Some(&authenticated),
                &request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await,
        )
    };
    let first_page = read("task.list (first page)", tasks).await;
    let cursor = first_page["next_cursor"]
        .as_str()
        .expect("first page has a continuation");
    let second_page = read(
        "task.list (second page)",
        frame(
            "task.list",
            json!({
                "cursor": cursor, "limit": 1, "sort": "position", "with_count": true
            }),
        ),
    )
    .await;
    for (page, id, title, position) in [
        (&first_page, FIRST, "First in the legacy index", 1),
        (&second_page, SECOND, "Second in the legacy index", 2),
    ] {
        assert_eq!(page["total"], 2);
        let rows = page["items"].as_array().expect("task page has items");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], id);
        assert_eq!(rows[0]["title"], title);
        assert_eq!(rows[0]["position"], position);
    }
    assert!(second_page["next_cursor"].is_null());

    let runs = read("run.list", frame("run.list", json!({"with_count": true}))).await;
    assert_eq!(runs["total"], 1);
    let rows = runs["items"].as_array().expect("historical run page");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], RUN);
    assert_eq!(rows[0]["status"], "failed");

    let state_request = frame("state.get", json!({}));
    let state = owner_result(
        "state.get",
        AdmittedStatus::admit(
            &served,
            &connection,
            Some(&authenticated),
            &state_request,
            COMMIT,
        )
        .expect("state.get: owner read admitted")
        .run(
            DaemonProcess {
                pid: std::process::id(),
                started_at: super::iso_from_epoch_ms(NOW),
            },
            |caller, work| runtime.read_active(caller, work),
        )
        .await,
    );
    assert_eq!(state["onboardingCompleted"], true);
    assert_eq!(state["running"], json!({}));
    assert_eq!(state["claimed"], json!([]));

    let project_view = read(
        "config.get (project)",
        frame("config.get", json!({"key": "project"})),
    )
    .await;
    assert_eq!(project_view["value"]["description"], SQLITE_DESCRIPTION);
    let cap_view = read(
        "config.get (scheduling.max_concurrent_agents)",
        frame(
            "config.get",
            json!({"key": "scheduling.max_concurrent_agents"}),
        ),
    )
    .await;
    assert_eq!(cap_view.get("value"), Some(&json!(cap.unwrap_or(6))));
    let definition = read(
        "config.definition.get",
        frame("config.definition.get", json!({})),
    )
    .await;
    let document = definition["document"]
        .as_str()
        .expect("configuration document");
    let public: Value = serde_json::from_str(document).expect("definition contains JSON");
    assert_eq!(public["project"]["description"], SQLITE_DESCRIPTION);
    assert!(
        !document.contains(LEGACY_ONLY),
        "the legacy-only value is never served"
    );

    for (op, args, expected) in [
        ("run.events", json!({"run_id": RUN}), vec![1, 2]),
        (
            "run.events_tail",
            json!({"run_id": RUN, "count": 1}),
            vec![2],
        ),
    ] {
        let events = owner_result(
            op,
            AdmittedRead::admit(
                &served,
                &connection,
                Some(&authenticated),
                &frame(op, args),
                COMMIT,
            )
            .unwrap_or_else(|error| panic!("{op}: owner read admission failed: {error:?}"))
            .run_events(|caller, run, last, max_bytes| {
                runtime.read_event_array(caller, run, last, max_bytes)
            })
            .await,
        );
        let numbers: Vec<_> = events
            .as_array()
            .expect("event reply is an array")
            .iter()
            .map(|entry| {
                entry["data"]["number"]
                    .as_i64()
                    .expect("invented event number")
            })
            .collect();
        assert_eq!(numbers, expected);
    }
    let attachment = frame(
        "task.attachment.read",
        json!({"task_id": FIRST, "filename": FILE}),
    );
    let bytes = owner_result(
        "task.attachment.read",
        AdmittedRead::admit(
            &served,
            &connection,
            Some(&authenticated),
            &attachment,
            COMMIT,
        )
        .expect("task.attachment.read: owner read admitted")
        .run_attachment(|caller, task, name| runtime.read_attachment(caller, task, name))
        .await,
    );
    assert_eq!(
        bytes,
        json!({"filename": FILE, "size": ATTACHMENT.len(), "data_base64": STANDARD.encode(ATTACHMENT)})
    );

    let status = DbStatusBinding::local_owner(&connection, project);
    let request = DbStatusFrame::decode(br#"{"id":7,"req":{"op":"db.status","args":{}}}"#)
        .expect("db.status request decodes");
    let reply = status
        .reply(
            project,
            &connection,
            request,
            |caller| async move { runtime.database_records(caller).await.map_err(native_error) },
            || COMMIT,
        )
        .await
        .expect("db.status: the joined read returns");
    assert_eq!(reply.commit_seq, COMMIT);
    let body: Value = serde_json::from_str(reply.ok.get()).expect("database status body");
    assert_eq!(body["tasks"], 2);
}

fn check_reopened(data: &Path, source: &Path, project: &str, cap: Option<u64>) {
    let directory = DataDir::acquire(data, &holder()).expect("the stopped database reopens");
    let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("the offline reader opens");
    let canonical: String = db
        .query_row(
            "SELECT value FROM daemon_config WHERE key = 'project-directory'",
            [],
            |row| row.get(0),
        )
        .expect("completed import stored the directory binding");
    assert_eq!(Path::new(&canonical), source);

    let saved: String = db
        .query_row(
            "SELECT value FROM daemon_config WHERE key = 'dispatch'",
            [],
            |row| row.get(0),
        )
        .expect("import persisted the switch");
    assert_eq!(saved, "off");

    for (key, historical_runs) in [(project, 1), (OTHER, 0)] {
        let counts: (i64, i64, i64) = db
            .query_row(
                "SELECT (SELECT count(*) FROM runs WHERE project_id = ?1),
                    (SELECT count(*) FROM leases WHERE project_id = ?1),
                    (SELECT count(*) FROM intents WHERE project_id = ?1)",
                [key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("count all work records, including completed intents");
        assert_eq!(counts, (historical_runs, 0, 0), "unexpected work for {key}");
    }

    let all_work: (i64, i64, i64) = db
        .query_row(
            "SELECT (SELECT count(*) FROM runs),
                    (SELECT count(*) FROM leases),
                    (SELECT count(*) FROM intents)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("count work across the entire database");
    assert_eq!(all_work, (1, 0, 0), "unexpected work in the database");

    let historical: (String, String) = db
        .query_row(
            "SELECT id, status FROM runs WHERE project_id = ?1",
            [project],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("the served project's one remaining run is readable");
    assert_eq!(historical, (RUN.to_owned(), "failed".to_owned()));

    // Reading six from the owner is insufficient for the absent-cap case: require
    // that the importer did not materialize a default row.
    let mut stmt = db
        .prepare("SELECT value FROM project_config WHERE project_id = ?1 AND key = 'run_cap'")
        .expect("cap presence query");
    let cap_rows = stmt
        .query_map([project], |row| row.get::<_, String>(0))
        .expect("cap presence is readable")
        .collect::<Result<Vec<_>, _>>()
        .expect("cap rows decode");
    assert_eq!(
        cap_rows,
        cap.map(|value| value.to_string())
            .into_iter()
            .collect::<Vec<_>>()
    );
}

async fn exercise(resume: bool, cap: Option<u64>) {
    let fixture = tempfile::tempdir().expect("a new invented project fixture");
    let root = fixture
        .path()
        .canonicalize()
        .expect("the fixture root resolves");
    let source = source(&root, cap);
    let before = source_bytes(&source);
    let data = root.join("destination");
    let served = ServedProject::from_root(&source);
    let project = &served.key;
    assert_ne!(project, OTHER, "the fixture must address two projects");

    Box::pin(finish_import(&root, &source, &data, project, resume)).await;
    Box::pin(distinguish_sqlite_settings(&data, project)).await;
    Box::pin(seed_other(&data)).await;
    let runtime = Box::pin(start_import(&root, &source, &data, project)).await;
    Box::pin(check_owner_replies(&runtime, project, cap)).await;
    Box::pin(stop_and_reopen(runtime, &data)).await;
    check_reopened(&data, &source, project, cap);

    assert!(
        !root.join("unexpected-start").exists(),
        "the pinned image never ran"
    );
    assert_eq!(
        source_bytes(&source),
        before,
        "legacy source entries and bytes"
    );
    let source_dir = ConfinedDir::open(&source).expect("open the inventoried source directory");
    let mut pointer = Vec::new();
    source_dir
        .open_file(".orch-project", FileAccess::Untrusted)
        .expect("the published pointer is a confined regular file")
        .read_to_end(&mut pointer)
        .expect("read the published pointer bytes");
    assert_eq!(pointer, format!("{project}\n").as_bytes());
}

#[test]
fn fresh_import_with_no_cap_serves_rows_in_legacy_order() {
    within(|| Box::pin(exercise(false, None)));
}

#[test]
fn fresh_import_with_an_explicit_cap_serves_rows_in_legacy_order() {
    within(|| Box::pin(exercise(false, Some(3))));
}

#[test]
fn resumed_import_with_no_cap_serves_rows_once_in_legacy_order() {
    within(|| Box::pin(exercise(true, None)));
}

#[test]
fn resumed_import_with_an_explicit_cap_serves_rows_once_in_legacy_order() {
    within(|| Box::pin(exercise(true, Some(3))));
}
