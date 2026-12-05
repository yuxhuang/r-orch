//! Real offline command, reopened typed reads, and a separate read-only SQL process.
use super::legacy_runs::run;
use orch_core::store::{Caller, Entity, EntityKind, Principal, Storage};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
};

fn put(root: &Path, directory: &str, id: &str, value: Value) {
    let path = root.join("source/.orchestry").join(directory);
    fs::create_dir_all(&path).unwrap();
    let extension = if directory == "runs" { "json" } else { "yml" };
    fs::write(
        path.join(format!("{id}.{extension}")),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
}
fn task(id: &str, status: &str, mirror: bool) -> Value {
    json!({"id":id,"title":id,"description":"original body","status":status,"priority":2,"labels":if mirror {vec!["remote-ctl:mirror"]} else {vec![]},"depends_on":[],"attempts":1,"max_attempts":3,"created_at":"2025-01-01T00:00:00.000Z","updated_at":"2025-01-01T00:00:00.000Z"})
}
fn source_run(id: &str, task: &str, status: &str, finish: bool) -> Value {
    let mut value = json!({"id":id,"task_id":task,"agent_id":"agent","attempt":0,"status":status,"started_at":"opaque","workspace_path":"/never/open","prompt":"é".repeat(40000),"pid":2147483647u32});
    if finish {
        value["finished_at"] = json!("opaque original outcome");
    }
    value
}
fn agent(id: &str, current: &str) -> Value {
    json!({"id":id,"name":id,"adapter":"shell","config":{"approval_policy":"manual"},"status":"running","current_task":current,"stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}})
}
fn database(root: &Path) -> PathBuf {
    fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.join("orch.db").is_file())
        .unwrap()
        .join("orch.db")
}
fn sql(root: &Path, script: &str) -> Value {
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args(["-I", "-c", script])
        .arg(database(root))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
fn observe(root: &Path) -> Value {
    sql(
        root,
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
s={t:[dict(r) for r in c.execute('SELECT * FROM '+t)] for t in ['tasks','runs','agents','counters','task_epochs','project_config','retry_queue','retry_blob_refs','entity_blob_refs','task_blob_refs','import_manifest','daemon_config','leases','intents','templates']}
for rows in s.values(): rows.sort(key=lambda r:json.dumps(r,sort_keys=True))
print(json.dumps(s))"#,
    )
}
#[tokio::test]
async fn real_cli_recovers_matched_orphan_preparing_mirror_and_terminal_rows_without_effects() {
    for (restart, onboarding) in [
        (false, json!(false)),
        (true, json!(true)),
        (true, json!("true")),
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        let remote = onboarding == json!("true");
        for (id, status, mirror) in [
            ("matched", "in_progress", false),
            ("orphan", "in_progress", false),
            ("mirror", "in_progress", true),
            ("terminal", "done", false),
        ] {
            put(
                path,
                "tasks",
                id,
                task(id, status, mirror || (remote && id == "matched")),
            );
        }
        put(path, "agents", "agent", agent("agent", "matched"));
        put(
            path,
            "agents",
            "terminal-agent",
            agent("terminal-agent", "terminal"),
        );
        put(
            path,
            "agents",
            "unrelated",
            agent("unrelated", "other-work"),
        );
        for (id, task, status, finish) in [
            ("run_matched", "matched", "running", false),
            ("run_preparing", "unrepresented", "preparing", false),
            ("run_mirror", "mirror", "running", true),
            ("run_terminal", "terminal", "succeeded", true),
        ] {
            let mut record =
                source_run(id, task, status, finish || (remote && id == "run_matched"));
            if id == "run_terminal" {
                record["agent_id"] = json!("terminal-agent");
            }
            put(path, "runs", id, record);
        }
        let mut state = json!({"version":44,"pid":1,"started_at":"metadata","onboardingCompleted":onboarding,"claimed":["matched","claim-only"],"retry_queue":[{"task_id":"orphan","attempt":1,"due_at":"bad","error":"orphan diagnostic"},{"task_id":"retry","attempt":3,"due_at":"1970-01-01T00:00:00.000000001Z","error":"é".repeat(40000)}],"stats":{"total_runs":7,"total_tasks_completed":2,"total_tasks_failed":1,"total_runtime_ms":99,"total_tokens":{"input":5,"output":6,"reasoning":7,"total":18,"cache_read":8,"cache_write":9}}});
        if restart {
            state["running"] = json!({"matched":{"task_id":"matched","run_id":"run_matched","agent_id":"agent","pid":2147483647u32,"started_at":"opaque","last_event_at":"opaque"}});
        }
        state["retry_queue"].as_array_mut().unwrap().push(json!({"task_id":"past","attempt":1,"due_at":"1969-12-31T23:59:59.999999999Z","error":""}));
        state["retry_queue"].as_array_mut().unwrap().push(
            json!({"task_id":"exact","attempt":1,"due_at":"1970-01-01T00:00:01.002Z","error":""}),
        );
        let duplicate = state["retry_queue"][1].clone();
        let mut copy = duplicate.clone();
        copy["task_id"] = json!("retry-copy");
        state["retry_queue"].as_array_mut().unwrap().push(copy);
        state["retry_queue"].as_array_mut().unwrap().push(duplicate);
        if restart {
            state["running"]["terminal"] = json!({"task_id":"terminal","run_id":"run_terminal","agent_id":"terminal-agent","pid":2147483647u32,"started_at":"opaque","last_event_at":"opaque"});
        }
        if remote {
            state["running"]["matched"]["remote"] =
                json!({"alias":"absent-registry","exec_key":"synthetic"});
        }
        let arguments = if remote {
            vec!["--assume-stopped", "run_matched"]
        } else {
            Vec::new()
        };
        let mut dry_arguments = arguments.clone();
        dry_arguments.push("--dry-run");
        let mut resume_arguments = arguments.clone();
        resume_arguments.push("--resume");
        let original = serde_json::to_vec(&state).unwrap();
        fs::write(path.join("source/.orchestry/state.json"), &original).unwrap();
        let dry = run(path, &dry_arguments, 0);
        assert!(!path.join("data").exists());
        let write = run(path, &arguments, 1);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(dry["preflight"]["counts"]["retry_duplicate_entries"], 1);
        assert_eq!(write["unfinished"], true);
        assert!(
            write["detail"]
                .as_str()
                .unwrap()
                .starts_with("supported native rows retained"),
            "{write}"
        );
        let before = observe(path);
        run(path, &resume_arguments, 1);
        assert_eq!(
            observe(path),
            before,
            "completed state replay must change no SQL rows"
        );
        assert_eq!(
            fs::read(path.join("source/.orchestry/state.json")).unwrap(),
            original
        );
        assert!(!path.join("source/.orch-project").exists());
        let rows = before["tasks"].as_array().unwrap();
        for row in rows {
            let expected = match row["id"].as_str().unwrap() {
                "terminal" => "done",
                _ if restart => "cancelled",
                _ => "in_progress",
            };
            assert_eq!(row["status"], expected);
            assert_eq!(row["revision"], if expected == "cancelled" { 2 } else { 1 });
            assert_eq!(row["updated_at"], 1735689600000i64);
        }
        assert_eq!(before["leases"], json!([]));
        assert_eq!(before["intents"], json!([]));
        assert_eq!(
            before["counters"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|r| r["name"].as_str().unwrap().starts_with("total:"))
                .count(),
            9
        );
        let db = database(path);
        let project = before["project_config"][0]["project_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let data = Arc::new(
            DataDir::acquire(
                db.parent().unwrap(),
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "synthetic typed observer".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let caller = Caller {
            project,
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        };
        let view = storage.read(caller).await.unwrap();
        for (id, expected) in [
            ("run_matched", if restart { "cancelled" } else { "running" }),
            ("run_preparing", "cancelled"),
            ("run_mirror", "running"),
            ("run_terminal", "succeeded"),
        ] {
            let record = view.get(EntityKind::Run, id).await.unwrap().unwrap();
            let Entity::Run(value) = record.entity else {
                panic!()
            };
            assert_eq!(value.status.as_str(), expected);
            assert_eq!(
                value.finished_at.is_some(),
                matches!(id, "run_mirror" | "run_terminal") || (remote && id == "run_matched")
            );
            if let Some(finish) = &value.finished_at {
                assert_eq!(finish, "opaque original outcome");
            }
            if id == "run_preparing" {
                assert_eq!(
                    value.error.as_deref(),
                    Some("Orphaned preparing run (orchestrator restarted)")
                );
            }
            assert!(value.tokens.is_none());
            assert_eq!(value.prompt, "é".repeat(40000));
        }
        for id in ["agent", "terminal-agent", "unrelated"] {
            let record = view.get(EntityKind::Agent, id).await.unwrap().unwrap();
            let Entity::Agent(value) = record.entity else {
                panic!()
            };
            if restart && id != "unrelated" {
                assert_eq!(value.status, orch_domain::AgentStatus::Idle);
                assert!(value.current_task.is_none());
            } else {
                assert_eq!(value.status, orch_domain::AgentStatus::Running);
                assert!(value.current_task.is_some());
            }
        }
        let retry = view.read_retry("retry").await.unwrap().unwrap();
        assert_eq!(retry.error, "é".repeat(40000));
        assert_eq!(retry.due_at, 1);
        assert_eq!(retry.attempt, 3);
        assert_eq!(
            view.read_retry("retry-copy").await.unwrap().unwrap().error,
            retry.error
        );
        let refs = before["retry_blob_refs"].as_array().unwrap();
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0]["sha256"], refs[1]["sha256"]);
        assert_ne!(refs[0]["task_id"], refs[1]["task_id"]);

        let orphan = view.read_retry("orphan").await.unwrap();
        assert_eq!(orphan.is_none(), restart);
        if let Some(orphan) = orphan {
            assert_eq!(orphan.due_at, 0);
        }
        assert_eq!(view.read_retry("past").await.unwrap().unwrap().due_at, 0);
        assert_eq!(
            view.read_retry("exact").await.unwrap().unwrap().due_at,
            1002
        );
        let record = view
            .get(EntityKind::Config, "onboarding_completed")
            .await
            .unwrap()
            .unwrap();
        let Entity::Config(config) = record.entity else {
            panic!()
        };
        assert_eq!(config.value, (onboarding == json!(true)).to_string());
        assert_eq!(record.revision.get(), 1);
        assert!(
            view.get(EntityKind::Task, "matched").await.is_err(),
            "unfinished barrier remains effective"
        );
        drop(view);
        storage.close().await.unwrap();
    }
}

#[test]
fn inconsistent_running_identities_refuse_before_fresh_and_retained_destination_writes() {
    for damage in [
        "map",
        "task",
        "run_task",
        "run_agent",
        "agent_task",
        "missing_run",
        "missing_agent",
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        put(
            path,
            "tasks",
            "matched",
            task("matched", "in_progress", false),
        );
        put(
            path,
            "agents",
            "agent",
            agent(
                "agent",
                if damage == "agent_task" {
                    "other"
                } else {
                    "matched"
                },
            ),
        );
        let mut record = source_run(
            "run_matched",
            if damage == "run_task" {
                "other"
            } else {
                "matched"
            },
            "running",
            false,
        );
        if damage == "run_agent" {
            record["agent_id"] = json!("other");
        }
        put(path, "runs", "run_matched", record);
        let key = if damage == "map" { "wrong" } else { "matched" };
        let entry = json!({"task_id":if damage=="task"{"missing"}else{"matched"},"run_id":if damage=="missing_run"{"run_missing"}else{"run_matched"},"agent_id":if damage=="missing_agent"{"missing"}else{"agent"},"pid":2147483647u32,"started_at":"opaque","last_event_at":"opaque"});
        let state = json!({"running":{key:entry}});
        fs::write(
            path.join("source/.orchestry/state.json"),
            serde_json::to_vec(&state).unwrap(),
        )
        .unwrap();
        let dry = run(path, &["--dry-run"], 2);
        let write = run(path, &[], 2);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(write["imported"], 0);
        assert!(!path.join("data").exists());
        assert!(
            dry["preflight"]["refusals"]["listed"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["rule"] == "state_running_identity")
        );
        let invalid = fs::read(path.join("source/.orchestry/state.json")).unwrap();
        fs::write(path.join("source/.orchestry/state.json"), b"{}").unwrap();
        let seeded = run(path, &[], 1);
        assert!(
            seeded["detail"]
                .as_str()
                .unwrap()
                .starts_with("supported native rows retained"),
            "{seeded}"
        );
        fs::write(path.join("source/.orchestry/state.json"), invalid).unwrap();
        let before = observe(path);
        run(path, &["--resume"], 2);
        assert_eq!(
            observe(path),
            before,
            "identity refusal must leave retained destination untouched"
        );
    }
}

fn damage(root: &Path, statement: &str) {
    let output = Command::new("/usr/bin/python3").env_clear().env("HOME",root.join("home")).env("TMPDIR",root)
        .args(["-I","-c","import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.executescript(sys.argv[2]); c.commit()"])
        .arg(database(root)).arg(statement).output().unwrap();
    assert!(output.status.success(), "{output:?}");
}
#[test]
fn real_cli_refuses_state_and_retry_prefix_drift_before_importing_a_new_source_row() {
    for fault in [
        "missing_total",
        "different_total",
        "tenth_total",
        "missing_refs",
        "extra_refs",
        "missing_manifest",
        "checkpoint",
        "source_bytes",
        "source_identity",
        "original_revision",
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        fs::create_dir_all(path.join("source/.orchestry")).unwrap();
        let state = json!({"version":1,"onboardingCompleted":false,"retry_queue":[{"task_id":"retry","attempt":1,"due_at":"bad","error":"é".repeat(40000)}]});
        let file = path.join("source/.orchestry/state.json");
        let original = serde_json::to_vec(&state).unwrap();
        fs::write(&file, &original).unwrap();
        if fault == "original_revision" {
            put(
                path,
                "agents",
                "unrelated",
                agent("unrelated", "other-work"),
            );
        }
        let first = run(path, &[], 1);
        assert!(
            first["detail"]
                .as_str()
                .unwrap()
                .starts_with("supported native rows retained"),
            "{first}"
        );
        match fault {
            "original_revision" => damage(path, "UPDATE agents SET revision=2"),
            "missing_total" => damage(path, "DELETE FROM counters WHERE name='total:runs'"),
            "different_total" => {
                damage(path, "UPDATE counters SET value=1 WHERE name='total:runs'")
            }
            "tenth_total" => damage(
                path,
                "INSERT INTO counters SELECT project_id,'total:tenth',0 FROM counters LIMIT 1",
            ),
            "missing_refs" => damage(path, "DELETE FROM retry_blob_refs"),
            "extra_refs" => damage(
                path,
                "INSERT INTO retry_blob_refs SELECT project_id,task_id,1,sha256,size FROM retry_blob_refs",
            ),
            "missing_manifest" => damage(path, "DELETE FROM import_manifest WHERE entity='state'"),
            "checkpoint" => damage(
                path,
                "UPDATE daemon_config SET value=json_set(value,'$.retries',99) WHERE key LIKE 'import-state:%'",
            ),
            "source_bytes" => {
                let mut changed = state.clone();
                changed["version"] = json!(2);
                fs::write(&file, serde_json::to_vec(&changed).unwrap()).unwrap();
            }
            "source_identity" => {
                fs::rename(&file, file.with_extension("old")).unwrap();
                fs::write(&file, &original).unwrap();
            }
            _ => unreachable!(),
        }
        fs::create_dir_all(path.join("source/.orchestry/templates")).unwrap();
        fs::write(
            path.join("source/.orchestry/templates/aaa.md"),
            b"must not be written",
        )
        .unwrap();
        let before = observe(path);
        let resumed = run(path, &["--resume"], 1);
        assert_eq!(resumed["imported"], 0, "{fault}: {resumed}");
        assert_eq!(observe(path), before, "{fault}");
    }
}

#[test]
fn real_cli_validates_whole_retry_queue_before_discarding_closed_work() {
    for case in ["zero", "conflict", "lexical"] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path();
        put(
            path,
            "tasks",
            "matched",
            task("matched", "in_progress", false),
        );
        put(path, "agents", "agent", agent("agent", "matched"));
        put(
            path,
            "runs",
            "run_matched",
            source_run("run_matched", "matched", "running", false),
        );
        let running = json!({"matched":{"task_id":"matched","run_id":"run_matched","agent_id":"agent","pid":2147483647u32,"started_at":"opaque","last_event_at":"opaque"}});
        let first = r#"{"task_id":"matched","attempt":1,"due_at":"bad","error":"private diagnostic sentinel"}"#;
        let queue = match case {
            "zero" => first.replace("\"attempt\":1", "\"attempt\":0"),
            "conflict" => format!("{first},{}", first.replace("sentinel", "different")),
            "lexical" => format!(
                "{first},{}",
                first.replace("\"attempt\":1", "\"attempt\": 1")
            ),
            _ => unreachable!(),
        };
        let bytes = format!("{{\"running\":{running},\"retry_queue\":[{queue}]}}");
        fs::write(path.join("source/.orchestry/state.json"), bytes).unwrap();
        let dry = run(path, &["--dry-run"], 2);
        let write = run(path, &[], 2);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert!(!path.join("data").exists());
        let rule = if case == "zero" {
            "state_retry_attempt"
        } else {
            "state_retry_conflict"
        };
        assert!(
            dry["preflight"]["refusals"]["listed"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["rule"] == rule)
        );
        assert!(!dry.to_string().contains("private diagnostic sentinel"));
    }
}

// Snapshot every table, including opaque bytes and staging/projection tables.
fn observe_all(root: &Path) -> Value {
    sql(
        root,
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True);c.row_factory=sqlite3.Row
s={}
for (table,) in c.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name").fetchall():
 rows=[{k:({'blob':v.hex()} if isinstance(v,bytes) else v) for k,v in dict(r).items()} for r in c.execute('SELECT * FROM "'+table.replace('"','""')+'"')]
 rows.sort(key=lambda r:json.dumps(r,sort_keys=True));s[table]=rows
print(json.dumps(s))"#,
    )
}

#[tokio::test]
async fn real_cli_refuses_unknown_state_completion_provenance_before_new_rows() {
    for complete in [false, true] {
        for fault in ["extra_key", "wrong_key", "wrong_hash", "premature_key"] {
            if (complete && fault == "premature_key")
                || (!complete && fault != "extra_key" && fault != "premature_key")
            {
                continue;
            }
            let root = tempfile::tempdir().unwrap();
            let path = root.path();
            fs::create_dir_all(path.join("source/.orchestry")).unwrap();
            let state = b"{\"onboardingCompleted\":false,\"retry_queue\":[{\"task_id\":\"retry\",\"attempt\":1,\"due_at\":\"bad\",\"error\":\"retained\"}]}";
            fs::write(path.join("source/.orchestry/state.json"), state).unwrap();
            if !complete {
                // Initialize only the native schema, then make the real command's
                // final state transaction fail. Earlier retry/checkpoint commits survive.
                fs::create_dir(path.join("data")).unwrap();
                let project =
                    orch_infra::data_dir::paths::default_name(&path.join("source")).unwrap();
                let data = Arc::new(
                    DataDir::acquire(
                        &path.join("data").join(project),
                        &Holder {
                            kind: LockKind::Import,
                            pid: std::process::id(),
                            started_at: "synthetic".into(),
                            binary_version: "test".into(),
                            executable: "synthetic schema setup".into(),
                        },
                    )
                    .unwrap(),
                );
                let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
                storage.close().await.unwrap();
                damage(
                    path,
                    "CREATE TRIGGER fail_state_final BEFORE UPDATE ON daemon_config WHEN NEW.key LIKE 'import-state:%' AND json_extract(NEW.value,'$.complete')=1 BEGIN SELECT RAISE(ABORT,'synthetic final fault'); END;",
                );
            }
            let first = run(path, if complete { &[] } else { &["--resume"] }, 1);
            assert!(
                first["detail"].as_str().unwrap().starts_with(if complete {
                    "supported native rows retained"
                } else {
                    "native state batch did not confirm success"
                }),
                "{first}"
            );
            if !complete {
                damage(path, "DROP TRIGGER fail_state_final");
            }
            let retained = observe_all(path);
            let progress: Value = serde_json::from_str(
                retained["daemon_config"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|r| r["key"].as_str().unwrap().starts_with("import-state:"))
                    .unwrap()["value"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(progress["complete"], complete);
            assert_eq!(progress["retries"], 1);
            match fault {
                "extra_key" | "premature_key" => damage(
                    path,
                    &format!(
                        "INSERT INTO import_manifest SELECT substr(key,length('import-state:')+1),'state','{}',json_extract(value,'$.source.sha256'),0 FROM daemon_config WHERE key LIKE 'import-state:%'",
                        if fault == "extra_key" {
                            "unexpected-state-source"
                        } else {
                            "state.json"
                        }
                    ),
                ),
                "wrong_key" => damage(
                    path,
                    "UPDATE import_manifest SET entity_id='unexpected-state-source' WHERE entity='state'",
                ),
                "wrong_hash" => damage(
                    path,
                    "UPDATE import_manifest SET source_sha256=printf('%064d',0) WHERE entity='state'",
                ),
                _ => unreachable!(),
            }
            fs::create_dir_all(path.join("source/.orchestry/templates")).unwrap();
            fs::write(
                path.join("source/.orchestry/templates/aaa.md"),
                b"new work waits for valid state provenance",
            )
            .unwrap();
            let before = observe_all(path);
            let resumed = run(path, &["--resume"], 1);
            assert_eq!(
                resumed["imported"], 0,
                "complete={complete}, {fault}: {resumed}"
            );
            assert!(
                resumed["detail"]
                    .as_str()
                    .unwrap()
                    .starts_with("native state prefix check refused resume"),
                "{resumed}"
            );
            assert_eq!(observe_all(path), before, "complete={complete}, {fault}");
            assert_eq!(
                fs::read(path.join("source/.orchestry/state.json")).unwrap(),
                state
            );
            assert!(!path.join("source/.orch-project").exists());
            // Remove only the synthetic drift: the same checkpoint must remain
            // resumable, and a subsequent replay must leave every SQL row intact.
            match fault {
                "extra_key" => damage(
                    path,
                    "DELETE FROM import_manifest WHERE entity='state' AND entity_id='unexpected-state-source'",
                ),
                "premature_key" => damage(path, "DELETE FROM import_manifest WHERE entity='state'"),
                "wrong_key" => damage(
                    path,
                    "UPDATE import_manifest SET entity_id='state.json' WHERE entity='state'",
                ),
                "wrong_hash" => damage(
                    path,
                    "UPDATE import_manifest SET source_sha256=(SELECT json_extract(value,'$.source.sha256') FROM daemon_config WHERE key LIKE 'import-state:%') WHERE entity='state'",
                ),
                _ => unreachable!(),
            }
            let resumed = run(path, &["--resume"], 1);
            assert!(
                resumed["detail"]
                    .as_str()
                    .unwrap()
                    .starts_with("supported native rows retained"),
                "{resumed}"
            );
            assert_eq!(observe_all(path)["templates"].as_array().unwrap().len(), 1);
            let after = observe_all(path);
            run(path, &["--resume"], 1);
            assert_eq!(observe_all(path), after);
        }
    }
}
