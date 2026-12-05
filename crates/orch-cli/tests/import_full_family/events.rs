use super::legacy_runs::run;
use serde_json::{Value, json};
use std::{fs, path::Path, process::Command};

fn source(root: &Path) {
    let dir = root.join("source/.orchestry/runs");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("run_events.json"),
        serde_json::to_vec(&json!({
            "id":"run_events", "task_id":"task_missing", "agent_id":"agent_missing",
            "attempt":1,"status":"succeeded","started_at":"opaque",
            "workspace_path":"/not/opened","prompt":"p"
        }))
        .unwrap(),
    )
    .unwrap();
    fs::write(
        dir.join("run_events.jsonl"),
        concat!(
            "{\"timestamp\":\"opaque\",\"type\":\"agent_output\",\"data\":\"é雪\"}\r\n",
            "broken\n\n",
            "{\"timestamp\":\"tail\",\"type\":\"done\",\"data\":null}"
        ),
    )
    .unwrap();
}
fn observe(root: &Path) -> Value {
    let db = fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.exists())
        .unwrap();
    let output = Command::new("python3").env_clear().args(["-I","-c", r#"import sqlite3,json,sys
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
print(json.dumps({t:list(c.execute('SELECT * FROM '+t)) for t in ['run_events','run_event_gaps','import_manifest','leases','intents']}))"#]).arg(db).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
#[test]
fn physical_events_gaps_and_final_line_survive_real_cli_resume() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_eq!(dry["preflight"]["counts"]["run_events"], 2);
    run(root.path(), &[], 0);
    let before = observe(root.path());
    let events = before["run_events"].as_array().unwrap();
    assert_eq!(events.len(), 2, "events must be persisted");
    assert_eq!(events[0][2], 1);
    assert_eq!(events[1][2], 4);
    let event: Value = serde_json::from_str(events[0][5].as_str().unwrap()).unwrap();
    assert_eq!(event["data"], "é雪");
    assert_eq!(before["run_event_gaps"][0][2], 1);
    assert_eq!(before["run_event_gaps"][0][3], 2);
    assert_eq!(before["leases"], json!([]));
    assert_eq!(before["intents"], json!([]));
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), before);
}

fn database(root: &Path) -> std::path::PathBuf {
    fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.exists())
        .unwrap()
}
fn change(root: &Path, sql: &str) {
    let out=Command::new("python3").env_clear().args(["-I","-c","import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"])
        .arg(database(root)).arg(sql).output().unwrap();
    assert!(out.status.success(), "{out:?}");
}
#[test]
fn event_drift_refuses_before_an_appended_template() {
    for mutation in [
        "UPDATE run_events SET payload='{}' WHERE seq=1",
        "UPDATE run_events SET at=12 WHERE seq=1",
        "UPDATE run_events SET type='error' WHERE seq=1",
        "DELETE FROM run_events WHERE seq=1",
        "UPDATE run_event_gaps SET dropped=1",
        "DELETE FROM run_event_gaps",
        "UPDATE daemon_config SET value=json_set(value,'$.last',123) WHERE key LIKE 'import-events:%'",
        "INSERT INTO run_events SELECT project_id,run_id,9,0,'done','{}' FROM run_events LIMIT 1",
        "UPDATE daemon_config SET value=json_set(value,'$.complete',1,'$.items',1,'$.events',1,'$.gaps',0) WHERE key LIKE 'import-events:%'; DELETE FROM run_event_gaps; DELETE FROM run_events WHERE seq=4",
    ] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        super::legacy_runs::unfinished(root.path(), &[]);
        change(root.path(), mutation);
        let before = observe(root.path());
        let dir = root.path().join("source/.orchestry/templates");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("new.md"), "must not persist").unwrap();
        let result = run(root.path(), &["--resume"], 1);
        assert_eq!(result["imported"], 0, "{mutation}: {result}");
        assert_eq!(observe(root.path()), before, "{mutation}");
    }
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    super::legacy_runs::unfinished(root.path(), &[]);
    let before = observe(root.path());
    let file = root.path().join("source/.orchestry/runs/run_events.jsonl");
    let bytes = fs::read_to_string(&file).unwrap().replace("tail", "fail");
    fs::write(file, bytes).unwrap();
    let result = run(root.path(), &["--resume"], 1);
    assert_eq!(result["imported"], 0);
    assert_eq!(observe(root.path()), before);
}
#[test]
fn event_batch_failure_rolls_back_and_resume_keeps_physical_sequence() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    fs::remove_file(root.path().join("source/.orchestry/runs/run_events.jsonl")).unwrap();
    super::legacy_runs::unfinished(root.path(), &[]);
    change(
        root.path(),
        "CREATE TRIGGER event_fault BEFORE INSERT ON run_events WHEN NEW.seq=70 BEGIN SELECT RAISE(ABORT,'synthetic event fault'); END;",
    );
    let line = "{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":null}\n";
    fs::write(
        root.path().join("source/.orchestry/runs/run_events.jsonl"),
        line.repeat(130),
    )
    .unwrap();
    run(root.path(), &["--resume"], 1);
    assert_eq!(
        observe(root.path())["run_events"].as_array().unwrap().len(),
        64
    );
    change(root.path(), "DROP TRIGGER event_fault");
    run(root.path(), &["--resume"], 0);
    let after = observe(root.path());
    assert_eq!(after["run_events"].as_array().unwrap().len(), 130);
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), after);
}
#[tokio::test]
async fn first_native_event_reader_returns_original_values_and_gaps() {
    use orch_core::store::{Caller, Principal, Storage};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    let rows = observe(root.path());
    let project = rows["run_events"][0][0].as_str().unwrap().to_owned();
    let db = database(root.path());
    let data = std::sync::Arc::new(
        DataDir::acquire(
            db.parent().unwrap(),
            &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "event observer".into(),
            },
        )
        .unwrap(),
    );
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let view = storage
        .read(Caller {
            project,
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        })
        .await
        .unwrap();
    let events = view.read_events("run_events", 0, 1000).await.unwrap();
    assert_eq!(events.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![1, 4]);
    assert_eq!(events[0].event.data, json!("é雪"));
    assert_eq!(events[1].event.timestamp, "tail");
    let gaps = view.read_event_gaps("run_events").await.unwrap();
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0].after_seq, 1);
    assert_eq!(gaps[0].dropped, 2);
    drop(view);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn event_second_read_hashes_rejected_lines_and_exact_line_endings() {
    use orch_infra::import::preflight::{self, Options};
    for (before, after) in [("bad\n", "BAD\n"), ("bad\n", "bad\r\n")] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        let file = root.path().join("source/.orchestry/runs/run_events.jsonl");
        fs::write(&file, before).unwrap();
        let prepared = preflight::prepare(
            root.path().join("source"),
            Options::default(),
            std::sync::Arc::new(preflight::SystemProbe),
        )
        .await
        .unwrap();
        fs::write(&file, after).unwrap();
        match prepared.open_events(0) {
            Ok(mut stream) => assert!(stream.next_batch().is_err()),
            Err(_) => assert_ne!(before.len(), after.len()),
        }
    }
}

#[test]
fn unusable_physical_lines_are_one_gap_without_truncating_the_tail() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let event = b"{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":null}";
    let mut bytes = event.to_vec();
    bytes.push(b'\n');
    bytes.extend(std::iter::repeat_n(b'x', 65537));
    bytes.push(b'\n');
    bytes.extend([0xff, b'\n']);
    bytes.extend(std::iter::repeat_n(b'[', 65));
    bytes.extend(std::iter::repeat_n(b']', 65));
    bytes.push(b'\n');
    bytes.extend_from_slice(event);
    let path = root.path().join("source/.orchestry/runs/run_events.jsonl");
    fs::write(&path, &bytes).unwrap();
    let preview = run(root.path(), &["--dry-run"], 0);
    assert_eq!(preview["preflight"]["counts"]["run_events"], 2);
    assert_eq!(preview["preflight"]["counts"]["run_event_gaps"], 1);
    run(root.path(), &[], 0);
    let rows = observe(root.path());
    assert_eq!(rows["run_events"][1][2], 5);
    assert_eq!(rows["run_event_gaps"][0][3], 3);
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), rows);
    assert_eq!(fs::read(path).unwrap(), bytes);
}
