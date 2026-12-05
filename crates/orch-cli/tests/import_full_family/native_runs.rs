use super::legacy_runs::run;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

fn put(root: &Path, id: &str, start: &str, attempt: u32) {
    let dir = root.join("source/.orchestry/runs");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join(format!("{id}.json")),serde_json::to_vec(&json!({
        "id":id,"task_id":"task_missing","agent_id":"agent_missing","attempt":attempt,
        "status":"succeeded","started_at":start,"finished_at":"unchanged opaque",
        "workspace_path":"/never/open/this","prompt":"prompt é","pid":123,"process_start":123,
        "tokens":{"input":0,"output":0,"reasoning":0,"total":18446744073709551615u64,"cache_read":0,"cache_write":0}
    })).unwrap()).unwrap();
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
    let output = Command::new("python3")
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
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
c.row_factory=sqlite3.Row
s={t:[dict(r) for r in c.execute('SELECT * FROM '+t)] for t in ['runs','counters','task_epochs','import_manifest','leases','intents']}
s['runs'].sort(key=lambda r:r['position'])
print(json.dumps(s))"#,
    )
}
#[test]
fn real_cli_persists_q1_tuples_without_changing_source_positions_or_observations() {
    let root = tempfile::tempdir().unwrap();
    for (id, start, attempt) in [
        ("run_a", "2026-01-01T00:00:00.0000000002Z", 0),
        ("run_b", "2026-01-01T01:00:00.0000000001+01:00", 0),
        ("run_c", "2026-01-01T00:00:00.00000000010Z", 3),
        ("run_d", "opaque", 3),
        ("run_e", "opaque", 3),
        ("run_f", " other", 4),
    ] {
        put(root.path(), id, start, attempt);
    }
    let dry = run(root.path(), &["--dry-run"], 0);
    assert!(!root.path().join("data").exists());
    let write = run(root.path(), &[], 0);
    assert_eq!(dry["preflight"], write["preflight"]);
    assert_eq!(write["unfinished"], false);
    let first = observe(root.path());
    let rows = first["runs"].as_array().unwrap();
    assert_eq!(rows.len(), 6, "all checked Runs must persist");
    let expected = [
        (3, 0, Value::Null),
        (1, 1, json!(0)),
        (2, 1, json!(3)),
        (5, 0, Value::Null),
        (6, 0, Value::Null),
        (4, 1, json!(4)),
    ];
    for (i, (row, (number, counted, attempt))) in rows.iter().zip(expected).enumerate() {
        assert_eq!(row["position"], i + 1);
        assert_eq!(row["run_no"], number);
        assert_eq!(row["epoch"], number);
        assert_eq!(row["counted"], counted);
        assert_eq!(row["attempt_no"], attempt);
        for field in [
            "tokens_input",
            "tokens_output",
            "tokens_reasoning",
            "tokens_cache_read",
            "tokens_cache_write",
            "model",
            "adapter_version",
            "tokens_total",
        ] {
            assert!(row[field].is_null(), "{field}: {row}");
        }
        assert!(!row["local"].as_str().unwrap().contains("process_start"));
    }
    assert_eq!(dry["preflight"]["counts"]["uncounted_runs"], 3);
    assert_eq!(first["task_epochs"][0]["next_epoch"], 7);
    assert!(first["leases"].as_array().unwrap().is_empty());
    assert!(first["intents"].as_array().unwrap().is_empty());
    let resumed = run(root.path(), &["--resume"], 0);
    assert!(resumed["preflight"].is_null());
    assert_eq!(observe(root.path()), first);
}

#[test]
fn retained_run_source_tuple_branch_and_counter_drift_refuse_before_new_work() {
    for mutation in [
        "DELETE FROM counters WHERE name LIKE 'claimed_run:run_no:%'",
        "UPDATE counters SET value=-1 WHERE name LIKE 'claimed_run:attempt_no:%'",
        "UPDATE counters SET value=0 WHERE name LIKE 'claimed_run:run_no:%'",
        "UPDATE task_epochs SET next_epoch=1",
        "DELETE FROM task_epochs",
        "DELETE FROM counters WHERE name='position:run'",
        "UPDATE counters SET value=-1 WHERE name='position:run'",
        "UPDATE counters SET value=0 WHERE name='position:run'",
        "UPDATE runs SET branch='drift'",
        "UPDATE runs SET run_no=17,epoch=17",
        "UPDATE runs SET tokens_input=0",
        "UPDATE runs SET worker_id='fabricated'",
    ] {
        let root = tempfile::tempdir().unwrap();
        put(root.path(), "run_z", "opaque", 3);
        super::legacy_runs::unfinished(root.path(), &[]);
        sql(
            root.path(),
            &format!(
                "import sqlite3,sys,json\nc=sqlite3.connect(sys.argv[1]);c.executescript({mutation:?});c.commit();print('null')"
            ),
        );
        let before = observe(root.path());
        let templates = root.path().join("source/.orchestry/templates");
        fs::create_dir_all(&templates).unwrap();
        fs::write(templates.join("unseen.md"), "must not persist").unwrap();
        let refused = run(root.path(), &["--resume"], 1);
        assert_eq!(refused["imported"], 0, "{mutation}: {refused}");
        assert_eq!(observe(root.path()), before, "{mutation}");
    }
    let root = tempfile::tempdir().unwrap();
    put(root.path(), "run_z", "opaque", 3);
    super::legacy_runs::unfinished(root.path(), &[]);
    let before = observe(root.path());
    put(root.path(), "run_a", "before", 0);
    // Drift in an ignored field still changes the original source hash.
    let path = root.path().join("source/.orchestry/runs/run_z.json");
    let mut source: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    source["process_start"] = json!("different ignored identity");
    fs::write(path, serde_json::to_vec(&source).unwrap()).unwrap();
    let refused = run(root.path(), &["--resume"], 1);
    assert_eq!(refused["imported"], 0);
    assert_eq!(observe(root.path()), before);
}

#[test]
fn recorded_proof_branch_is_exact_and_only_on_q1_final_run() {
    let root = tempfile::tempdir().unwrap();
    put(root.path(), "run_z", "2026-01-01T00:00:00Z", 1);
    put(root.path(), "run_a", "opaque", 0);
    let mut task = orch_core::test_support::make_task();
    task.id = "task_missing".into();
    task.proof = Some(orch_domain::task::TaskProof {
        branch: Some("feature/opaque-é\n".into()),
        ..Default::default()
    });
    let dir = root.path().join("source/.orchestry/tasks");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("task_missing.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    run(root.path(), &[], 0);
    let rows = observe(root.path());
    assert_eq!(rows["runs"][0]["id"], "run_a");
    assert_eq!(rows["runs"][0]["branch"], "feature/opaque-é\n");
    assert!(rows["runs"][1]["branch"].is_null());
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), rows);
}

#[test]
fn real_cli_retains_all_runs_beyond_preview_limit_and_resumes_without_revisions() {
    let root = tempfile::tempdir().unwrap();
    for i in 0..1001 {
        put(root.path(), &format!("run_{i:04}"), "opaque", i);
    }
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_eq!(dry["preflight"]["counts"]["runs"], 1001);
    assert!(!root.path().join("data").exists());
    let write = run(root.path(), &[], 0);
    assert_eq!(write["preflight"], dry["preflight"]);
    let before = observe(root.path());
    let rows = before["runs"].as_array().unwrap();
    assert_eq!(rows.len(), 1001);
    assert_eq!(rows.last().unwrap()["run_no"], 1001);
    assert_eq!(rows.last().unwrap()["position"], 1001);
    assert!(rows.iter().all(|r| r["revision"] == 1));
    assert_eq!(before["task_epochs"][0]["next_epoch"], 1002);
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), before);
}

#[test]
fn larger_valid_watermarks_survive_resume_and_new_source_runs_keep_source_positions() {
    let root = tempfile::tempdir().unwrap();
    put(root.path(), "run_a", "opaque", 0);
    super::legacy_runs::unfinished(root.path(), &[]);
    sql(
        root.path(),
        r#"import sqlite3,sys
c=sqlite3.connect(sys.argv[1]);c.execute("UPDATE counters SET value=42 WHERE name='position:run' OR name LIKE 'claimed_run:%'");c.execute('UPDATE task_epochs SET next_epoch=43');c.commit();print('null')"#,
    );
    let retained = observe(root.path());
    super::legacy_runs::unfinished(root.path(), &[]);
    assert_eq!(observe(root.path()), retained);
    put(root.path(), "run_z", "zzzz", 5);
    run(root.path(), &["--resume"], 0);
    let appended = observe(root.path());
    assert_eq!(appended["runs"][0], retained["runs"][0]);
    assert_eq!(appended["runs"][1]["position"], 2);
    assert_eq!(appended["runs"][1]["run_no"], 2);
    assert_eq!(appended["task_epochs"][0]["next_epoch"], 43);
    let counters = appended["counters"].as_array().unwrap();
    assert!(
        counters
            .iter()
            .filter(|r| r["name"].as_str().unwrap().starts_with("claimed_run:")
                || r["name"] == "position:run")
            .all(|r| r["value"] == 42)
    );
}

#[test]
fn non_rfc3339_offset_bounds_remain_opaque_and_valid_extreme_offsets_keep_instants() {
    for (offset, expected_b) in [
        ("+24:00", 3),
        ("-24:00", 3),
        ("+25:59", 3),
        ("+23:60", 3),
        ("+23:59", 1),
        ("-23:59", 2),
    ] {
        let root = tempfile::tempdir().unwrap();
        put(root.path(), "run_a", "2026-01-01T00:00:00Z", 0);
        let started = format!("2026-01-01T00:00:00.00000000010{offset}");
        put(root.path(), "run_b", &started, 0);
        put(root.path(), "run_c", "2026-01-03T00:00:00Z", 1);
        let mut task = orch_core::test_support::make_task();
        task.id = "task_missing".into();
        task.proof = Some(orch_domain::task::TaskProof {
            branch: Some("exact-branch".into()),
            ..Default::default()
        });
        let dir = root.path().join("source/.orchestry/tasks");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join("task_missing.yml"),
            serde_yaml_ng::to_string(&task).unwrap(),
        )
        .unwrap();
        let dry = run(root.path(), &["--dry-run"], 0);
        let write = run(root.path(), &[], 0);
        assert_eq!(dry["preflight"], write["preflight"]);
        let observed = observe(root.path());
        let rows = observed["runs"].as_array().unwrap();
        let b = &rows[1];
        assert_eq!(b["run_no"], expected_b, "{offset}: {observed}");
        assert_eq!(b["epoch"], expected_b);
        assert_eq!(b["started_at_text"], started);
        assert_eq!(b["counted"], i32::from(expected_b == 1));
        assert_eq!(
            b["attempt_no"],
            if expected_b == 1 {
                json!(0)
            } else {
                Value::Null
            }
        );
        let last = rows.iter().find(|r| r["run_no"] == 3).unwrap();
        assert_eq!(last["branch"], "exact-branch");
        assert!(
            rows.iter()
                .filter(|r| r["run_no"] != 3)
                .all(|r| r["branch"].is_null())
        );
        run(root.path(), &["--resume"], 0);
        assert_eq!(observe(root.path()), observed);
    }
}

#[test]
fn long_common_prefixes_and_large_final_branch_survive_real_cli_write_and_resume() {
    let root = tempfile::tempdir().unwrap();
    let prefix = "é".repeat(32_768);
    let zeros = "0".repeat(65_536);
    let rows = [
        (
            "run_a",
            "task_missing".to_owned(),
            format!("2026-01-01T00:00:00.{zeros}1Z"),
            0,
        ),
        (
            "run_b",
            "task_missing".to_owned(),
            format!("2026-01-01T01:00:00.{zeros}10+01:00"),
            0,
        ),
        ("run_c", "task_missing".to_owned(), format!("{prefix}b"), 0),
        ("run_d", "task_missing".to_owned(), format!("{prefix}a"), 3),
        ("run_e", format!("{prefix}task-a"), "opaque".into(), 0),
        ("run_f", format!("{prefix}task-b"), "opaque".into(), 0),
        ("run_g", format!("{prefix}task-a"), "opaque".into(), 0),
    ];
    for (id, task, start, attempt) in &rows {
        put(root.path(), id, start, *attempt);
        let path = root
            .path()
            .join(format!("source/.orchestry/runs/{id}.json"));
        let mut value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        value["task_id"] = json!(task);
        fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
    }
    let branch = format!("{prefix}exact-branch\n");
    let mut task = orch_core::test_support::make_task();
    task.id = "task_missing".into();
    task.proof = Some(orch_domain::task::TaskProof {
        branch: Some(branch.clone()),
        ..Default::default()
    });
    let dir = root.path().join("source/.orchestry/tasks");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join("task_missing.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    let dry = run(root.path(), &["--dry-run"], 0);
    assert!(!root.path().join("data").exists());
    let write = run(root.path(), &[], 0);
    assert_eq!(dry["preflight"], write["preflight"]);
    let before = observe(root.path());
    let observed = before["runs"].as_array().unwrap();
    let logical = sql(
        root.path(),
        r#"import sqlite3,sys,json,pathlib,hashlib
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
c.row_factory=sqlite3.Row
base=pathlib.Path(sys.argv[1]).parent/'blobs'/'sha256'
result=[]
for row in c.execute('SELECT * FROM runs ORDER BY position').fetchall():
 def data(locator):
  chunks=[]
  for ordinal,h,size in c.execute("SELECT ordinal,sha256,size FROM entity_blob_refs WHERE project_id=? AND family='run' AND entity_key=? AND locator=? ORDER BY ordinal",(row['project_id'],row['id'],locator)):
   assert ordinal==len(chunks)
   b=(base/h[:2]/h[2:4]/h).read_bytes()
   assert len(b)==size and hashlib.sha256(b).hexdigest()==h
   chunks.append(b)
  return b''.join(chunks)
 detail,size,h=c.execute("SELECT detail,detail_bytes,detail_sha256 FROM entity_details WHERE project_id=? AND family='run' AND entity_key=?",(row['project_id'],row['id'])).fetchone()
 raw=detail.encode() if detail is not None else data('')
 assert len(raw)==size and hashlib.sha256(raw).hexdigest()==h
 value=json.loads(raw)
 fields={}
 for field in ['task_id','started_at']:
  slot=value[field]
  if isinstance(slot,str): fields[field]=slot
  else:
   b=data('/'+field)
   assert hashlib.sha256(b).hexdigest()==slot['$blob']['sha256']
   fields[field]=b.decode()
 result.append(fields)
print(json.dumps(result))"#,
    );
    for (i, (number, counted, attempt)) in [
        (1, 1, json!(0)),
        (2, 0, Value::Null),
        (4, 0, Value::Null),
        (3, 1, json!(3)),
        (1, 1, json!(0)),
        (1, 1, json!(0)),
        (2, 0, Value::Null),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(observed[i]["run_no"], number);
        assert_eq!(observed[i]["epoch"], number);
        assert_eq!(observed[i]["position"], i + 1);
        assert_eq!(observed[i]["counted"], counted);
        assert_eq!(observed[i]["attempt_no"], attempt);
        // Large text uses the codec's physical placeholders. Independently
        // reconstruct the logical values from registered blob objects below.
        assert_eq!(logical[i]["task_id"], rows[i].1);
        assert_eq!(logical[i]["started_at"], rows[i].2);
        assert_eq!(
            observed[i]["branch"],
            if i == 2 { json!(branch) } else { Value::Null }
        );
    }
    assert_eq!(dry["preflight"]["counts"]["uncounted_runs"], 3);
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), before);
}
