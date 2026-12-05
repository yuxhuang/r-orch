//! Synthetic bounded team import, completion and read-only replay.
#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn team(id: &str) -> Value {
    json!({"id":id,"name":"same name","description":"exact\ntext é",
        "status":"paused","members":[
            {"agent_id":"absent","role":"member","joined_at":"opaque"},
            {"agent_id":"absent","role":"lead","joined_at":"other"}],
        "task_pool":["missing","missing","other"],"lead_agent_id":"absent",
        "created_at":"opaque","updated_at":"2026-01-01T00:00:00.1239+02:00",
        "config":{"auto_claim":false,"max_concurrent_tasks":0,"message_ttl_ms":18446744073709551615u64}})
}
fn put(root: &Path, id: &str, value: &Value) {
    let dir = root.join("source/.orchestry/teams");
    fs::create_dir_all(&dir).unwrap();
    fs::write(
        dir.join(format!("{id}.yml")),
        serde_yaml_ng::to_string(value).unwrap(),
    )
    .unwrap();
}
fn command(program: impl AsRef<std::ffi::OsStr>, root: &Path) -> Command {
    let mut cmd = Command::new(program);
    cmd.env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_HOME", root.join("data"))
        .env("ORCH_SOCKET", root.join("socket"))
        .current_dir(root);
    cmd
}
fn run(root: &Path, args: &[&str], exit: i32) -> Value {
    let output = command(env!("CARGO_BIN_EXE_orch"), root)
        .args(["--json", "import", "--from"])
        .arg(root.join("source"))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["exit_code"], exit);
    value
}
// Stop the real importer at its final transaction. All retained rows and the
// unfinished marker are produced by the importer, including its source baseline.
// This fixture deliberately does not manufacture a completed import then erase it.
fn unfinished(root: &Path, args: &[&str]) -> Value {
    let destination = root
        .join("data")
        .join(orch_infra::data_dir::paths::default_name(&root.join("source")).unwrap());
    unfinished_at(root, &destination, || {
        let mut arguments = args.to_vec();
        arguments.push("--resume");
        run(root, &arguments, 1)
    })
}

fn unfinished_at(root: &Path, destination: &Path, import: impl FnOnce() -> Value) -> Value {
    let destination = destination.to_owned();
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            use orch_infra::data_dir::{DataDir, Holder, LockKind};
            use orch_infra::sqlite::{SqliteStorage, StorageOptions};
            use std::os::unix::fs::PermissionsExt;
            let data_home = destination.parent().unwrap();
            fs::create_dir_all(data_home).unwrap();
            fs::set_permissions(data_home, fs::Permissions::from_mode(0o700)).unwrap();
            let data = std::sync::Arc::new(DataDir::acquire(&destination, &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "unfinished import fixture".into(),
            }).unwrap());
            SqliteStorage::open(data, StorageOptions::default()).unwrap().close().await.unwrap();
            destination.join("orch.db")
        })
    }).join().map(|database| {
        let sql = |statement: &str| {
            let output = Command::new("/usr/bin/python3").env_clear()
                .env("HOME", root.join("home")).env("TMPDIR", root)
                .args(["-I", "-c", "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"])
                .arg(&database).arg(statement).output().unwrap();
            assert!(output.status.success(), "{output:?}");
        };
        sql("CREATE TRIGGER hold_import_completion BEFORE DELETE ON daemon_config WHEN OLD.key LIKE 'import:%' BEGIN SELECT RAISE(ABORT,'synthetic completion interruption'); END");
        let result = import();
        assert_eq!(result["unfinished"], true, "{result}");
        assert_eq!(result["detail"], "completion transaction did not confirm success; retry with --resume", "fixture must reach the final transaction");
        sql("DROP TRIGGER hold_import_completion");
        result
    }).unwrap()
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
    let output = command("python3", root)
        .args(["-I", "-c", script])
        .arg(database(root))
        .output()
        .expect("Linux importer tests require Python sqlite3");
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
// Fresh process and mode=ro connection after each CLI writer exits.
fn observe(root: &Path) -> Value {
    sql(
        root,
        r#"import sqlite3,sys,json,pathlib,hashlib
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
s={}
for table in ['teams','team_members','team_tasks','entity_details','entity_blob_refs','import_manifest','project_config','templates']:
 cur=c.execute('SELECT * FROM '+table)
 keys=[x[0] for x in cur.description]
 s[table]=sorted([dict(zip(keys,r)) for r in cur.fetchall()],key=lambda r:json.dumps(r,sort_keys=True))
s['teams'].sort(key=lambda r:r['position'])
s['payloads']={r['entity_key']:json.loads(r['detail']) for r in s['entity_details'] if r['family']=='team'}
for identity,payload in s['payloads'].items():
 if isinstance(payload.get('description'),dict):
  ref=payload['description']['$blob']
  chunks=sorted([r for r in s['entity_blob_refs'] if r['family']=='team' and r['entity_key']==identity and r['locator']=='/description'],key=lambda r:r['ordinal'])
  assert len(chunks)==ref['chunks']
  content=b''
  for r in chunks:
   h=r['sha256'];data=(pathlib.Path(sys.argv[1]).parent/'blobs'/'sha256'/h[:2]/h[2:4]/h).read_bytes()
   assert len(data)==r['size'] and hashlib.sha256(data).hexdigest()==h
   content+=data
  assert len(content)==ref['bytes'] and hashlib.sha256(content).hexdigest()==ref['sha256']
  payload['description']=content.decode('utf-8')
print(json.dumps(s));c.close()"#,
    )
}
#[test]
fn real_cli_teams_preserve_exact_payload_filename_order_and_unchanged_resume() {
    let root = tempfile::tempdir().unwrap();
    let ids = ["z", "a", "a-b", "B"];
    for id in ids {
        put(root.path(), id, &team(id));
    }
    let dry = run(root.path(), &["--dry-run"], 0);
    assert!(!root.path().join("data").exists());
    let write = run(root.path(), &[], 0);
    assert_eq!(dry["preflight"], write["preflight"]);
    assert_eq!(write["unfinished"], false);
    let before = observe(root.path());
    let rows = before["teams"].as_array().unwrap();
    assert_eq!(rows.len(), ids.len());
    for (index, id) in ["B", "a-b", "a", "z"].iter().enumerate() {
        assert_eq!(rows[index]["id"], *id);
        assert_eq!(rows[index]["position"], index + 1);
        assert_eq!(rows[index]["revision"], 1);
        assert_eq!(before["payloads"][id], team(id));
    }
    let resumed = run(root.path(), &["--resume"], 0);
    assert_eq!(resumed["unfinished"], false);
    assert_eq!(resumed["imported"], 0);
    assert!(resumed["preflight"].is_null());
    assert_eq!(observe(root.path()), before);
    assert!(root.path().join("source/.orch-project").exists());
}
#[test]
fn retained_team_source_native_and_position_drift_refuse_before_new_rows() {
    for drift in [
        "hash",
        "missing",
        "payload",
        "projection",
        "position",
        "earlier_filename",
    ] {
        let root = tempfile::tempdir().unwrap();
        put(root.path(), "retained", &team("retained"));
        unfinished(root.path(), &[]);
        assert_eq!(observe(root.path())["teams"].as_array().unwrap().len(), 1);
        fs::create_dir_all(root.path().join("source/.orchestry/templates")).unwrap();
        fs::write(
            root.path().join("source/.orchestry/templates/new.md"),
            "unseen",
        )
        .unwrap();
        put(root.path(), "zz_new", &team("zz_new"));
        match drift {
            "hash" => {
                let mut v = team("retained");
                v["name"] = json!("changed");
                put(root.path(), "retained", &v);
            }
            "missing" => {
                fs::remove_file(root.path().join("source/.orchestry/teams/retained.yml")).unwrap();
            }
            "projection" => {
                sql(
                    root.path(),
                    r#"import sqlite3,sys,json
c=sqlite3.connect(sys.argv[1]);c.execute("UPDATE teams SET name='damaged'");c.commit();print('null')"#,
                );
            }
            "payload" => {
                sql(
                    root.path(),
                    r#"import sqlite3,sys,json,hashlib
c=sqlite3.connect(sys.argv[1])
d=json.loads(c.execute("SELECT detail FROM entity_details WHERE family='team'").fetchone()[0]);d['name']='changed'
b=json.dumps(d,ensure_ascii=False,separators=(',',':')).encode('utf-8')
c.execute("UPDATE teams SET name='changed'")
c.execute("UPDATE entity_details SET detail=?,detail_bytes=?,detail_sha256=? WHERE family='team'",(b.decode('utf-8'),len(b),hashlib.sha256(b).hexdigest()))
c.commit();print('null')"#,
                );
            }
            "position" => {
                sql(
                    root.path(),
                    r#"import sqlite3,sys,json
c=sqlite3.connect(sys.argv[1]);c.execute("UPDATE teams SET position=77");c.commit();print('null')"#,
                );
            }
            "earlier_filename" => put(root.path(), "aa_new", &team("aa_new")),
            _ => unreachable!(),
        }
        let before = observe(root.path());
        let refusal = run(root.path(), &["--resume"], 1);
        assert_eq!(refusal["imported"], 0, "{drift}: {refusal}");
        assert_eq!(observe(root.path()), before, "{drift}");
    }
}
#[test]
fn bad_team_documents_refuse_in_both_modes_without_destination() {
    for contents in ["id: wrong\n", "id: !custom a\n", "---\n{}\n---\n{}\n"] {
        let root = tempfile::tempdir().unwrap();
        put(root.path(), "a", &team("a"));
        fs::write(root.path().join("source/.orchestry/teams/a.yml"), contents).unwrap();
        let dry = run(root.path(), &["--dry-run"], 2);
        let write = run(root.path(), &[], 2);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(write["imported"], 0);
        assert!(!root.path().join("data").exists());
    }
}

#[test]
fn large_team_description_is_byte_exact_after_cli_shutdown() {
    let root = tempfile::tempdir().unwrap();
    let mut expected = team("large");
    let description = "é\nsynthetic ".repeat(7000);
    assert!(description.len() > 65536);
    expected["description"] = json!(description);
    put(root.path(), "large", &expected);
    let dry = run(root.path(), &["--dry-run"], 0);
    assert!(!root.path().join("data").exists());
    let write = run(root.path(), &[], 0);
    assert_eq!(dry["preflight"], write["preflight"]);
    let observed = observe(root.path());
    assert_eq!(observed["teams"][0]["description_form"], 1);
    assert_eq!(observed["payloads"]["large"], expected);
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), observed);
}

#[test]
fn every_team_filename_is_imported_past_preview_and_batch_boundaries() {
    let root = tempfile::tempdir().unwrap();
    for i in (0..1002).rev() {
        let id = format!("team{i:04}");
        put(root.path(), &id, &team(&id));
    }
    unfinished(root.path(), &[]);
    let observed = observe(root.path());
    let rows = observed["teams"].as_array().unwrap();
    assert_eq!(rows.len(), 1002);
    for (i, row) in rows.iter().enumerate() {
        let id = format!("team{i:04}");
        assert_eq!(row["id"], id);
        assert_eq!(row["position"], i + 1);
        assert_eq!(observed["payloads"][&id], team(&id));
    }
    put(root.path(), "zz_append", &team("zz_append"));
    run(root.path(), &["--resume"], 0);
    let appended = observe(root.path());
    assert_eq!(appended["teams"].as_array().unwrap().len(), 1003);
    assert_eq!(appended["teams"][1002]["id"], "zz_append");
    assert_eq!(appended["teams"][1002]["position"], 1003);
}

#[test]
fn team_links_are_refused_without_following_the_source_name() {
    for kind in ["symlink", "hardlink", "fifo"] {
        let root = tempfile::tempdir().unwrap();
        let canary = root.path().join("outside.yml");
        fs::write(&canary, serde_yaml_ng::to_string(&team("a")).unwrap()).unwrap();
        let dir = root.path().join("source/.orchestry/teams");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.yml");
        match kind {
            "symlink" => std::os::unix::fs::symlink(&canary, &path).unwrap(),
            "hardlink" => fs::hard_link(&canary, &path).unwrap(),
            "fifo" => nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRUSR).unwrap(),
            _ => unreachable!(),
        }
        let before = fs::read(&canary).unwrap();
        let dry = run(root.path(), &["--dry-run"], 2);
        let write = run(root.path(), &[], 2);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(write["imported"], 0);
        assert!(!root.path().join("data").exists());
        assert_eq!(fs::read(&canary).unwrap(), before);
        assert!(
            write["preflight"]["refusals"]["listed"]
                .as_array()
                .unwrap()
                .iter()
                .any(|f| f["rule"] == "file_kind" && f["path"] == ".orchestry/teams/a.yml")
        );
    }
}
