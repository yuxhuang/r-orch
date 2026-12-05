use serde_json::{Value, json};
use std::{fs, path::Path, process::Command};

fn source_run() -> Value {
    json!({"id":"run_legacy","task_id":"task_missing","agent_id":"agent_missing",
        "attempt":0,"status":"succeeded","started_at":"opaque",
        "workspace_path":"/never/open/this","prompt":"legacy prompt","pid":123,
        "tokens":{"input":0,"output":0,"reasoning":0,"total":18446744073709551615u64,
            "cache_read":0,"cache_write":0}})
}
fn put(root: &Path, bytes: &[u8]) {
    let dir = root.join("source/.orchestry/runs");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("run_legacy.json"), bytes).unwrap();
}
pub(super) fn run(root: &Path, args: &[&str], exit: i32) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_orch"))
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_HOME", root.join("data"))
        .env("ORCH_SOCKET", root.join("socket"))
        .current_dir(root)
        .args(["--json", "import", "--from"])
        .arg(root.join("source"))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
// Stop the real importer at its final transaction. All retained rows and the
// unfinished marker are produced by the importer, including its source baseline.
// This fixture deliberately does not manufacture a completed import then erase it.
pub(super) fn unfinished(root: &Path, args: &[&str]) -> Value {
    let destination = root
        .join("data")
        .join(orch_infra::data_dir::paths::default_name(&root.join("source")).unwrap());
    unfinished_at(root, &destination, || {
        let mut arguments = args.to_vec();
        arguments.push("--resume");
        run(root, &arguments, 1)
    })
}

pub(super) fn unfinished_at(
    root: &Path,
    destination: &Path,
    import: impl FnOnce() -> Value,
) -> Value {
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

#[test]
fn legacy_process_start_is_reported_and_ignored_in_dry_write_and_resume() {
    for identity in [
        json!(123),
        json!("linux:boot:123"),
        json!({"pid":123}),
        json!(["nested"]),
        json!(true),
        json!(null),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut value = source_run();
        value["process_start"] = identity;
        // Neither a source token nor an alleged format can select the native reader.
        value["format"] = json!("native");
        let bytes = serde_json::to_vec(&value).unwrap();
        put(root.path(), &bytes);
        let dry = run(root.path(), &["--dry-run"], 0);
        assert!(!root.path().join("data").exists());
        let write = run(root.path(), &[], 0);
        let resumed = run(root.path(), &["--resume"], 0);
        for report in [&dry, &write] {
            assert_eq!(report["preflight"]["counts"]["runs"], 1);
            let notes = report["preflight"]["notes"]["listed"].as_array().unwrap();
            assert_eq!(
                notes
                    .iter()
                    .filter(|n| n["rule"] == "legacy_run_process_start"
                        && n["path"] == ".orchestry/runs/run_legacy.json")
                    .count(),
                1
            );
        }
        assert_eq!(dry["preflight"], write["preflight"]);
        assert!(resumed["preflight"].is_null());
        assert_eq!(write["unfinished"], false);
        assert_eq!(resumed["unfinished"], false);
        assert_eq!(
            fs::read(root.path().join("source/.orchestry/runs/run_legacy.json")).unwrap(),
            bytes
        );
        assert!(root.path().join("source/.orch-project").exists());
    }
}
#[test]
fn stripping_unknown_identity_preserves_other_legacy_run_refusals() {
    for malformed in [
        serde_json::to_string(&source_run()).unwrap().replacen(
            "\"attempt\":0",
            "\"attempt\":0,\"attempt\":1",
            1,
        ),
        serde_json::to_string(&source_run()).unwrap().replacen(
            "\"attempt\":0",
            "\"attempt\":-1",
            1,
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let bytes = malformed.replacen('{', "{\"process_start\":{\"untrusted\":true},", 1);
        put(root.path(), bytes.as_bytes());
        let dry = run(root.path(), &["--dry-run"], 2);
        let write = run(root.path(), &[], 2);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(write["imported"], 0);
        assert!(!root.path().join("data").exists());
    }
}
