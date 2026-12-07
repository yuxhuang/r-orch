use super::legacy_runs::run;
use serde_json::{Value, json};
use std::{fs, path::Path, process::Command};

pub(super) fn source(root: &Path) {
    let base = root.join("source/.orchestry");
    fs::create_dir_all(base.join("tasks")).unwrap();
    let mut task = orch_core::test_support::make_task();
    task.id = "attached".into();
    task.created_at = "2025-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    task.attachments = Some(vec![
        "bytes.bin".into(),
        "missing".into(),
        "../outside".into(),
        "bytes.bin".into(),
    ]);
    fs::write(
        base.join("tasks/attached.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    fs::create_dir_all(base.join("attachments/attached")).unwrap();
    fs::create_dir_all(base.join("attachments/absent")).unwrap();
    fs::write(
        base.join("attachments/attached/bytes.bin"),
        b"\0\xffraw\r\nno newline",
    )
    .unwrap();
    fs::write(
        base.join("attachments/attached/unlisted.bin"),
        b"not declared",
    )
    .unwrap();
    fs::write(base.join("attachments/absent/bytes.bin"), b"no task").unwrap();
}
fn observe(root: &Path) -> Value {
    let db = fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.exists())
        .unwrap();
    let out = Command::new("python3").env_clear().args(["-I", "-c", r#"
import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
print(json.dumps({t:list(c.execute('select * from '+t+' order by 1,2')) for t in ['task_attachments','blobs','daemon_config','leases','intents']}))
"#]).arg(db).output().unwrap();
    assert!(out.status.success(), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}
#[test]
fn only_declared_listed_attachments_get_exact_t11_references() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &["--dry-run"], 0);
    run(root.path(), &[], 0);
    let before = observe(root.path());
    let rows = before["task_attachments"].as_array().unwrap();
    assert_eq!(
        rows.len(),
        1,
        "only the declared existing file of an existing task is linked"
    );
    assert_eq!(rows[0][1], "attached");
    assert_eq!(rows[0][2], "bytes.bin");
    assert_eq!(
        rows[0][3],
        format!("{:x}", Sha256::digest(b"\0\xffraw\r\nno newline"))
    );
    assert_eq!(before["leases"], json!([]));
    assert_eq!(before["intents"], json!([]));
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), before);
}

#[test]
fn first_t11_consumer_reads_exact_binary_attachment() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    let db = fs::read_dir(root.path().join("data"))
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.exists())
        .unwrap();
    let data = orch_infra::data_dir::DataDir::acquire(
        db.parent().unwrap(),
        &orch_infra::data_dir::Holder {
            kind: orch_infra::data_dir::LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "attachment consumer".into(),
        },
    )
    .unwrap();
    let connection = orch_infra::sqlite::open_connection(
        &data,
        orch_infra::sqlite::ConnectionRole::Reader,
        orch_infra::sqlite::Synchronous::Normal,
    )
    .unwrap();
    let project: String = connection
        .query_row("SELECT project_id FROM tasks LIMIT 1", [], |r| r.get(0))
        .unwrap();
    let disk = orch_infra::blob::DiskBlobStore::open(data.root()).unwrap();
    let refs = orch_infra::blob::BlobReferences::new(&disk, &project);
    assert_eq!(
        refs.load_attachment(&connection, "attached", "bytes.bin")
            .unwrap(),
        Some(b"\0\xffraw\r\nno newline".to_vec())
    );
    for (task, name) in [
        ("attached", "missing"),
        ("attached", "../outside"),
        ("attached", "unlisted.bin"),
        ("absent", "bytes.bin"),
    ] {
        assert!(
            refs.load_attachment(&connection, task, name)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn attachment_corruption_refuses_replay_before_new_native_rows() {
    for sql in [
        "DELETE FROM task_attachments",
        "UPDATE task_attachments SET sha256=printf('%064d',0)",
        "UPDATE blobs SET size=size+1",
        "DELETE FROM blobs",
        "DELETE FROM daemon_config WHERE key LIKE 'import-attachments:%'",
    ] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        super::legacy_runs::unfinished(root.path(), &[]);
        let db = fs::read_dir(root.path().join("data"))
            .unwrap()
            .map(|e| e.unwrap().path().join("orch.db"))
            .find(|p| p.exists())
            .unwrap();
        let changed = Command::new("python3").env_clear().args(["-I", "-c", "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"]).arg(db).arg(sql).output().unwrap();
        assert!(changed.status.success(), "{changed:?}");
        let before = observe(root.path());
        fs::create_dir_all(root.path().join("source/.orchestry/templates")).unwrap();
        fs::write(
            root.path().join("source/.orchestry/templates/new.md"),
            "must not enter",
        )
        .unwrap();
        let result = run(root.path(), &["--resume"], 1);
        assert_eq!(result["imported"], 0, "{sql}: {result}");
        assert_eq!(observe(root.path()), before, "{sql}");
    }
}

#[test]
fn attachment_checkpoint_failure_rolls_back_only_pending_attachment_and_resumes() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let base = root.path().join("source/.orchestry");
    let task_file = base.join("tasks/attached.yml");
    let mut task: orch_domain::Task =
        serde_yaml_ng::from_slice(&fs::read(&task_file).unwrap()).unwrap();
    task.attachments.as_mut().unwrap().push("z.bin".into());
    fs::write(task_file, serde_yaml_ng::to_string(&task).unwrap()).unwrap();
    let path = base.join("attachments/attached/bytes.bin");
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    super::legacy_runs::unfinished(root.path(), &[]);
    let db = fs::read_dir(root.path().join("data"))
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.exists())
        .unwrap();
    let sql = "CREATE TRIGGER fail_attachment BEFORE INSERT ON daemon_config WHEN NEW.key LIKE 'import-attachments:%' AND json_extract(NEW.value,'$.name')='z.bin' BEGIN SELECT RAISE(ABORT,'synthetic attachment checkpoint'); END";
    let output = Command::new("python3").env_clear().args(["-I", "-c", "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"]).arg(&db).arg(sql).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    fs::write(path, bytes).unwrap();
    fs::write(base.join("attachments/attached/z.bin"), b"second blob").unwrap();
    let failed = run(root.path(), &["--resume"], 1);
    assert!(
        failed["detail"]
            .as_str()
            .unwrap()
            .contains("attachment prefix or batch refused"),
        "{failed}"
    );
    let before = observe(root.path());
    assert_eq!(before["task_attachments"].as_array().unwrap().len(), 1);
    assert_eq!(before["blobs"].as_array().unwrap().len(), 1);
    let output = Command::new("python3").env_clear().args(["-I", "-c", "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.execute('DROP TRIGGER fail_attachment');c.commit()"]).arg(&db).output().unwrap();
    assert!(output.status.success());
    run(root.path(), &["--resume"], 0);
    let after = observe(root.path());
    assert_eq!(after["task_attachments"].as_array().unwrap().len(), 2);
    assert_eq!(after["blobs"].as_array().unwrap().len(), 2);
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), after);
}

#[test]
fn attachment_mutation_budget_rejects_trigger_amplification() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let path = root
        .path()
        .join("source/.orchestry/attachments/attached/bytes.bin");
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    super::legacy_runs::unfinished(root.path(), &[]);
    let db = fs::read_dir(root.path().join("data"))
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.exists())
        .unwrap();
    let sql = format!(
        "CREATE TABLE amplification(n INTEGER); CREATE TRIGGER amplify AFTER INSERT ON task_attachments BEGIN INSERT INTO amplification VALUES {}; END;",
        vec!["(1)"; 1000].join(",")
    );
    let output=Command::new("python3").env_clear().args(["-I","-c","import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"]).arg(&db).arg(sql).output().unwrap();
    assert!(output.status.success());
    fs::write(path, bytes).unwrap();
    run(root.path(), &["--resume"], 1);
    let partial = observe(root.path());
    assert_eq!(partial["task_attachments"], json!([]));
    assert_eq!(partial["blobs"], json!([]));
    let output=Command::new("python3").env_clear().args(["-I","-c","import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);assert c.execute('select count(*) from amplification').fetchone()[0]==0;c.execute('drop trigger amplify');c.commit()"]).arg(&db).output().unwrap();
    assert!(output.status.success());
    run(root.path(), &["--resume"], 0);
    assert_eq!(
        observe(root.path())["task_attachments"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn many_attachments_of_one_task_import_whatever_order_the_task_declares_them() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("source/.orchestry");
    fs::create_dir_all(base.join("tasks")).unwrap();
    let mut task = orch_core::test_support::make_task();
    task.id = "many".into();
    task.created_at = "2025-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    // Reverse of the listing order, a repeated name and one name with no file.
    let mut declared: Vec<String> = (0..40).rev().map(|n| format!("f{n:02}.bin")).collect();
    declared.push("f07.bin".into());
    declared.push("absent.bin".into());
    task.attachments = Some(declared);
    fs::write(
        base.join("tasks/many.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    fs::create_dir_all(base.join("attachments/many")).unwrap();
    for n in 0..40 {
        fs::write(
            base.join(format!("attachments/many/f{n:02}.bin")),
            format!("body {n}"),
        )
        .unwrap();
    }
    run(root.path(), &["--dry-run"], 0);
    run(root.path(), &[], 0);
    let before = observe(root.path());
    let rows = before["task_attachments"].as_array().unwrap();
    assert_eq!(rows.len(), 40);
    assert!(rows.iter().all(|row| row[1] == "many"));
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), before);
}
