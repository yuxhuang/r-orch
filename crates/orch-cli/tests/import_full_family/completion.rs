//! Final transaction and pointer-only repair through the real offline command.
use super::legacy_runs::run;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

fn source(root: &Path) {
    let base = root.join("source/.orchestry");
    fs::create_dir_all(base.join("tasks")).unwrap();
    fs::write(base.join("tasks/_index.json"), b"not json").unwrap();
    fs::write(base.join("state.json"), b"{\"onboardingCompleted\":true}").unwrap();
}
fn database(root: &Path) -> PathBuf {
    fs::read_dir(root.join("data"))
        .unwrap()
        .map(|e| e.unwrap().path().join("orch.db"))
        .find(|p| p.is_file())
        .unwrap()
}
fn sql(root: &Path, statement: &str, write: bool) -> Value {
    let output = Command::new("/usr/bin/python3").env_clear().args(["-I","-c",r#"
import sqlite3,json,sys
c=sqlite3.connect(('file:'+sys.argv[1]+'?mode=ro') if sys.argv[3]=='ro' else sys.argv[1],uri=sys.argv[3]=='ro')
r=c.execute(sys.argv[2]); data=r.fetchall(); c.commit();print(json.dumps(data))
"#]).arg(database(root)).arg(statement).arg(if write {"rw"} else {"ro"}).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}
#[test]
fn completed_manifest_pins_original_bytes_and_repairs_only_missing_pointer() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let dry = run(root.path(), &["--dry-run"], 0);
    assert!(!root.path().join("data").exists());
    let written = run(root.path(), &[], 0);
    assert_eq!(written["preflight"], dry["preflight"]);
    assert_eq!(written["unfinished"], false);
    let manifests = sql(
        root.path(),
        "SELECT entity_id,source_sha256,imported_at FROM import_manifest WHERE entity='legacy_file_v1' ORDER BY entity_id",
        false,
    );
    assert_eq!(manifests.as_array().unwrap().len(), 2);
    for row in manifests.as_array().unwrap() {
        let tuple: (String, u64) = serde_json::from_str(row[0].as_str().unwrap()).unwrap();
        let bytes = fs::read(root.path().join("source/.orchestry").join(&tuple.0)).unwrap();
        assert_eq!(tuple.1, bytes.len() as u64);
        assert_eq!(row[1], format!("{:x}", Sha256::digest(&bytes)));
    }
    let marker = sql(
        root.path(),
        "SELECT key,value FROM daemon_config WHERE key LIKE 'import-complete:%'",
        false,
    );
    let complete: Value = serde_json::from_str(marker[0][1].as_str().unwrap()).unwrap();
    assert_eq!(complete["version"], 1);
    assert_eq!(
        complete["legacy_files"],
        json!(["state.json", "tasks/_index.json"])
    );
    assert_eq!(
        sql(
            root.path(),
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import:%'",
            false
        ),
        json!([[0]])
    );
    let pointer = root.path().join("source/.orch-project");
    let pointer_bytes = fs::read(&pointer).unwrap();
    let database_bytes = fs::read(database(root.path())).unwrap();
    fs::remove_file(&pointer).unwrap();
    let repairable = run(root.path(), &["--dry-run"], 0);
    assert!(
        repairable["detail"]
            .as_str()
            .unwrap()
            .contains("repairable")
    );
    assert!(!pointer.exists());
    let repaired = run(root.path(), &[], 0);
    assert!(repaired["detail"].as_str().unwrap().contains("repaired"));
    assert_eq!(fs::read(&pointer).unwrap(), pointer_bytes);
    assert_eq!(fs::read(database(root.path())).unwrap(), database_bytes);
    assert_eq!(
        sql(
            root.path(),
            "SELECT key,value FROM daemon_config WHERE key LIKE 'import-complete:%'",
            false
        ),
        marker
    );
    run(root.path(), &["--resume"], 0);
    assert_eq!(fs::read(database(root.path())).unwrap(), database_bytes);
}
#[test]
fn invalid_completion_or_pointer_cannot_be_repaired() {
    for mutation in [
        "UPDATE import_manifest SET entity_id='[\"state.json\", 28]' WHERE entity='legacy_file_v1' AND entity_id LIKE '%state.json%'",
        "UPDATE import_manifest SET source_sha256='invalid' WHERE entity='legacy_file_v1'",
        "DELETE FROM import_manifest WHERE entity='legacy_file_v1'",
        "INSERT INTO daemon_config(key,value,revision) VALUES('import-complete:v2:unsupported','{}',1)",
        "UPDATE daemon_config SET value=json_set(value,'$.version',2) WHERE key LIKE 'import-complete:%'",
        "UPDATE daemon_config SET value=json_set(value,'$.project_dir_ino',0) WHERE key LIKE 'import-complete:%'",
        "INSERT INTO daemon_config(key,value,revision) VALUES('import:conflict','{}',1)",
    ] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        run(root.path(), &[], 0);
        fs::remove_file(root.path().join("source/.orch-project")).unwrap();
        sql(root.path(), mutation, true);
        run(root.path(), &[], 2);
        assert!(!root.path().join("source/.orch-project").exists());
    }
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    let pointer = root.path().join("source/.orch-project");
    fs::write(&pointer, b"other\n").unwrap();
    run(root.path(), &[], 2);
    assert_eq!(fs::read(pointer).unwrap(), b"other\n");
}
#[test]
fn automatic_agent_policy_requires_explicit_owner_confirmation() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let directory = root.path().join("source/.orchestry/agents");
    fs::create_dir(&directory).unwrap();
    let mut agent = orch_core::test_support::make_agent();
    agent.config.approval_policy = Some(orch_domain::ApprovalPolicy::Auto);
    fs::write(
        directory.join(format!("{}.yml", agent.id)),
        serde_yaml_ng::to_string(&agent).unwrap(),
    )
    .unwrap();
    let refused = run(root.path(), &[], 2);
    assert!(
        refused["detail"]
            .as_str()
            .unwrap()
            .contains("implicit trust")
    );
    assert!(!root.path().join("data").exists());
    let completed = run(root.path(), &["--yes"], 0);
    assert!(
        completed["detail"]
            .as_str()
            .unwrap()
            .contains("implicit trust")
    );
    assert_eq!(
        sql(
            root.path(),
            "SELECT value FROM project_config WHERE key='preapproval'",
            false
        ),
        json!([["true"]])
    );
    let before = fs::read(database(root.path())).unwrap();
    run(root.path(), &[], 0);
    assert_eq!(fs::read(database(root.path())).unwrap(), before);
}

#[test]
fn completed_replay_reads_committed_wal_without_changing_any_rows() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    let db = database(root.path());
    let old = sql(
        root.path(),
        "SELECT imported_at FROM import_manifest WHERE entity='legacy_file_v1' LIMIT 1",
        false,
    )[0][0]
        .as_i64()
        .unwrap();
    let changed = old + 1;
    let output = Command::new("/usr/bin/python3").env_clear().args(["-I","-c",r#"
import sqlite3,json,sys,os
c=sqlite3.connect(sys.argv[1]); c.execute('PRAGMA wal_autocheckpoint=0')
key,value=c.execute("SELECT key,value FROM daemon_config WHERE key LIKE 'import-complete:%'").fetchone()
v=json.loads(value);v['completed_at']=int(sys.argv[2]);c.execute('UPDATE daemon_config SET value=? WHERE key=?',(json.dumps(v),key))
c.execute("UPDATE import_manifest SET imported_at=? WHERE entity='legacy_file_v1'",(int(sys.argv[2]),));c.commit();os._exit(0)
"#]).arg(&db).arg(changed.to_string()).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(!fs::read(db.with_extension("db-wal")).unwrap().is_empty());
    let before = all_rows(&db);
    let source_before = super::source_safety::source_snapshot(root.path());
    let guard = orch_infra::data_dir::ImportGuard::acquire(db.parent().unwrap()).unwrap();
    let project = fs::read_to_string(root.path().join("source/.orch-project")).unwrap();
    let (record, _) = orch_infra::import::completion::read_completion(
        db.parent().unwrap(),
        project.trim(),
        &root.path().join("absent-scratch"),
    )
    .unwrap()
    .unwrap();
    assert!(!root.path().join("absent-scratch").exists());
    assert_eq!(all_rows(&db), before);
    drop(guard);
    assert_eq!(
        record.completed_at, changed,
        "committed WAL must not be ignored"
    );
    run(root.path(), &[], 0);
    assert_eq!(all_rows(&db), before);
    assert_eq!(
        super::source_safety::source_snapshot(root.path()),
        source_before
    );
}

#[test]
fn dotted_source_directory_completes_with_matching_pointer_and_record() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let source = root.path().join("source.dot");
    fs::rename(root.path().join("source"), &source).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_orch"))
        .env_clear()
        .env("HOME", root.path().join("home"))
        .env("TMPDIR", root.path())
        .env("ORCH_DATA_HOME", root.path().join("data"))
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            root.path().join("global.yml"),
        )
        .args(["--json", "import", "--from"])
        .arg(&source)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["unfinished"], false);
    let pointer = fs::read_to_string(source.join(".orch-project")).unwrap();
    let id = pointer.strip_suffix('\n').unwrap();
    assert!(id.starts_with("source-dot-"));
    assert_eq!(
        orch_infra::data_dir::paths::read_project_record_for_import(&root.path().join("data"), id)
            .unwrap(),
        root.path().join("data").join(id)
    );
}

// Compare the complete logical database, including tables unrelated to import.
pub(super) fn all_rows(db: &Path) -> Value {
    let output = Command::new("/usr/bin/python3").env_clear().args(["-I", "-c", r#"
import sqlite3,json,sys
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
c.execute('BEGIN')
out={}
for (name,) in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall():
    quoted='"'+name.replace('"','""')+'"'
    rows=[[{'blob':v.hex()} if isinstance(v,bytes) else v for v in row] for row in c.execute('SELECT * FROM '+quoted)]
    out[name]=sorted(rows,key=lambda r:json.dumps(r,sort_keys=True))
print(json.dumps(out,sort_keys=True))
"#]).arg(db).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn retained_baseline_reads_wal_preserves_all_rows_and_refuses_resumably() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    super::legacy_runs::unfinished(root.path(), &[]);
    let db = database(root.path());
    let project = orch_infra::data_dir::paths::default_name(&root.path().join("source")).unwrap();
    let progress = sql(
        root.path(),
        "SELECT value FROM daemon_config WHERE key LIKE 'import:%'",
        false,
    );
    let progress: Value = serde_json::from_str(progress[0][0].as_str().unwrap()).unwrap();
    let pins: Vec<orch_infra::import::completion::LegacyPin> =
        serde_json::from_value(progress["legacy_files"].clone()).unwrap();
    assert!(
        !sql(root.path(), "SELECT * FROM import_manifest", false)
            .as_array()
            .unwrap()
            .is_empty()
    );
    // Leave the changed baseline only in committed WAL. Stale main-file reads
    // would accept the original source identity instead of the new one.
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .args([
            "-I",
            "-c",
            r#"
import sqlite3,json,sys,os
c=sqlite3.connect(sys.argv[1]);c.execute('PRAGMA wal_autocheckpoint=0')
k,v=c.execute("SELECT key,value FROM daemon_config WHERE key LIKE 'import:%'").fetchone()
v=json.loads(v);v['source']='/synthetic-wal-source'
c.execute('UPDATE daemon_config SET value=? WHERE key=?',(json.dumps(v),k));c.commit();os._exit(0)
"#,
        ])
        .arg(&db)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(!fs::read(db.with_extension("db-wal")).unwrap().is_empty());
    let before = all_rows(&db);
    let source_before = super::source_safety::source_snapshot(root.path());
    let guard = orch_infra::data_dir::ImportGuard::acquire(db.parent().unwrap()).unwrap();
    let absent = root.path().join("absent-scratch");
    assert!(
        orch_infra::import::completion::read_completion(db.parent().unwrap(), &project, &absent)
            .unwrap()
            .is_none()
    );
    assert_eq!(all_rows(&db), before);
    let check = |source: &str| {
        orch_infra::sqlite::SqliteStorage::check_import_baseline_at(
            db.parent().unwrap(),
            &project,
            source,
            &pins,
            &absent,
        )
    };
    assert!(check("/synthetic-wal-source").is_ok());
    assert_eq!(all_rows(&db), before);
    assert!(check(progress["source"].as_str().unwrap()).is_err());
    assert_eq!(all_rows(&db), before);
    assert!(!absent.exists());
    drop(guard);
    run(root.path(), &["--resume"], 2);
    assert_eq!(all_rows(&db), before);
    assert_eq!(
        super::source_safety::source_snapshot(root.path()),
        source_before
    );
    // Restore the deliberately changed fixture baseline, then prove the retained
    // prefix remains resumable through the same production command.
    let encoded = serde_json::to_string(&progress)
        .unwrap()
        .replace('\'', "''");
    sql(
        root.path(),
        &format!("UPDATE daemon_config SET value='{encoded}' WHERE key LIKE 'import:%'"),
        true,
    );
    run(root.path(), &["--resume"], 0);
}

#[test]
fn hot_rollback_journal_is_refused_without_recovery_or_scratch() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    let db = database(root.path());
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .args([
            "-I",
            "-c",
            r#"
import sqlite3,sys,os
c=sqlite3.connect(sys.argv[1]);c.execute('PRAGMA journal_mode=DELETE')
c.execute('CREATE TABLE synthetic_payload(value BLOB)')
c.executemany('INSERT INTO synthetic_payload VALUES(?)',[(b'a'*4096,)]*1000);c.commit()
c.execute('PRAGMA cache_size=10');c.execute('BEGIN IMMEDIATE')
c.execute("UPDATE synthetic_payload SET value=zeroblob(4096)");os._exit(0)
"#,
        ])
        .arg(&db)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let journal = db.with_extension("db-journal");
    let before = (fs::read(&db).unwrap(), fs::read(&journal).unwrap());
    assert_eq!(
        &before.1[..8],
        &[0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7]
    );
    // Crash fixtures use Python's default file mode; restore the destination's
    // normal private permissions before acquiring its production guard.
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&journal, fs::Permissions::from_mode(0o600)).unwrap();
    let _guard = orch_infra::data_dir::ImportGuard::acquire(db.parent().unwrap()).unwrap();
    let absent = root.path().join("absent-scratch");
    let project = orch_infra::data_dir::paths::default_name(&root.path().join("source")).unwrap();
    assert!(
        orch_infra::import::completion::read_completion(db.parent().unwrap(), &project, &absent)
            .is_err()
    );
    assert!(
        orch_infra::sqlite::SqliteStorage::check_import_baseline_at(
            db.parent().unwrap(),
            &project,
            "/synthetic",
            &[],
            &absent
        )
        .is_err()
    );
    assert_eq!(
        (fs::read(&db).unwrap(), fs::read(&journal).unwrap()),
        before
    );
    assert!(!absent.exists());
    assert!(!db.with_extension("db-wal").exists());
    assert!(!db.with_extension("db-shm").exists());
}

#[test]
fn both_readers_reject_replaced_database_entries_without_touching_targets() {
    use std::os::unix::fs::symlink;
    for entry in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        for hardlink in [false, true] {
            let root = tempfile::tempdir().unwrap();
            source(root.path());
            run(root.path(), &[], 0);
            let db = database(root.path());
            let _guard = orch_infra::data_dir::ImportGuard::acquire(db.parent().unwrap()).unwrap();
            let outside = root.path().join("outside");
            fs::write(&outside, b"outside unchanged").unwrap();
            let target = db.parent().unwrap().join(entry);
            if target.exists() {
                fs::remove_file(&target).unwrap();
            }
            if hardlink {
                fs::hard_link(&outside, &target).unwrap();
            } else {
                symlink(&outside, &target).unwrap();
            }
            let absent = root.path().join("absent-scratch");
            assert!(
                orch_infra::import::completion::read_completion(
                    db.parent().unwrap(),
                    "synthetic",
                    &absent
                )
                .is_err(),
                "{entry}"
            );
            assert!(
                orch_infra::sqlite::SqliteStorage::check_import_baseline_at(
                    db.parent().unwrap(),
                    "synthetic",
                    "/synthetic",
                    &[],
                    &absent
                )
                .is_err(),
                "{entry}"
            );
            assert_eq!(fs::read(&outside).unwrap(), b"outside unchanged");
            assert!(!absent.exists());
        }
    }
}
