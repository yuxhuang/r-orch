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
// T21.R68.b: a data directory that holds a finished project takes no second one,
// in any mode, and the finished project is left as it was.
#[test]
fn refuses_a_second_project() {
    fn project(root: &Path, task: &str) {
        source(root);
        fs::write(
            root.join(format!("source/.orchestry/tasks/{task}.yml")),
            format!("id: {task}\ntitle: synthetic\ndescription: invented\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n"),
        )
        .unwrap();
    }
    let first = tempfile::tempdir().unwrap();
    project(first.path(), "kept");
    run(first.path(), &[], 0);
    let data_home = first.path().join("data");
    let database = database(first.path());
    let destination = database.parent().unwrap();

    let second = tempfile::tempdir().unwrap();
    project(second.path(), "refused");
    // The second project shares the data home, as on one machine, and names the
    // destination of the first.
    let import_second = |destination: &Path, args: &[&str], exit: i32| -> Value {
        // The helper clears the environment; the destination is absolute.
        let output =
            super::task_staging::command(second.path(), destination.to_str().unwrap(), false)
                .env("ORCH_DATA_HOME", &data_home)
                .args(args)
                .output()
                .unwrap();
        assert_eq!(output.status.code(), Some(exit), "{args:?}: {output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    };

    let rows = all_rows(&database);
    assert_eq!(rows["tasks"].as_array().unwrap().len(), 1);
    // Every entry of the data home: the destination and the project records.
    let stored = quiescent(&data_home);
    let first_source = super::source_safety::source_snapshot(first.path());
    let second_source = super::source_safety::source_snapshot(second.path());
    for args in [
        &["--dry-run"][..],
        &[],
        &["--resume"],
        &["--dry-run", "--resume"],
        &["--yes"],
        &["--resume", "--yes"],
    ] {
        let refused = import_second(destination, args, 2);
        assert_eq!(refused["imported"], 0, "{args:?}: {refused}");
        assert_eq!(refused["unfinished"], false, "{args:?}: {refused}");
        assert!(refused["preflight"].is_null(), "{args:?}: {refused}");
        assert_eq!(
            detail(&refused),
            "destination contains another completed import",
            "{args:?}"
        );
        assert_eq!(all_rows(&database), rows, "{args:?}");
        assert_eq!(quiescent(&data_home), stored, "{args:?}");
        assert_eq!(
            super::source_safety::source_snapshot(first.path()),
            first_source,
            "{args:?}"
        );
        assert_eq!(
            super::source_safety::source_snapshot(second.path()),
            second_source,
            "{args:?}"
        );
    }
    // The first import is still a finished one.
    let replay = run(first.path(), &[], 0);
    assert_eq!(detail(&replay), "import already complete");
    assert_eq!(all_rows(&database), rows);
    // Control: the same second project imports where nothing is finished.
    let fresh = import_second(&second.path().join("destination"), &[], 0);
    assert_eq!(detail(&fresh), "import complete");
    assert_eq!(all_rows(&database), rows);
}

#[test]
fn completed_pointer_repair_refuses_a_persistent_btree_fault() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    // Give two tables one root page. Ordinary completion-marker queries still
    // succeed, but quick_check detects that a page has multiple owners.
    let output = Command::new("/usr/bin/python3").env_clear().args(["-I", "-c",
        "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('PRAGMA writable_schema=ON'); c.execute(\"UPDATE sqlite_master SET rootpage=(SELECT rootpage FROM sqlite_master WHERE name='identity_tokens') WHERE name='identities'\"); c.commit()"])
        .arg(database(root.path())).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    run(root.path(), &[], 2);
    assert!(!root.path().join("source/.orch-project").exists());
}

#[test]
fn completed_pointer_repair_refuses_a_persistent_logical_projection_fault() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    sql(
        root.path(),
        "UPDATE project_config SET value='false' WHERE key='onboarding_completed'",
        true,
    );
    run(root.path(), &[], 2);
    assert!(!root.path().join("source/.orch-project").exists());
}

#[test]
fn completion_checks_its_own_final_writes_before_publication() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    super::legacy_runs::unfinished(root.path(), &[]);
    sql(
        root.path(),
        "CREATE TRIGGER damage_final_policy AFTER DELETE ON daemon_config WHEN OLD.key LIKE 'import:%' BEGIN UPDATE project_config SET value='false' WHERE key='onboarding_completed'; END",
        true,
    );
    let refused = run(root.path(), &["--resume"], 1);
    assert_eq!(refused["unfinished"], true);
    assert!(!root.path().join("source/.orch-project").exists());
    assert_eq!(
        sql(
            root.path(),
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import-complete:%'",
            false
        ),
        json!([[0]])
    );
    sql(root.path(), "DROP TRIGGER damage_final_policy", true);
    run(root.path(), &["--resume"], 0);
}

#[test]
fn completed_pointer_repair_checks_events_before_the_paging_floor() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    run(root.path(), &[], 0);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    sql(
        root.path(),
        r#"INSERT INTO run_events(project_id,run_id,seq,at,type,payload) SELECT project_id,'synthetic',0,0,'done','{"timestamp":"opaque","type":"done","data":null}' FROM project_config WHERE key='onboarding_completed'"#,
        true,
    );
    run(root.path(), &[], 2);
    assert!(!root.path().join("source/.orch-project").exists());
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
// Write through a connection that skips CHECK enforcement, to leave a persistent
// fault that only SQLite's own integrity pass can see. `synthetic` adds a table
// of its own; otherwise a real row of the completed destination is damaged.
// Returns the statement that restores a healthy destination.
fn damage(root: &Path, synthetic: bool) -> &'static str {
    let (mutation, restore) = if synthetic {
        (
            "CREATE TABLE IF NOT EXISTS synthetic_probe(v INTEGER NOT NULL CHECK(v>0)) STRICT; DELETE FROM synthetic_probe; INSERT INTO synthetic_probe VALUES(1); PRAGMA ignore_check_constraints=ON; UPDATE synthetic_probe SET v=0",
            "UPDATE synthetic_probe SET v=1",
        )
    } else {
        (
            "PRAGMA ignore_check_constraints=ON; UPDATE project_config SET revision=0 WHERE key='preapproval'",
            "UPDATE project_config SET revision=1 WHERE key='preapproval'",
        )
    };
    let output = Command::new("/usr/bin/python3").env_clear().args(["-I","-c",
        "import sqlite3,sys;c=sqlite3.connect(sys.argv[1],isolation_level=None);c.executescript(sys.argv[2])"])
        .arg(database(root)).arg(mutation).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    // A default read-write connection sees what a read-only handle cannot.
    assert_ne!(
        sql(root, "PRAGMA quick_check", true),
        json!([["ok"]]),
        "the fixture must be detectably damaged"
    );
    restore
}
fn restore(root: &Path, statement: &str) {
    sql(root, statement, true);
    assert_eq!(sql(root, "PRAGMA quick_check", true), json!([["ok"]]));
}
// Every entry name below a destination. SQLite may touch its own -shm and -wal
// (escalation 18); a refused or dry-run import must add or remove nothing else.
fn names(path: &Path) -> Vec<PathBuf> {
    fn walk(path: &Path, out: &mut Vec<PathBuf>) {
        out.push(path.to_owned());
        if fs::symlink_metadata(path).unwrap().is_dir() {
            for entry in fs::read_dir(path).unwrap() {
                walk(&entry.unwrap().path(), out);
            }
        }
    }
    let mut out = Vec::new();
    walk(path, &mut out);
    out.sort();
    out
}
fn detail(report: &Value) -> &str {
    report["detail"].as_str().unwrap()
}

#[test]
fn missing_pointer_replay_refuses_persistent_damage_and_resumes_when_healthy() {
    for synthetic in [true, false] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        run(root.path(), &[], 0);
        let pointer = root.path().join("source/.orch-project");
        let pointer_bytes = fs::read(&pointer).unwrap();
        fs::remove_file(&pointer).unwrap();
        let healthy = damage(root.path(), synthetic);
        let db = database(root.path());
        let before = (fs::read(&db).unwrap(), all_rows(&db));
        let data = root.path().join("data");
        let names_before = names(&data);
        let source_before = super::source_safety::source_snapshot(root.path());
        for arguments in [&["--dry-run"][..], &[], &["--resume"]] {
            let refused = run(root.path(), arguments, 2);
            assert!(detail(&refused).contains("integrity"), "{refused}");
            assert!(!pointer.exists(), "{arguments:?}");
            assert_eq!((fs::read(&db).unwrap(), all_rows(&db)), before);
            assert_eq!(names(&data), names_before);
        }
        assert_eq!(
            super::source_safety::source_snapshot(root.path()),
            source_before
        );
        // Healthy control: the same command repairs only the missing pointer.
        restore(root.path(), healthy);
        let dry = run(root.path(), &["--dry-run"], 0);
        assert!(detail(&dry).contains("repairable"), "{dry}");
        assert!(!pointer.exists());
        let repaired = run(root.path(), &[], 0);
        assert!(detail(&repaired).contains("repaired"), "{repaired}");
        assert_eq!(fs::read(&pointer).unwrap(), pointer_bytes);
    }
}

// A pointer that already matches is no evidence about the destination either:
// every completed replay, a dry run included, runs the whole check before it
// reports health or synchronizes the pointer.
#[test]
fn matching_pointer_replay_and_dry_run_refuse_persistent_damage() {
    for synthetic in [true, false] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        fs::write(root.path().join("source/.orchestry/tasks/alpha.yml"), "id: alpha\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n").unwrap();
        run(root.path(), &[], 0);
        let pointer = root.path().join("source/.orch-project");
        let pointer_bytes = fs::read(&pointer).unwrap();
        // `synthetic` damages what only SQLite's quick_check sees; otherwise a
        // row stays structurally sound and only the native check can refuse it.
        let healthy = if synthetic {
            damage(root.path(), true)
        } else {
            sql(
                root.path(),
                "UPDATE tasks SET title='persistent damage'",
                true,
            );
            "UPDATE tasks SET title='synthetic'"
        };
        let db = database(root.path());
        let before = (fs::read(&db).unwrap(), all_rows(&db));
        let source_before = super::source_safety::source_snapshot(root.path());
        for arguments in [&["--dry-run"][..], &[], &["--resume"]] {
            let refused = run(root.path(), arguments, 2);
            assert!(detail(&refused).contains("integrity"), "{refused}");
            assert!(
                detail(&refused).contains("pointer not published"),
                "{refused}"
            );
            assert_eq!(fs::read(&pointer).unwrap(), pointer_bytes, "{arguments:?}");
            assert_eq!((fs::read(&db).unwrap(), all_rows(&db)), before);
        }
        assert_eq!(
            super::source_safety::source_snapshot(root.path()),
            source_before
        );
        // Healthy control: the same commands report the completed import.
        if synthetic {
            restore(root.path(), healthy);
        } else {
            sql(root.path(), healthy, true);
        }
        let dry = run(root.path(), &["--dry-run"], 0);
        assert!(detail(&dry).contains("already complete"), "{dry}");
        let replay = run(root.path(), &[], 0);
        assert!(detail(&replay).contains("already complete"), "{replay}");
        assert_eq!(fs::read(&pointer).unwrap(), pointer_bytes);
    }
}

#[test]
fn fresh_completion_withholds_the_pointer_after_persistent_damage() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    super::legacy_runs::unfinished(root.path(), &[]);
    let pointer = root.path().join("source/.orch-project");
    let healthy = damage(root.path(), true);
    let refused = run(root.path(), &["--resume"], 1);
    assert_eq!(refused["unfinished"], true, "{refused}");
    assert!(
        detail(&refused).starts_with("completion transaction did not confirm success"),
        "{refused}"
    );
    assert!(!pointer.exists());
    // The completion transaction rolls back; the durable unfinished prefix
    // remains resumable and no pointer is published.
    assert_eq!(
        sql(
            root.path(),
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import-complete:%'",
            false
        ),
        json!([[0]])
    );
    assert_eq!(
        sql(
            root.path(),
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import:%'",
            false
        ),
        json!([[1]])
    );
    // Persistent damage keeps refusing; once healthy the same command repairs.
    run(root.path(), &["--resume"], 1);
    assert!(!pointer.exists());
    restore(root.path(), healthy);
    let repaired = run(root.path(), &["--resume"], 0);
    assert_eq!(repaired["unfinished"], false, "{repaired}");
    assert!(pointer.exists());
}

// SQLite quick_check cannot authenticate external bytes or inline content hashes.
#[test]
fn missing_pointer_checks_registered_bytes_and_inline_payloads() {
    for mutation in ["same length", "missing", "inline", "registration"] {
        let root = tempfile::tempdir().unwrap();
        super::attachments::source(root.path());
        run(root.path(), &[], 0);
        let pointer = root.path().join("source/.orch-project");
        fs::remove_file(&pointer).unwrap();
        let db = database(root.path());
        let hash = sql(root.path(), "SELECT sha256 FROM task_attachments", false)[0][0]
            .as_str()
            .unwrap()
            .to_owned();
        let blob = db
            .parent()
            .unwrap()
            .join("blobs/sha256")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(&hash);
        let original = fs::read(&blob).unwrap();
        let payload = sql(root.path(), "SELECT detail FROM task_details", false)[0][0]
            .as_str()
            .unwrap()
            .to_owned();
        match mutation {
            "same length" => fs::write(&blob, vec![b'X'; original.len()]).unwrap(),
            "missing" => fs::remove_file(&blob).unwrap(),
            "registration" => {
                sql(root.path(), "DELETE FROM blobs", true);
            }
            _ => {
                sql(
                    root.path(),
                    "UPDATE task_details SET detail=replace(detail,'attached','attacked')",
                    true,
                );
            }
        }
        assert_eq!(
            sql(root.path(), "PRAGMA quick_check", true),
            json!([["ok"]])
        );
        let rows = all_rows(&db);
        let source_before = super::source_safety::source_snapshot(root.path());
        let names_before = names(&root.path().join("data"));
        for args in [&["--dry-run"][..], &[], &["--resume"]] {
            let refused = run(root.path(), args, 2);
            assert!(
                detail(&refused).contains("integrity"),
                "{mutation}: {refused}"
            );
            assert!(!pointer.exists());
            assert_eq!(all_rows(&db), rows);
            assert_eq!(names(&root.path().join("data")), names_before);
        }
        assert_eq!(
            super::source_safety::source_snapshot(root.path()),
            source_before
        );
        if mutation == "registration" {
            sql(
                root.path(),
                &format!(
                    "INSERT INTO blobs(project_id,sha256,size,storage_location,created_at) SELECT project_id,sha256,{},'disk',0 FROM task_attachments",
                    original.len()
                ),
                true,
            );
        } else if mutation == "inline" {
            sql(
                root.path(),
                &format!(
                    "UPDATE task_details SET detail='{}'",
                    payload.replace('\'', "''")
                ),
                true,
            );
        } else {
            fs::write(&blob, original).unwrap();
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&blob, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let dry = run(root.path(), &["--dry-run"], 0);
        assert!(detail(&dry).contains("repairable"));
        assert!(!pointer.exists());
        run(root.path(), &["--resume"], 0);
        assert!(pointer.exists());
    }
}

#[test]
fn fresh_completion_checks_registered_bytes_after_the_final_transaction() {
    let root = tempfile::tempdir().unwrap();
    super::attachments::source(root.path());
    super::legacy_runs::unfinished(root.path(), &[]);
    // Damage after finish_import's inventory checks, inside its final transaction.
    // The row remains valid SQLite; only actual byte authentication detects it.
    sql(
        root.path(),
        "CREATE TRIGGER damage_at_completion AFTER INSERT ON daemon_config WHEN NEW.key LIKE 'import-complete:%' BEGIN UPDATE blobs SET size=size+1; END",
        true,
    );
    let refused = run(root.path(), &["--resume"], 1);
    assert!(
        detail(&refused).starts_with("completion transaction did not confirm success"),
        "{refused}"
    );
    assert!(!root.path().join("source/.orch-project").exists());
    assert_eq!(
        sql(
            root.path(),
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import-complete:%'",
            false
        ),
        json!([[0]])
    );
    assert_eq!(
        sql(root.path(), "PRAGMA quick_check", true),
        json!([["ok"]])
    );
    run(root.path(), &["--resume"], 1);
    sql(root.path(), "DROP TRIGGER damage_at_completion", true);
    run(root.path(), &["--resume"], 0);
    assert!(root.path().join("source/.orch-project").exists());
}

/// Damage a final write the native passes cannot see: the completion record or a
/// legacy manifest. Each variant must roll the whole completion back to the
/// resumable prefix with no pointer, and resume once the damage is removed.
#[test]
fn final_completion_metadata_damage_rolls_back_to_a_resumable_prefix() {
    let after_marker = |statement: &str| {
        format!(
            "CREATE TRIGGER damage_at_completion AFTER INSERT ON daemon_config WHEN NEW.key LIKE 'import-complete:%' BEGIN {statement} END"
        )
    };
    for (name, trigger) in [
        // A different, structurally valid identity for the pinned directory.
        (
            "record identity",
            after_marker("UPDATE daemon_config SET value=replace(value,'\"project_dir_ino\":','\"project_dir_ino\":1') WHERE key=NEW.key;"),
        ),
        // A record the reader itself refuses.
        (
            "record version",
            after_marker("UPDATE daemon_config SET value=replace(value,'\"version\":1','\"version\":2') WHERE key=NEW.key;"),
        ),
        // A valid lowercase digest of different bytes.
        (
            "manifest digest",
            after_marker("UPDATE import_manifest SET source_sha256=lower(hex(zeroblob(32))) WHERE entity='legacy_file_v1';"),
        ),
        (
            "manifest inventory",
            after_marker("DELETE FROM import_manifest WHERE entity='legacy_file_v1' AND entity_id LIKE '[\"state.json\"%';"),
        ),
        (
            "manifest time",
            after_marker("UPDATE import_manifest SET imported_at=imported_at+1 WHERE entity='legacy_file_v1';"),
        ),
        // A second completion record for another project.
        (
            "second completion",
            after_marker("INSERT INTO daemon_config(key,value,revision) VALUES('import-complete:v1:other','{}',1);"),
        ),
        // The unfinished marker survives the final delete, or comes back.
        (
            "unfinished marker",
            "CREATE TRIGGER damage_at_completion AFTER DELETE ON daemon_config WHEN OLD.key LIKE 'import:%' BEGIN INSERT INTO daemon_config(key,value,revision) VALUES('import:synthetic','{}',1); END".to_owned(),
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        super::legacy_runs::unfinished(root.path(), &[]);
        let marker_rows = |root: &Path| {
            sql(
                root,
                "SELECT key FROM daemon_config WHERE key LIKE 'import:%' OR key LIKE 'import-complete:%' ORDER BY key",
                false,
            )
        };
        let prefix = marker_rows(root.path());
        assert_eq!(prefix.as_array().unwrap().len(), 1, "{name}: {prefix}");
        sql(root.path(), &trigger, true);
        let refused = run(root.path(), &["--resume"], 1);
        assert!(
            detail(&refused).starts_with("completion transaction did not confirm success"),
            "{name}: {refused}"
        );
        assert!(!root.path().join("source/.orch-project").exists(), "{name}");
        // Rolled back to exactly the prefix: its marker only, nothing completed.
        assert_eq!(marker_rows(root.path()), prefix, "{name}");
        assert_eq!(
            sql(
                root.path(),
                "SELECT count(*) FROM import_manifest WHERE entity='legacy_file_v1'",
                false
            ),
            json!([[0]]),
            "{name}"
        );
        assert_eq!(
            sql(root.path(), "PRAGMA quick_check", true),
            json!([["ok"]]),
            "{name}"
        );
        sql(root.path(), "DROP TRIGGER damage_at_completion", true);
        run(root.path(), &["--resume"], 0);
        assert!(root.path().join("source/.orch-project").exists(), "{name}");
        let done = marker_rows(root.path());
        let done = done.as_array().unwrap();
        assert_eq!(done.len(), 1, "{name}: {done:?}");
        assert!(done[0][0].as_str().unwrap().starts_with("import-complete:v1:"), "{name}");
    }
}

#[test]
fn incompatible_destination_schema_is_refused_before_any_replay_or_resume() {
    // Derived from the binary's own schema so a new migration cannot make a
    // "future" or "gapped" mutation coincide with a real version.
    let version = orch_infra::sqlite::migrations::SCHEMA_VERSION;
    for mutation in [
        "PRAGMA user_version=999".to_owned(),
        format!("PRAGMA user_version={}", version + 1),
        format!("PRAGMA user_version={}", version - 1),
        "PRAGMA user_version=0".to_owned(),
        format!("DELETE FROM schema_migrations WHERE version={version}"),
        format!(
            "INSERT INTO schema_migrations(version,applied_at) VALUES({},0)",
            version + 1
        ),
        "DROP TABLE schema_migrations".to_owned(),
        "ALTER TABLE daemon_config RENAME TO daemon_config_synthetic".to_owned(),
    ] {
        let mutation = mutation.as_str();
        for unfinished in [false, true] {
            let root = tempfile::tempdir().unwrap();
            source(root.path());
            if unfinished {
                super::legacy_runs::unfinished(root.path(), &[]);
            } else {
                run(root.path(), &[], 0);
                fs::remove_file(root.path().join("source/.orch-project")).unwrap();
            }
            sql(root.path(), mutation, true);
            let db = database(root.path());
            let before = (fs::read(&db).unwrap(), all_rows(&db));
            let source_before = super::source_safety::source_snapshot(root.path());
            for arguments in [
                &["--dry-run"][..],
                &["--resume"],
                &["--dry-run", "--resume"],
            ] {
                let refused = run(root.path(), arguments, 2);
                assert!(
                    detail(&refused).starts_with("incompatible destination schema"),
                    "{mutation} {unfinished} {arguments:?}: {refused}"
                );
                assert!(!root.path().join("source/.orch-project").exists());
                assert_eq!((fs::read(&db).unwrap(), all_rows(&db)), before);
            }
            assert_eq!(
                super::source_safety::source_snapshot(root.path()),
                source_before
            );
        }
    }
}

// Escalation 83. Everything below a destination that SQLite may legitimately touch is
// its own `-shm` and `-wal` (escalation 18); every other entry, with its bytes and
// mode, must be exactly as it was.
fn quiescent(root: &Path) -> std::collections::BTreeMap<PathBuf, (u32, Vec<u8>)> {
    use std::os::unix::fs::MetadataExt;
    let mut out = std::collections::BTreeMap::new();
    for path in names(root) {
        let name = path.file_name().unwrap().to_string_lossy();
        if name == "orch.db-shm" || name == "orch.db-wal" {
            continue;
        }
        let meta = fs::symlink_metadata(&path).unwrap();
        let bytes = if meta.is_file() {
            fs::read(&path).unwrap()
        } else {
            Vec::new()
        };
        out.insert(
            path.strip_prefix(root).unwrap().to_owned(),
            (meta.mode(), bytes),
        );
    }
    out
}
// The importer's own destination, rewritten into the layout a previous schema-9
// binary left: no ledger row or version beyond 9, and whichever of the two
// position indexes that binary had. A real binary shipped them both, neither, or
// (in an earlier draft) one at a time, so every shape is a genuine predecessor.
fn predecessor(root: &Path, tasks_index: bool, runs_index: bool) {
    let current = orch_infra::sqlite::migrations::SCHEMA_VERSION;
    assert_eq!(
        current, 13,
        "update the predecessor shapes with the migration set"
    );
    // Of the objects added by 010–013, only the two historical position
    // indexes below could exist in a schema-9 binary.
    for statement in [
        "DROP INDEX agents_by_position",
        "DROP INDEX teams_by_position",
        "DROP INDEX context_entries_by_position",
        "DROP INDEX project_config_by_position",
        "DROP INDEX templates_by_position",
        "DROP INDEX goals_by_position",
        "DROP TABLE outbound_message_identity",
        "DROP TABLE maintenance_jobs",
    ] {
        sql(root, statement, true);
    }
    sql(
        root,
        "DELETE FROM schema_migrations WHERE version > 9",
        true,
    );
    sql(root, "PRAGMA user_version=9", true);
    for (keep, index) in [
        (tasks_index, "tasks_by_position"),
        (runs_index, "runs_by_position"),
    ] {
        if !keep {
            sql(root, &format!("DROP INDEX {index}"), true);
        }
    }
    let have = sql(
        root,
        "SELECT name FROM sqlite_schema WHERE name IN ('tasks_by_position','runs_by_position') ORDER BY name",
        false,
    );
    let want: Vec<_> = [
        (runs_index, "runs_by_position"),
        (tasks_index, "tasks_by_position"),
    ]
    .into_iter()
    .filter(|(keep, _)| *keep)
    .map(|(_, name)| json!([name]))
    .collect();
    assert_eq!(have, Value::Array(want), "fixture index shape");
    assert_eq!(sql(root, "PRAGMA user_version", false), json!([[9]]));
    assert_eq!(
        sql(
            root,
            "SELECT version FROM schema_migrations ORDER BY version",
            false
        ),
        json!([[1], [2], [3], [4], [5], [6], [7], [8], [9]])
    );
    assert_eq!(sql(root, "PRAGMA quick_check", true), json!([["ok"]]));
}

#[test]
fn every_entry_point_refuses_a_non_current_destination_unchanged_and_says_how_to_reimport() {
    let mut shapes = 0;
    for finished in [true, false] {
        for (tasks_index, runs_index) in
            [(true, true), (false, false), (true, false), (false, true)]
        {
            for pointer in [true, false] {
                if pointer && !finished {
                    continue; // an unfinished import never published a pointer
                }
                let root = tempfile::tempdir().unwrap();
                source(root.path());
                if finished {
                    run(root.path(), &[], 0);
                    if !pointer {
                        fs::remove_file(root.path().join("source/.orch-project")).unwrap();
                    }
                } else {
                    super::legacy_runs::unfinished(root.path(), &[]);
                }
                predecessor(root.path(), tasks_index, runs_index);
                let before = quiescent(root.path());
                let pointer_before = fs::read(root.path().join("source/.orch-project")).ok();
                assert_eq!(pointer_before.is_some(), pointer);
                for arguments in [
                    &[][..],
                    &["--dry-run"],
                    &["--resume"],
                    &["--dry-run", "--resume"],
                    &["--resume", "--yes"],
                ] {
                    let refused = run(root.path(), arguments, 2);
                    let text = detail(&refused);
                    let ctx = format!(
                        "finished={finished} {tasks_index}/{runs_index} pointer={pointer} {arguments:?}: {text}"
                    );
                    assert!(text.starts_with("incompatible destination schema"), "{ctx}");
                    assert!(
                        refused["preflight"].is_null() && refused["imported"] == 0,
                        "{ctx}"
                    );
                    assert_eq!(refused["unfinished"], false, "{ctx}");
                    // The guidance names every entry that blocks the next import, and
                    // only those that exist.
                    let dest = database(root.path()).parent().unwrap().to_owned();
                    assert!(text.contains(&format!("{dest:?}")), "{ctx}");
                    assert!(text.contains("its project record"), "{ctx}");
                    assert_eq!(text.contains("the source pointer"), pointer, "{ctx}");
                    assert!(
                        text.contains("delete") && text.contains("import again"),
                        "{ctx}"
                    );
                    assert_eq!(quiescent(root.path()), before, "{ctx}");
                    assert_eq!(
                        fs::read(root.path().join("source/.orch-project")).ok(),
                        pointer_before,
                        "{ctx}"
                    );
                    assert!(!root.path().join("data/backups").exists(), "{ctx}");
                    assert_eq!(
                        sql(root.path(), "PRAGMA user_version", false),
                        json!([[9]]),
                        "{ctx}"
                    );
                }
                shapes += 1;
            }
        }
    }
    assert_eq!(shapes, 12);
}

#[test]
fn a_newer_schema_is_refused_like_an_older_one() {
    let current = orch_infra::sqlite::migrations::SCHEMA_VERSION;
    for finished in [true, false] {
        for ledger in [false, true] {
            let root = tempfile::tempdir().unwrap();
            source(root.path());
            if finished {
                run(root.path(), &[], 0);
            } else {
                super::legacy_runs::unfinished(root.path(), &[]);
            }
            if ledger {
                sql(
                    root.path(),
                    &format!(
                        "INSERT INTO schema_migrations(version,applied_at) VALUES({},0)",
                        current + 1
                    ),
                    true,
                );
            }
            sql(
                root.path(),
                &format!("PRAGMA user_version={}", current + 1),
                true,
            );
            let before = quiescent(root.path());
            for arguments in [
                &[][..],
                &["--dry-run"],
                &["--resume"],
                &["--dry-run", "--resume"],
            ] {
                let refused = run(root.path(), arguments, 2);
                assert!(
                    detail(&refused).starts_with("incompatible destination schema")
                        && detail(&refused).contains("import again"),
                    "{finished} {ledger} {arguments:?}: {refused}"
                );
                assert_eq!(quiescent(root.path()), before);
            }
        }
    }
}

#[test]
fn following_the_guidance_imports_again_and_the_current_schema_still_resumes_and_replays() {
    // Unfinished, current schema: resume completes and publishes the pointer.
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    super::legacy_runs::unfinished(root.path(), &[]);
    run(root.path(), &["--dry-run", "--resume"], 0);
    assert!(!root.path().join("source/.orch-project").exists());
    run(root.path(), &["--resume"], 0);
    assert!(root.path().join("source/.orch-project").exists());
    // Completed replay, pointer healthy and then missing: nothing else changes.
    let before = quiescent(root.path());
    let replay = run(root.path(), &[], 0);
    assert_eq!(detail(&replay), "import already complete");
    assert_eq!(quiescent(root.path()), before);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    let dry = run(root.path(), &["--dry-run"], 0);
    assert!(detail(&dry).contains("repairable missing pointer"), "{dry}");
    assert!(!root.path().join("source/.orch-project").exists());
    let repaired = run(root.path(), &[], 0);
    assert_eq!(
        detail(&repaired),
        "completed import; missing pointer repaired"
    );
    assert!(root.path().join("source/.orch-project").exists());

    // A completed predecessor: delete exactly what the refusal names, then import again.
    for finished in [true, false] {
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        if finished {
            run(root.path(), &[], 0);
        } else {
            super::legacy_runs::unfinished(root.path(), &[]);
        }
        predecessor(root.path(), true, false);
        let refused = run(root.path(), &[], 2);
        let text = detail(&refused).to_owned();
        let named: Vec<PathBuf> = text
            .split('"')
            .skip(1)
            .step_by(2)
            .map(PathBuf::from)
            .collect();
        assert_eq!(named.len(), if finished { 3 } else { 2 }, "{text}");
        // Importing without following the guidance keeps refusing.
        run(root.path(), &[], 2);
        for path in &named {
            assert!(path.starts_with(root.path()), "{path:?}");
            if fs::symlink_metadata(path).unwrap().is_dir() {
                fs::remove_dir_all(path).unwrap();
            } else {
                fs::remove_file(path).unwrap();
            }
        }
        let fresh = run(root.path(), &[], 0);
        assert_eq!(detail(&fresh), "import complete");
        assert!(root.path().join("source/.orch-project").exists());
        assert_eq!(
            sql(root.path(), "PRAGMA user_version", false),
            json!([[orch_infra::sqlite::migrations::SCHEMA_VERSION]])
        );
        assert_eq!(
            sql(
                root.path(),
                "SELECT count(*) FROM sqlite_schema WHERE name IN ('tasks_by_position','runs_by_position')",
                false
            ),
            json!([[2]])
        );
    }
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

#[test]
fn native_projection_damage_refuses_cold_publication() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    fs::write(root.path().join("source/.orchestry/tasks/alpha.yml"), "id: alpha\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n").unwrap();
    run(root.path(), &[], 0);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    sql(
        root.path(),
        "UPDATE tasks SET title='persistent destination damage'",
        true,
    );
    assert_eq!(
        sql(root.path(), "PRAGMA quick_check", true),
        json!([["ok"]])
    );
    let before = all_rows(&database(root.path()));
    let original = super::source_safety::source_snapshot(root.path());
    for args in [&["--dry-run"][..], &["--resume"]] {
        run(root.path(), args, 2);
        assert!(!root.path().join("source/.orch-project").exists());
        assert_eq!(all_rows(&database(root.path())), before);
    }
    assert_eq!(super::source_safety::source_snapshot(root.path()), original);
    sql(root.path(), "UPDATE tasks SET title='synthetic'", true);
    run(root.path(), &["--resume"], 0);
}

#[test]
fn completion_uses_the_selected_ledger_and_cleans_up_refusals() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let mut task = orch_core::test_support::make_task();
    task.id = "selected".into();
    task.description = "x".repeat(32_768);
    fs::write(
        root.path().join("source/.orchestry/tasks/selected.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    let refused = run(root.path(), &["--memory-limit-bytes", "1"], 2);
    assert_eq!(refused["memory_budget"]["limit"], 1);
    assert_eq!(refused["memory_budget"]["phase"], "pre_write");
    assert!(!root.path().join("data").exists());
    run(root.path(), &[], 0);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    let before = all_rows(&database(root.path()));
    // Above the fixed and SQLite minima but below the first native reader's
    // live envelope. The same ledger must still contain its heap reservation.
    let refused = run(
        root.path(),
        &["--resume", "--memory-limit-bytes", "234881024"],
        2,
    );
    assert_eq!(refused["memory_budget"]["limit"], 234881024);
    assert_eq!(refused["memory_budget"]["mechanism"], "orch");
    assert_eq!(refused["unfinished"], false);
    assert!(!root.path().join("source/.orch-project").exists());
    assert_eq!(all_rows(&database(root.path())), before);
    run(root.path(), &["--resume"], 0);
}

#[test]
fn every_native_family_and_reverse_reference_is_checked_before_repair() {
    fn copy(from: &Path, to: &Path) {
        fs::create_dir_all(to).unwrap();
        for entry in fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    let root = tempfile::tempdir().unwrap();
    copy(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/storage/generated/small"),
        &root.path().join("source"),
    );
    let mut task = orch_core::test_support::make_task();
    task.id = "chunked".into();
    task.description = "雪".repeat(23_000);
    fs::write(
        root.path().join("source/.orchestry/tasks/chunked.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
    // A second independent family also has a real chunk manifest.
    let run_path = fs::read_dir(root.path().join("source/.orchestry/runs"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.extension().is_some_and(|e| e == "json")
                && p.file_name().is_some_and(|n| n != "_index.json")
        })
        .unwrap();
    let mut value: Value = serde_json::from_slice(&fs::read(&run_path).unwrap()).unwrap();
    value["prompt"] = json!("é".repeat(33_000));
    fs::write(run_path, serde_json::to_vec(&value).unwrap()).unwrap();
    run(root.path(), &[], 0);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
    let db = database(root.path());
    let healthy = root.path().join("healthy.db");
    let backup = |from: &Path, to: &Path| {
        let output=Command::new("/usr/bin/python3").env_clear().args(["-I","-c","import sqlite3,sys;s=sqlite3.connect(sys.argv[1]);d=sqlite3.connect(sys.argv[2]);s.backup(d);d.close();s.close()"])
            .arg(from).arg(to).output().unwrap();
        assert!(output.status.success(), "{output:?}");
    };
    backup(&db, &healthy);
    let source_before = super::source_safety::source_snapshot(root.path());
    for mutation in [
        "UPDATE tasks SET title='private mismatch'",
        "UPDATE tasks SET position=0",
        "UPDATE tasks SET position=1",
        "UPDATE counters SET value=0 WHERE name='position:task'",
        "DELETE FROM counters WHERE name='position:task'",
        "UPDATE agents SET name='private mismatch'",
        "UPDATE teams SET name='private mismatch'",
        "UPDATE runs SET status='failed'",
        "UPDATE context_entries SET value='private mismatch'",
        "UPDATE project_config SET value='private mismatch'",
        "UPDATE templates SET body='private mismatch'",
        "UPDATE goals SET title='private mismatch'",
        "UPDATE messages SET subject='private mismatch'",
        "UPDATE retry_queue SET attempt=0",
        "DELETE FROM task_labels",
        "DELETE FROM team_members",
        "DELETE FROM task_details WHERE task_id='chunked'",
        "UPDATE import_manifest SET source_sha256='invalid' WHERE entity='task' AND entity_id='chunked'",
        "UPDATE task_blob_refs SET ordinal=ordinal+1 WHERE task_id='chunked'",
        "UPDATE entity_blob_refs SET ordinal=ordinal+1 WHERE family='run' AND locator='/prompt'",
        "UPDATE task_details SET task_id='unowned' WHERE task_id='chunked'",
        "UPDATE entity_details SET entity_key='unowned' WHERE family='template'",
        "UPDATE task_blob_refs SET task_id='unowned' WHERE task_id='chunked'",
        "UPDATE run_events SET at=at+1",
        "UPDATE run_events SET type='private mismatch'",
        "DELETE FROM run_events WHERE seq=1",
    ] {
        let output=Command::new("/usr/bin/python3").env_clear().env("HOME",root.path().join("home")).env("TMPDIR",root.path())
            .args(["-I","-c","import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit();c.close()"])
            .arg(&db).arg(mutation).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(
            sql(root.path(), "PRAGMA quick_check", true),
            json!([["ok"]]),
            "{mutation}"
        );
        let before = all_rows(&db);
        for args in [&["--dry-run"][..], &["--resume"]] {
            let refusal = run(root.path(), args, 2);
            assert!(!refusal.to_string().contains("private mismatch"));
            assert!(!root.path().join("source/.orch-project").exists());
            assert_eq!(all_rows(&db), before, "{mutation}");
        }
        assert_eq!(
            super::source_safety::source_snapshot(root.path()),
            source_before
        );
        backup(&healthy, &db);
    }
    run(root.path(), &["--dry-run"], 0);
    run(root.path(), &["--resume"], 0);
}

#[test]
fn zero_length_prompt_objects_still_reserve_the_native_reader_window() {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().join("source/.orchestry/runs");
    fs::create_dir_all(&base).unwrap();
    fs::write(base.join("run_empty.json"),serde_json::to_vec(&json!({"id":"run_empty","task_id":"task_missing","agent_id":"agent_missing","attempt":0,"status":"succeeded","started_at":"opaque","workspace_path":"/never/open","prompt":""})).unwrap()).unwrap();
    let source_before = super::source_safety::source_snapshot(root.path());
    for flags in [
        vec!["--dry-run", "--memory-limit-bytes", "419430400"],
        vec!["--memory-limit-bytes", "419430400"],
    ] {
        let refused = run(root.path(), &flags, 2);
        assert_eq!(refused["memory_budget"]["phase"], "pre_write");
        assert_eq!(refused["memory_budget"]["mechanism"], "orch");
        assert!(!root.path().join("data").exists());
        assert!(!root.path().join("source/.orch-project").exists());
        assert_eq!(
            super::source_safety::source_snapshot(root.path()),
            source_before
        );
    }
    run(root.path(), &[], 0);
}

/// Listing metadata is one aggregate ledger, so exhausting it implicates no source
/// item: the final object has the empty path whichever directory was being listed, the
/// mechanism is the listing's and not the rendering's, and nothing is created.
#[test]
fn aggregate_metadata_exhaustion_has_an_empty_path_and_creates_nothing() {
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let tasks = root.path().join("source/.orchestry/tasks");
    // Names of several lengths, so the room left after the refused entry varies.
    for n in 0..5000 {
        fs::write(
            tasks.join(format!("{}{n:04}.yml", "t".repeat(1 + n % 7))),
            b"",
        )
        .unwrap();
    }
    let source_before = super::source_safety::source_snapshot(root.path());
    for extra in [1_200_000, 1_200_300, 1_200_600] {
        let limit = (orch_infra::import::preflight::TERMINAL_RESERVE_BYTES + extra).to_string();
        for mode in [&["--dry-run"][..], &[]] {
            let mut args = vec!["--memory-limit-bytes", limit.as_str()];
            args.extend_from_slice(mode);
            let refused = run(root.path(), &args, 2);
            let memory = &refused["memory_budget"];
            assert_eq!(
                memory["mechanism"], "metadata",
                "{extra} {mode:?}: {refused}"
            );
            assert_eq!(memory["phase"], "pre_write", "{extra} {mode:?}: {refused}");
            assert_eq!(memory["path"], "", "{extra} {mode:?}: {refused}");
            assert!(!root.path().join("data").exists());
            assert!(!root.path().join("source/.orch-project").exists());
        }
    }
    assert_eq!(
        super::source_safety::source_snapshot(root.path()),
        source_before
    );
}
