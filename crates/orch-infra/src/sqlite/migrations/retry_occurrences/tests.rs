use super::*;
use crate::sqlite::migrations::{self, *};
use crate::sqlite::{ConnectionRole, SqliteError, Synchronous, open_connection, test_data};
use rusqlite::types::Value;
use rusqlite_migration::{M, Migrations};

// Exact frozen-writer bytes, independently captured before codec edits. C1-C3
// are literal grammar fixtures checked by the real predecessor readers.
const G0: &str = include_str!("fixtures/g0.json");
const ABZ: &str = include_str!("fixtures/g1-abz.json");
const ABAZ: &str = include_str!("fixtures/g1-abaz.json");
const INLINE: &str = include_str!("fixtures/g1-inline.json");
const C1: &str = include_str!("fixtures/c1-null-blob.json");
const C2_SPACE: &str = " \n { \"v\" : 1 , \"inline\" : \"a\" , \"blob\" : null } \t";
const C2_ESCAPE: &str = include_str!("fixtures/c2-escaped.json");
const C3: &str = include_str!("fixtures/c3-null-inline.json");

fn six() -> [&'static str; 6] {
    [
        INITIAL_SCHEMA,
        ATTENTION_FACTS,
        TASK_FORMAT,
        AGENT_TEAM_RUN,
        CONTEXT_CONFIG_TEMPLATE_GOAL,
        MESSAGE_FORMAT,
    ]
}
fn plenty() -> DiskSpace {
    DiskSpace {
        available: 100 << 30,
        total: 200 << 30,
    }
}
fn predecessor() -> Connection {
    let mut conn = Connection::open_in_memory().unwrap();
    // This is the shipped predecessor list, not a fake user_version assignment.
    let steps = six();
    let scripts: Vec<_> = steps
        .iter()
        .enumerate()
        .map(|(i, s)| format!("{s}; INSERT INTO schema_migrations VALUES({},0);", i + 1))
        .collect();
    Migrations::new(scripts.iter().map(|s| M::up(s)).collect())
        .to_latest(&mut conn)
        .unwrap();
    conn
}
fn seed(conn: &Connection, project: &str, task: &str, error: Option<&str>) {
    conn.execute(
        "INSERT INTO retry_queue VALUES(?1,?2,1,9,?3)",
        params![project, task, error],
    )
    .unwrap();
}
fn rows(conn: &Connection, table: &str) -> Vec<Vec<Value>> {
    let mut statement = conn
        .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2"))
        .unwrap();
    let width = statement.column_count();
    statement
        .query_map([], |r| (0..width).map(|i| r.get(i)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}
fn refs(conn: &Connection, project: &str, task: &str) -> Vec<(i64, String, i64)> {
    conn.prepare("SELECT ordinal,sha256,size FROM retry_blob_refs WHERE project_id=?1 AND task_id=?2 ORDER BY ordinal").unwrap()
        .query_map(params![project,task],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap()
}
fn doc(conn: &Connection, project: &str, task: &str) -> Option<String> {
    conn.query_row(
        "SELECT error FROM retry_queue WHERE project_id=?1 AND task_id=?2",
        params![project, task],
        |r| r.get(0),
    )
    .unwrap()
}
fn golden_seed(conn: &Connection) {
    for (project, task, input) in [
        ("p", "inline", INLINE),
        ("p", "g0", G0),
        ("p", "abz", ABZ),
        ("p", "abaz", ABAZ),
        ("q", "abaz", ABAZ),
    ] {
        seed(conn, project, task, Some(input));
    }
    conn.execute(
        "INSERT INTO blobs VALUES('p',?1,65537,'disk',0,NULL)",
        ["f".repeat(64)],
    )
    .unwrap();
}
fn assert_rolled_back(
    conn: &Connection,
    before: &[Vec<Value>],
    blobs: &[Vec<Value>],
    ledger: &[Vec<Value>],
) {
    assert_eq!(rows(conn, "retry_queue"), before);
    assert_eq!(rows(conn, "blobs"), blobs);
    assert_eq!(rows(conn, "schema_migrations"), ledger);
    assert_eq!(
        conn.pragma_query_value::<i64, _>(None, "user_version", |r| r.get(0))
            .unwrap(),
        6
    );
    assert_eq!(
        conn.query_row::<i64, _, _>(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'retry_blob_refs%'",
            [],
            |r| r.get(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row::<String, _, _>("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap(),
        "ok"
    );
}
// Use the actual migration library's numbered transaction and ledger update,
// injecting only the hook callback. Earlier targets remain committed.
fn faulted(
    conn: &mut Connection,
    fault: impl Fn(&Connection, i64) -> HookResult + Send + Sync + 'static,
) -> std::result::Result<(), rusqlite_migration::Error> {
    let fault = std::sync::Arc::new(fault);
    let steps = six();
    let mut list: Vec<_> = steps.iter().map(|s| M::up(s)).collect();
    list.push(M::up_with_hook("", move |tx| {
        apply_inner(
            tx,
            &format!("{RETRY_OCCURRENCES}; INSERT INTO schema_migrations VALUES(7,0);"),
            |conn, n| fault(conn, n),
        )
    }));
    Migrations::new(list).to_latest(conn)
}

#[test]
fn golden_conversion_keeps_order_multiplicity_projects_inline_and_registrations() {
    let mut conn = predecessor();
    golden_seed(&conn);
    let blobs = rows(&conn, "blobs");
    faulted(&mut conn, |_, _| Ok(())).unwrap();
    assert_eq!(doc(&conn, "p", "inline").as_deref(), Some(INLINE));
    assert_eq!(
        doc(&conn, "p", "g0").unwrap(),
        r#"{"v":2,"refs":{"sha256":"008ffc88d3c96a9f307524eb361e47c5222a887fc45fa0c1fb8d429c5c23b430","bytes":65537}}"#
    );
    for (project, task, input) in [
        ("p", "g0", G0),
        ("p", "abz", ABZ),
        ("p", "abaz", ABAZ),
        ("q", "abaz", ABAZ),
    ] {
        let Stored::Blob(blob) = parse(input).unwrap() else {
            panic!()
        };
        assert_eq!(
            refs(&conn, project, task),
            blob.chunks
                .iter()
                .enumerate()
                .map(|(i, c)| (i as i64, c.sha256.clone(), c.size as i64))
                .collect::<Vec<_>>()
        );
        assert_eq!(doc(&conn, project, task).unwrap(), header(&blob));
    }
    assert_eq!(rows(&conn, "blobs"), blobs);
    assert_eq!(rows(&conn, "retry_queue").len(), 5);
    assert_eq!(rows(&conn, "retry_blob_refs").len(), 12);
}

#[test]
fn frozen_grammar_preserves_inline_and_damage_and_converts_optional_null_inline() {
    let mut conn = predecessor();
    let bads = [
        None,
        Some("not JSON"),
        Some(r#"{"v":1,"blob":{"sha256":"a","bytes":65537,"chunks":[]}}"#),
        Some(include_str!("fixtures/f8-unknown-refs.json")),
    ];
    for (i, bad) in bads.into_iter().enumerate() {
        seed(&conn, "p", &format!("bad{i}"), bad);
    }
    for (task, input) in [
        ("c1", C1),
        ("space", C2_SPACE),
        ("escape", C2_ESCAPE),
        ("inline", INLINE),
    ] {
        seed(&conn, "p", task, Some(input));
    }
    seed(&conn, "p", "c3", Some(C3));
    let before = rows(&conn, "retry_queue");
    faulted(&mut conn, |_, _| Ok(())).unwrap();
    for row in before.iter().filter(|r| r[1] != Value::Text("c3".into())) {
        assert!(rows(&conn, "retry_queue").contains(row));
    }
    assert_eq!(refs(&conn, "p", "c3").len(), 1);
    assert_eq!(rows(&conn, "retry_blob_refs").len(), 1);
}

fn huge(tail: u64) -> String {
    let chunks: Vec<_> = (0..44619)
        .map(|i| {
            format!(
                r#"{{"sha256":"{}","size":{}}}"#,
                "a".repeat(64),
                if i == 44618 { tail } else { MAX_BLOB_BYTES }
            )
        })
        .collect();
    format!(
        r#"{{"v":1,"blob":{{"sha256":"{}","bytes":{},"chunks":[{}]}}}}"#,
        "b".repeat(64),
        44618 * MAX_BLOB_BYTES + tail,
        chunks.join(",")
    )
}
#[test]
fn exact_document_cap_converts_and_one_byte_over_remains_byte_identical() {
    let mut conn = predecessor();
    let exact = huge(1);
    let over = huge(10);
    assert_eq!(exact.len(), 4194304);
    assert_eq!(over.len(), 4194305);
    seed(&conn, "p", "exact", Some(&exact));
    seed(&conn, "p", "over", Some(&over));
    faulted(&mut conn, |_, _| Ok(())).unwrap();
    assert_eq!(refs(&conn, "p", "exact").len(), 44619);
    assert!(refs(&conn, "p", "over").is_empty());
    assert_eq!(doc(&conn, "p", "over"), Some(over));
}
#[test]
fn missing_and_cross_project_registration_stay_missing_and_empty_keys_are_walked() {
    let mut conn = predecessor();
    seed(&conn, "", "", Some(G0));
    seed(&conn, "p", "", Some(ABAZ));
    seed(&conn, "p", "native-damage", Some(G0));
    conn.execute(
        "UPDATE retry_queue SET attempt=0,due_at=-1 WHERE task_id='native-damage'",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO blobs VALUES('q',?1,65537,'disk',0,NULL)",
        ["008ffc88d3c96a9f307524eb361e47c5222a887fc45fa0c1fb8d429c5c23b430"],
    )
    .unwrap();
    let before = rows(&conn, "blobs");
    faulted(&mut conn, |_, _| Ok(())).unwrap();
    assert_eq!(refs(&conn, "", "").len(), 1);
    assert_eq!(refs(&conn, "p", "").len(), 4);
    assert_eq!(refs(&conn, "p", "native-damage").len(), 1);
    assert_eq!(rows(&conn, "blobs"), before);
    assert_eq!(
        conn.query_row::<(i64, i64), _, _>(
            "SELECT attempt,due_at FROM retry_queue WHERE task_id='native-damage'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?))
        )
        .unwrap(),
        (0, -1)
    );
}
#[test]
fn statement_failure_after_two_conversions_rolls_back_and_next_attempt_succeeds() {
    let mut conn = predecessor();
    golden_seed(&conn);
    let before = rows(&conn, "retry_queue");
    let blobs = rows(&conn, "blobs");
    let ledger = rows(&conn, "schema_migrations");
    let error = faulted(&mut conn, |conn, n| {
        if n == 2 {
            conn.execute_batch("INSERT INTO absent_table VALUES(1)")?;
        }
        Ok(())
    })
    .unwrap_err();
    assert!(error.to_string().contains("absent_table"));
    assert_rolled_back(&conn, &before, &blobs, &ledger);
    faulted(&mut conn, |_, _| Ok(())).unwrap();
    assert_eq!(rows(&conn, "retry_blob_refs").len(), 12);
}
#[test]
fn comparison_faults_abort_header_rewrite_swapped_equal_chunks_and_lost_repeat() {
    for mode in 0..3 {
        let mut conn = predecessor();
        golden_seed(&conn);
        let before = rows(&conn, "retry_queue");
        let blobs = rows(&conn, "blobs");
        let ledger = rows(&conn, "schema_migrations");
        let error = faulted(&mut conn, move |conn, n| {
            if n == 1 {
                match mode {
                    0 => { conn.execute("UPDATE retry_queue SET error=replace(error,'201326602','10') WHERE task_id='abaz' AND project_id='p'", [])?; }
                    1 => {
                        let original = refs(conn, "p", "abaz");
                        conn.execute("UPDATE retry_blob_refs SET sha256=?1 WHERE project_id='p' AND task_id='abaz' AND ordinal=0", [&original[1].1])?;
                        conn.execute("UPDATE retry_blob_refs SET sha256=?1 WHERE project_id='p' AND task_id='abaz' AND ordinal=1", [&original[0].1])?;
                    }
                    _ => { conn.execute("DELETE FROM retry_blob_refs WHERE project_id='p' AND task_id='abaz' AND ordinal=2", [])?; }
                }
            }
            Ok(())
        }).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("retry format v2 conversion differs"),
            "{error}"
        );
        assert_rolled_back(&conn, &before, &blobs, &ledger);
    }
}
#[test]
fn table_enforces_f9_and_index_and_has_no_foreign_keys() {
    let mut conn = predecessor();
    faulted(&mut conn, |_, _| Ok(())).unwrap();
    let hash = "a".repeat(64);
    for (ordinal, sha, size) in [
        (-1, hash.clone(), 1),
        (0, hash.clone(), 0),
        (0, hash.clone(), MAX_BLOB_BYTES + 1),
        (0, "A".repeat(64), 1),
        (0, "a".repeat(63), 1),
        (0, format!("{}\0", "a".repeat(63)), 1),
    ] {
        assert!(
            conn.execute(
                "INSERT INTO retry_blob_refs VALUES('p','t',?1,?2,?3)",
                params![ordinal, sha, size as i64]
            )
            .is_err()
        );
    }
    conn.execute(
        "INSERT INTO retry_blob_refs VALUES('p','t',0,?1,1)",
        [&hash],
    )
    .unwrap();
    assert!(
        conn.execute(
            "INSERT INTO retry_blob_refs VALUES('p','t',0,?1,1)",
            [&hash]
        )
        .is_err()
    );
    assert_eq!(
        conn.query_row::<i64, _, _>(
            "SELECT count(*) FROM pragma_foreign_key_list('retry_blob_refs')",
            [],
            |r| r.get(0)
        )
        .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row::<(i64, i64), _, _>(
            "SELECT strict,wr FROM pragma_table_list WHERE name='retry_blob_refs'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?))
        )
        .unwrap(),
        (1, 1)
    );
    let index: Vec<String> = conn
        .prepare("SELECT name FROM pragma_index_info('retry_blob_refs_by_hash') ORDER BY seqno")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(index, ["project_id", "sha256"]);
}

#[test]
fn shipped_runner_converts_and_predecessor_list_refuses_newer_schema() {
    let (tmp, data) = test_data();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    apply_migrations(&data, &mut conn, &six(), plenty()).unwrap();
    golden_seed(&conn);
    conn.execute_batch("INSERT INTO projects VALUES('p','p','synthetic-p','active',0,1); INSERT INTO projects VALUES('q','q','synthetic-q','active',0,1);").unwrap();
    let before = rows(&conn, "retry_queue");
    let blobs = rows(&conn, "blobs");
    let ledger = rows(&conn, "schema_migrations");
    migrations::migrate(&data, &mut conn).unwrap();
    assert_eq!(rows(&conn, "retry_blob_refs").len(), 12);
    let copies: Vec<_> = std::fs::read_dir(tmp.path().join("data/backups"))
        .unwrap()
        .collect::<std::io::Result<_>>()
        .unwrap();
    assert_eq!(copies.len(), 1);
    let copy = Connection::open_with_flags(
        copies[0].path().join("orch.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_rolled_back(&copy, &before, &blobs, &ledger);
    assert!(matches!(
        apply_migrations(&data, &mut conn, &six(), plenty()),
        Err(SqliteError::NewerSchema {
            database: migrations::SCHEMA_VERSION,
            binary: 6
        })
    ));
}

#[test]
#[ignore = "private crash harness invokes this helper with an inherited socket"]
fn retry_migration_crash_child() {
    use std::io::{Read, Write};
    use std::os::fd::AsFd;
    use std::os::unix::net::UnixStream;
    let path = std::env::var_os("RETRY_MIGRATION_CRASH_DB").expect("private fixture path");
    let mut conn = Connection::open(path).unwrap();
    if std::env::var_os("RETRY_MIGRATION_RESUME").is_some() {
        let old = six();
        Migrations::new(old.iter().map(|sql| M::up(sql)).collect())
            .to_latest(&mut conn)
            .unwrap();
        faulted(&mut conn, |_, _| Ok(())).unwrap();
        return;
    }
    let stream = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned().unwrap());
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(30)))
        .unwrap();
    faulted(&mut conn, move |_, n| {
        if n == 2 {
            stream.try_clone().unwrap().write_all(b"M").unwrap();
            let mut b = [0];
            stream.try_clone().unwrap().read_exact(&mut b).unwrap();
            panic!("child unexpectedly released");
        }
        Ok(())
    })
    .unwrap();
}

#[test]
fn only_document_refusals_are_left_type_failures_abort() {
    let mut conn = predecessor();
    // Synthetic damaged predecessor with an integer error. It must be a native
    // type failure, never counted as a refused JSON document.
    conn.execute_batch("DROP TABLE retry_queue; CREATE TABLE retry_queue(project_id TEXT,task_id TEXT,attempt INTEGER,due_at INTEGER,error,PRIMARY KEY(project_id,task_id)); INSERT INTO retry_queue VALUES('p','a',1,9,17);").unwrap();
    let before = rows(&conn, "retry_queue");
    let blobs = rows(&conn, "blobs");
    let ledger = rows(&conn, "schema_migrations");
    let error = faulted(&mut conn, |_, _| Ok(())).unwrap_err();
    assert!(error.to_string().contains("Invalid column type"), "{error}");
    assert_rolled_back(&conn, &before, &blobs, &ledger);
}

#[test]
fn wrong_counts_and_duplicate_one_object_manifest_are_preserved_without_refs() {
    let mut conn = predecessor();
    let mut duplicate: serde_json::Value = serde_json::from_str(G0).unwrap();
    let chunk = duplicate["blob"]["chunks"][0].clone();
    duplicate["blob"]["chunks"]
        .as_array_mut()
        .unwrap()
        .push(chunk);
    let duplicate = duplicate.to_string();
    let mut wrong: serde_json::Value = serde_json::from_str(ABAZ).unwrap();
    wrong["blob"]["chunks"].as_array_mut().unwrap().pop();
    let wrong = wrong.to_string();
    seed(&conn, "p", "duplicate", Some(&duplicate));
    seed(&conn, "p", "wrong", Some(&wrong));
    let before = rows(&conn, "retry_queue");
    faulted(&mut conn, |_, _| Ok(())).unwrap();
    assert_eq!(rows(&conn, "retry_queue"), before);
    assert!(rows(&conn, "retry_blob_refs").is_empty());
}
