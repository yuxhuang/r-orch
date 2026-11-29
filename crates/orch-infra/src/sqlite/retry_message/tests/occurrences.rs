//! Ordered rows, atomic replacement and fail-closed naming.
use super::*;

#[test]
fn caught_occurrence_insert_failure_restores_old_value_while_outer_work_commits() {
    let mut rig = rig();
    rig.put("p", &retry("t", 2, 9, &"a".repeat(70_000)));
    let before = rig.stored("p", "t");
    let registrations = rig.registrations("p");
    let named = rig.reader("p").named_objects().unwrap();
    let snapshot = |conn: &Connection| {
        [
            "SELECT project_id,task_id,attempt,due_at,error FROM retry_queue ORDER BY project_id,task_id",
            "SELECT project_id,task_id,ordinal,sha256,size FROM retry_blob_refs ORDER BY project_id,task_id,ordinal",
            "SELECT project_id,sha256,size,storage_location,created_at,unreferenced_since FROM blobs ORDER BY project_id,sha256",
        ]
        .map(|sql| {
            let mut statement = conn.prepare(sql).unwrap();
            let columns = statement.column_count();
            statement
                .query_map([], |row| {
                    (0..columns)
                        .map(|column| row.get::<_, rusqlite::types::Value>(column))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        })
    };
    let rows_before = snapshot(&rig.conn);
    rig.conn.execute_batch("CREATE TRIGGER refuse_ref BEFORE INSERT ON retry_blob_refs WHEN NEW.ordinal=1 BEGIN SELECT RAISE(ABORT,'occurrence refused'); END;").unwrap();
    let who = caller("p");
    let tx = rig.conn.transaction().unwrap();
    let result = Retries::new(&tx, &who, &rig.blobs).put_retry(
        &retry(
            "t",
            3,
            8,
            &"b".repeat(crate::blob::MAX_BLOB_BYTES as usize + 1),
        ),
        0,
    );
    assert!(matches!(result, Err(SqliteError::Sql(_))), "{result:?}");
    tx.execute(
        "INSERT INTO counters(project_id,name,value) VALUES('p','other',1)",
        [],
    )
    .unwrap();
    tx.commit().unwrap();
    assert_eq!(snapshot(&rig.conn), rows_before);
    assert_eq!(rig.stored("p", "t"), before);
    assert_eq!(rig.registrations("p"), registrations);
    assert_eq!(rig.reader("p").named_objects().unwrap(), named);
    assert_eq!(
        rig.conn
            .query_row("SELECT value FROM counters WHERE name='other'", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
}

#[test]
fn extra_occurrence_is_count_damage_on_all_selecting_reads() {
    let mut rig = rig();
    rig.put("p", &retry("t", 1, 1, &"a".repeat(70_000)));
    rig.conn.execute("INSERT INTO retry_blob_refs SELECT project_id,task_id,1,sha256,size FROM retry_blob_refs WHERE ordinal=0", []).unwrap();
    is_corrupt(rig.reader("p").read_retry("t"), "chunk count");
    is_corrupt(rig.reader("p").read_due_retries(1, 1), "chunk count");
    is_corrupt(rig.reader("p").read_retries(None, 1), "chunk count");
    is_corrupt(rig.reader("p").named_objects(), "chunk count");
    let mut sink = Sink::default();
    match bounded_retry_page_split(
        &rig.conn,
        "p",
        &rig.blobs,
        None,
        1,
        &RetryStreamAdmission::new(80_000),
        &mut sink,
        &CancellationToken::new(),
        crate::blob::MAX_BLOB_BYTES,
    ) {
        Err(BoundedRetryError::Sql(SqliteError::RetryMessageCorrupt(label))) => {
            assert_eq!(label, "chunk count")
        }
        _ => panic!("extra row must fail as chunk count before opening objects"),
    }
    assert_eq!(sink.declared, 0);
    assert_eq!(sink.seen, 0);
}

#[test]
fn inline_nul_bytes_match_the_frozen_writer_exactly() {
    let mut rig = rig();
    rig.put("p", &retry("t", 1, 1, &"\0".repeat(65_536)));
    let expected = format!(r#"{{"v":1,"inline":"{}"}}"#, "\\u0000".repeat(65_536));
    assert_eq!(rig.stored("p", "t").as_bytes(), expected.as_bytes());
    assert_eq!(expected.len(), 393_235);
    assert!(rig.reader("p").named_objects().unwrap().is_empty());
}

use super::super::{
    retries::{BoundedRetryError, bounded_retry_page_split},
    text,
};
use orch_core::store::retries::stream::{
    RetryStreamAdmission, RetryStreamError, RetryTextRow, RetryTextSink,
};
use std::collections::HashMap;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Memory(std::cell::RefCell<HashMap<BlobHash, Vec<u8>>>);
impl Objects for Memory {
    fn put(&self, bytes: &[u8]) -> Result<BlobHash, BlobError> {
        let hash = BlobHash::of(bytes);
        self.0.borrow_mut().insert(hash, bytes.to_vec());
        Ok(hash)
    }
    fn get(&self, hash: &BlobHash) -> Result<Vec<u8>, BlobError> {
        Ok(self.0.borrow().get(hash).unwrap().clone())
    }
}
#[derive(Default)]
struct Sink {
    expected: Option<Vec<u8>>,
    seen: usize,
    writes: usize,
    declared: u64,
    high: usize,
}
impl RetryTextSink for Sink {
    fn begin(
        &mut self,
        row: RetryTextRow<'_>,
        admission: &RetryStreamAdmission,
    ) -> Result<(), RetryStreamError> {
        self.declared += row.bytes;
        self.high = self.high.max(admission.used_bytes());
        Ok(())
    }
    fn write(
        &mut self,
        bytes: &[u8],
        admission: &RetryStreamAdmission,
    ) -> Result<(), RetryStreamError> {
        if let Some(expected) = &self.expected {
            assert_eq!(bytes, &expected[self.seen..self.seen + bytes.len()]);
        }
        self.seen += bytes.len();
        self.writes += 1;
        self.high = self.high.max(admission.used_bytes());
        Ok(())
    }
}

#[test]
fn fifty_thousand_occurrences_have_constant_metadata_admission_and_native_missing_object() {
    let mut rig = rig();
    let full = BlobHash::of(b"full");
    let tail = BlobHash::of(b"tail");
    let bytes = 49_999 * crate::blob::MAX_BLOB_BYTES + 10;
    let mut chunks = vec![
        text::Chunk {
            sha256: full.to_string(),
            size: crate::blob::MAX_BLOB_BYTES
        };
        49_999
    ];
    chunks.push(text::Chunk {
        sha256: tail.to_string(),
        size: 10,
    });
    let prepared = text::Prepared {
        document: text::header(&BlobHash::of(b"whole").to_string(), bytes),
        objects: vec![
            text::Object {
                hash: full,
                size: crate::blob::MAX_BLOB_BYTES,
            },
            text::Object {
                hash: tail,
                size: 10,
            },
        ],
        chunks,
    };
    let who = caller("p");
    let tx = rig.conn.transaction().unwrap();
    Retries::new(&tx, &who, &rig.blobs)
        .store(&retry("t", 1, 1, ""), &prepared, 0)
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(rig.reader("p").named_objects().unwrap().len(), 50_000);
    assert_eq!(rig.registrations("p").len(), 2);
    assert_eq!(bytes, 3_355_376_091_146);
    rig.reader("p").check_named_complete().unwrap();
    let admission = RetryStreamAdmission::new(80_000);
    let mut sink = Sink::default();
    let result = bounded_retry_page_split(
        &rig.conn,
        "p",
        &rig.blobs,
        None,
        1,
        &admission,
        &mut sink,
        &CancellationToken::new(),
        crate::blob::MAX_BLOB_BYTES,
    );
    assert!(
        matches!(
            result,
            Err(BoundedRetryError::Public(RetryStreamError::Corrupt))
        ),
        "missing object must retain pin error"
    );
    assert_eq!(sink.declared, bytes);
    assert_eq!(sink.seen, 0);
    assert!(sink.high < 80_000);
    assert_eq!(admission.used_bytes(), 0);
}

#[test]
fn real_write_and_whole_read_preserve_fifty_thousand_small_chunks() {
    let mut rig = rig();
    let memory = Memory::default();
    let value = retry("t", 1, 1, &"a".repeat(800_010));
    let who = caller("p");
    let tx = rig.conn.transaction().unwrap();
    Retries::with_objects(&tx, &who, &memory)
        .with_split(16)
        .put_retry(&value, 0)
        .unwrap();
    tx.commit().unwrap();
    let reader = RetryReader::with_objects(&rig.conn, "p", &memory).with_split(16);
    assert_eq!(reader.read_retry("t").unwrap(), Some(value.clone()));
    assert_eq!(reader.named_objects().unwrap().len(), 50_001);
    assert_eq!(reader.read_due_retries(1, 1).unwrap(), vec![value.clone()]);
    assert_eq!(reader.read_retries(None, 1).unwrap().rows, vec![value]);
}

#[test]
fn real_disk_bounded_read_streams_every_occurrence_with_constant_admission() {
    let mut rig = rig();
    let pieces = [
        b"abcdefghijklmnop".as_slice(),
        b"qrstuvwxyzABCDEF",
        b"GHIJKLMNOPQRSTUV",
        b"WXYZ0123456789!?",
        b"tail123456",
    ];
    let objects: Vec<_> = pieces
        .iter()
        .map(|bytes| text::Object {
            hash: rig.blobs.put(bytes).unwrap(),
            size: bytes.len() as u64,
        })
        .collect();
    let mut bytes = Vec::new();
    let mut chunks = Vec::new();
    for i in 0..50_001 {
        let index = if i == 50_000 { 4 } else { i % 4 };
        bytes.extend_from_slice(pieces[index]);
        chunks.push(text::Chunk {
            sha256: objects[index].hash.to_string(),
            size: objects[index].size,
        });
    }
    let prepared = text::Prepared {
        document: text::header(&BlobHash::of(&bytes).to_string(), bytes.len() as u64),
        objects,
        chunks,
    };
    let who = caller("p");
    let tx = rig.conn.transaction().unwrap();
    Retries::new(&tx, &who, &rig.blobs)
        .store(&retry("t", 1, 1, ""), &prepared, 0)
        .unwrap();
    tx.commit().unwrap();
    // Prebuilt input oracle only; the sink retains no provisional windows.
    let mut sink = Sink {
        expected: Some(bytes.clone()),
        ..Sink::default()
    };
    let admission = RetryStreamAdmission::new(80_000);
    let page = bounded_retry_page_split(
        &rig.conn,
        "p",
        &rig.blobs,
        None,
        1,
        &admission,
        &mut sink,
        &CancellationToken::new(),
        16,
    )
    .unwrap();
    assert_eq!(page.bytes, 800_010);
    assert_eq!(sink.seen, bytes.len());
    assert_eq!(sink.writes, 50_001);
    assert!(sink.high < 80_000);
    assert_eq!(admission.used_bytes(), 0);
}

#[test]
fn occurrence_damage_obeys_order_count_size_and_whole_value_precedence() {
    for (sql, expected) in [
        ("DELETE FROM retry_blob_refs WHERE ordinal=1", "chunk order"),
        ("DELETE FROM retry_blob_refs WHERE ordinal=2", "chunk count"),
        (
            "UPDATE retry_blob_refs SET size=2 WHERE ordinal=2",
            "chunk size",
        ),
        (
            "UPDATE retry_blob_refs SET sha256=printf('%064d',0) WHERE ordinal=1",
            "blob registration",
        ),
        (
            "UPDATE retry_blob_refs SET sha256=CASE ordinal WHEN 0 THEN (SELECT sha256 FROM retry_blob_refs WHERE ordinal=1) WHEN 1 THEN (SELECT sha256 FROM retry_blob_refs WHERE ordinal=0) ELSE sha256 END",
            "whole length or hash",
        ),
    ] {
        let mut rig = rig();
        let value = retry(
            "t",
            1,
            1,
            &format!("{}{}z", "a".repeat(32768), "b".repeat(32768)),
        );
        let who = caller("p");
        let tx = rig.conn.transaction().unwrap();
        Retries::new(&tx, &who, &rig.blobs)
            .with_split(32768)
            .put_retry(&value, 0)
            .unwrap();
        tx.commit().unwrap();
        // Use a saved pair for the simultaneous equal-size swap.
        if expected == "whole length or hash" {
            let names = RetryReader::new(&rig.conn, "p", &rig.blobs)
                .with_split(32768)
                .named_objects()
                .unwrap();
            rig.conn.execute("UPDATE retry_blob_refs SET sha256=CASE ordinal WHEN 0 THEN ?1 WHEN 1 THEN ?2 ELSE sha256 END",params![names[1].sha256,names[0].sha256]).unwrap();
        } else {
            rig.conn.execute(sql, []).unwrap();
        }
        let reader = rig.reader("p").with_split(32768);
        is_corrupt(reader.read_retry("t"), expected);
        is_corrupt(reader.read_due_retries(1, 1), expected);
        is_corrupt(reader.read_retries(None, 1), expected);
        if expected != "whole length or hash" {
            is_corrupt(reader.check_named_complete(), expected);
        }
        let mut sink = Sink::default();
        let result = bounded_retry_page_split(
            &rig.conn,
            "p",
            &rig.blobs,
            None,
            1,
            &RetryStreamAdmission::new(80_000),
            &mut sink,
            &CancellationToken::new(),
            32768,
        );
        if expected == "whole length or hash" {
            assert!(matches!(
                result,
                Err(BoundedRetryError::Public(RetryStreamError::Corrupt))
            ));
        } else {
            match result {
                Err(BoundedRetryError::Sql(SqliteError::RetryMessageCorrupt(label))) => {
                    assert_eq!(label, expected)
                }
                _ => panic!("wrong bounded metadata failure"),
            }
        }
    }
}

#[test]
fn naming_pages_cross_rows_and_keep_orphans_as_conservative_pins() {
    let mut rig = rig();
    let value = retry("b", 1, 1, &format!("{}z", "a".repeat(140_000)));
    let who = caller("p");
    let tx = rig.conn.transaction().unwrap();
    Retries::new(&tx, &who, &rig.blobs)
        .with_split(70000)
        .put_retry(&value, 0)
        .unwrap();
    tx.commit().unwrap();
    rig.put("p", &retry("a", 1, 1, &"x".repeat(70_000)));
    rig.put("p", &retry("inline", 1, 1, "small"));
    rig.put("q", &retry("q", 1, 1, &"x".repeat(70_000)));
    let reader = rig.reader("p").with_split(70000);
    reader.check_named_complete().unwrap();
    // A deleted header leaves a conservative pin, not a complete-set error.
    rig.conn
        .execute(
            "DELETE FROM retry_queue WHERE project_id='p' AND task_id='a'",
            [],
        )
        .unwrap();
    reader.check_named_complete().unwrap();
    let first = reader.named_objects_page(None, 2).unwrap();
    assert_eq!(
        first
            .iter()
            .map(|n| (n.task.as_str(), n.ordinal))
            .collect::<Vec<_>>(),
        [("a", 0), ("b", 0)]
    );
    let second = reader.named_objects_page(Some(("b", 0)), 2).unwrap();
    assert_eq!(
        second
            .iter()
            .map(|n| (n.task.as_str(), n.ordinal))
            .collect::<Vec<_>>(),
        [("b", 1), ("b", 2)]
    );
    assert!(
        reader
            .named_objects_page(Some(("b", 2)), 2)
            .unwrap()
            .is_empty()
    );
    assert!(rig.reader("q").check_named_complete().is_ok());
    // Inline rows can also have conservative orphan names; reads ignore them.
    rig.conn
        .execute(
            "UPDATE retry_blob_refs SET task_id='inline' WHERE project_id='p' AND task_id='a'",
            [],
        )
        .unwrap();
    reader.check_named_complete().unwrap();
    assert_eq!(reader.read_retry("inline").unwrap().unwrap().error, "small");
    assert_eq!(reader.named_objects().unwrap().len(), 4);
}

#[test]
fn v2_members_and_legacy_manifests_are_refused_before_object_access() {
    let mut rig = rig();
    rig.put("p", &retry("t", 1, 1, "old"));
    let hash = BlobHash::of(b"whole").to_string();
    for document in [
        format!(r#"{{"v":2,"refs":{{"sha256":"{hash}","bytes":65536}}}}"#),
        format!(r#"{{"v":2,"inline":"x","refs":{{"sha256":"{hash}","bytes":70000}}}}"#),
        r#"{"v":2,"refs":null}"#.into(),
        r#"{"v":1,"refs":null}"#.into(),
        r#"{"v":1,"inline":"x","refs":null}"#.into(),
        include_str!("../../migrations/retry_occurrences/fixtures/g0.json").into(),
        format!(r#"{{"v":2,"refs":{{"sha256":"{hash}","bytes":70000}},"blob":null}}"#),
    ] {
        rig.set_stored("p", "t", &document);
        if document.contains("chunks") {
            is_corrupt(rig.reader("p").read_retry("t"), "document members");
        }
        assert!(matches!(
            rig.reader("p").read_retry("t"),
            Err(SqliteError::RetryMessageCorrupt(_))
        ));
        assert!(rig.reader("p").check_named_complete().is_err());
        assert!(text::parse_stream(&document).is_err());
    }
}

fn six() -> [&'static str; 6] {
    [
        migrations::INITIAL_SCHEMA,
        migrations::ATTENTION_FACTS,
        migrations::TASK_FORMAT,
        migrations::AGENT_TEAM_RUN,
        migrations::CONTEXT_CONFIG_TEMPLATE_GOAL,
        migrations::MESSAGE_FORMAT,
    ]
}
fn space() -> migrations::DiskSpace {
    migrations::DiskSpace {
        available: 100 << 30,
        total: 200 << 30,
    }
}

fn f11_case(case: usize, label: &str) {
    let (_tmp, data) = test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = crate::sqlite::open_connection(
        &data,
        crate::sqlite::ConnectionRole::Writer,
        crate::sqlite::Synchronous::Normal,
    )
    .unwrap();
    migrations::apply_migrations(&data, &mut conn, &six(), space()).unwrap();
    let mut document = Some(r#"{"v":1,"inline":"bad"}"#.to_owned());
    match case {
        0 => document = None,
        1 => document = Some("not JSON".into()),
        2 | 3 => {
            let mut value: serde_json::Value = serde_json::from_str(include_str!(
                "../../migrations/retry_occurrences/fixtures/g0.json"
            ))
            .unwrap();
            let chunks = value["blob"]["chunks"].as_array_mut().unwrap();
            if case == 2 {
                chunks.clear();
            } else {
                chunks.push(chunks[0].clone());
            }
            document = Some(value.to_string());
        }
        4 => document = Some(" ".repeat(text::MAX_STORED_BYTES + 1)),
        _ => {}
    }
    let protected = disk.put(&vec![b'a'; 65_537]).unwrap();
    conn.execute(
        "INSERT INTO blobs VALUES('p',?1,65537,'disk',0,NULL)",
        [protected.to_string()],
    )
    .unwrap();
    let task = if case == 6 { "" } else { "damaged" };
    conn.execute(
        "INSERT INTO retry_queue VALUES('p',?1,1,99,?2)",
        params![task, document],
    )
    .unwrap();
    conn.execute("INSERT INTO retry_queue VALUES('p','safe',1,1,'{\"v\":1,\"inline\":\"safe\"}'),('q','safe',1,1,'{\"v\":1,\"inline\":\"safe\"}')",[]).unwrap();
    migrations::migrate(&data, &mut conn).unwrap();
    if case == 5 {
        conn.execute("UPDATE retry_queue SET attempt=0 WHERE task_id=?1", [task])
            .unwrap();
    }
    if case >= 7 {
        conn.execute(
            "UPDATE retry_queue SET error=?1 WHERE project_id='p' AND task_id=?2",
            params![
                text::header(&BlobHash::of(b"whole").to_string(), 70_000),
                task
            ],
        )
        .unwrap();
        if case == 8 {
            conn.execute(
                "INSERT INTO retry_blob_refs VALUES('p',?1,0,?2,70000)",
                params![task, BlobHash::of(b"missing").to_string()],
            )
            .unwrap();
        }
    }
    conn.execute_batch("BEGIN").unwrap();
    let before = conn.total_changes();
    let reader = RetryReader::new(&conn, "p", &disk);
    is_corrupt(reader.read_retry(task), label);
    is_corrupt(reader.check_named_complete(), label);
    if case <= 4 {
        assert!(
            reader.named_objects_page(None, 10).unwrap().is_empty(),
            "case {case}"
        );
    }
    assert_eq!(reader.read_due_retries(1, 1).unwrap().len(), 1);
    assert_eq!(reader.read_retries(None, 1).unwrap().rows.len(), 1);
    RetryReader::new(&conn, "q", &disk)
        .check_named_complete()
        .unwrap();
    // No marking/deletion occurs in the check or enumeration primitives.
    assert_eq!(conn.total_changes(), before, "case {case}");
    assert_eq!(disk.get(&protected).unwrap(), vec![b'a'; 65_537]);
    assert_eq!(
        conn.query_row("SELECT count(*) FROM retry_queue", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
    conn.execute_batch("COMMIT").unwrap();
    let tx = conn.unchecked_transaction().unwrap();
    let who = caller("p");
    let mut retries = Retries::new(&tx, &who, &disk);
    if case.is_multiple_of(2) || case == 6 {
        assert!(retries.delete_retry(task).unwrap());
    } else {
        retries
            .put_retry(&retry(task, 1, 1, "repaired"), 0)
            .unwrap();
    }
    tx.commit().unwrap();
    RetryReader::new(&conn, "p", &disk)
        .check_named_complete()
        .unwrap();
    eprintln!("F11 case {case}: {label}, isolated and repaired");
}

#[test]
fn f11_null_holds_only_its_project_until_repaired() {
    f11_case(0, "missing diagnostic");
}

#[test]
fn f11_syntax_holds_only_its_project_until_repaired() {
    f11_case(1, "document syntax");
}

#[test]
fn f11_wrong_count_holds_only_its_project_until_repaired() {
    f11_case(2, "document members");
}

#[test]
fn f11_duplicate_manifest_holds_only_its_project_until_repaired() {
    f11_case(3, "document members");
}

#[test]
fn f11_oversize_holds_only_its_project_until_repaired() {
    f11_case(4, "document size");
}

#[test]
fn f11_attempt_holds_only_its_project_until_repaired() {
    f11_case(5, "attempt");
}

#[test]
fn f11_empty_task_holds_only_its_project_until_repaired() {
    f11_case(6, "task id");
}

#[test]
fn f11_last_missing_holds_only_its_project_until_repaired() {
    f11_case(7, "chunk count");
}

#[test]
fn f11_registration_holds_only_its_project_until_repaired() {
    f11_case(8, "blob registration");
}

#[test]
fn complete_check_and_name_enumeration_share_the_pinned_snapshot() {
    let (_tmp, data) = test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut writer = crate::sqlite::open_connection(
        &data,
        crate::sqlite::ConnectionRole::Writer,
        crate::sqlite::Synchronous::Normal,
    )
    .unwrap();
    migrations::migrate(&data, &mut writer).unwrap();
    let who = caller("p");
    let tx = writer.unchecked_transaction().unwrap();
    Retries::new(&tx, &who, &disk)
        .put_retry(&retry("t", 1, 1, &"a".repeat(70_000)), 0)
        .unwrap();
    tx.commit().unwrap();
    let read = crate::sqlite::open_connection(
        &data,
        crate::sqlite::ConnectionRole::Reader,
        crate::sqlite::Synchronous::Normal,
    )
    .unwrap();
    read.execute_batch("BEGIN").unwrap();
    let reader = RetryReader::new(&read, "p", &disk);
    reader.check_named_complete().unwrap();
    writer
        .execute(
            "UPDATE retry_queue SET error='damaged' WHERE project_id='p'",
            [],
        )
        .unwrap();
    assert_eq!(reader.named_objects_page(None, 1).unwrap().len(), 1);
    reader.check_named_complete().unwrap();
    read.execute_batch("COMMIT").unwrap();
    is_corrupt(
        RetryReader::new(&read, "p", &disk).check_named_complete(),
        "document syntax",
    );
}

#[test]
fn frozen_inline_acceptance_and_real_object_manifests_round_trip_after_migration() {
    let (_tmp, data) = test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = crate::sqlite::open_connection(
        &data,
        crate::sqlite::ConnectionRole::Writer,
        crate::sqlite::Synchronous::Normal,
    )
    .unwrap();
    migrations::apply_migrations(&data, &mut conn, &six(), space()).unwrap();
    let fixtures = [
        (
            "inline",
            include_str!("../../migrations/retry_occurrences/fixtures/g1-inline.json"),
        ),
        (
            "g0",
            include_str!("../../migrations/retry_occurrences/fixtures/g0.json"),
        ),
        (
            "abz",
            include_str!("../../migrations/retry_occurrences/fixtures/g1-abz.json"),
        ),
        (
            "abaz",
            include_str!("../../migrations/retry_occurrences/fixtures/g1-abaz.json"),
        ),
        (
            "c3",
            include_str!("../../migrations/retry_occurrences/fixtures/c3-null-inline.json"),
        ),
        (
            "c1",
            include_str!("../../migrations/retry_occurrences/fixtures/c1-null-blob.json"),
        ),
        (
            "c2",
            include_str!("../../migrations/retry_occurrences/fixtures/c2-escaped.json"),
        ),
        (
            "space",
            " \n { \"v\" : 1 , \"inline\" : \"a\" , \"blob\" : null } \t",
        ),
    ];
    for project in ["p", "q"] {
        for (task, document) in fixtures {
            conn.execute(
                "INSERT INTO retry_queue VALUES(?1,?2,1,1,?3)",
                params![project, task, document],
            )
            .unwrap();
        }
        for bytes in [
            vec![b'a'; 65_537],
            vec![b'a'; crate::blob::MAX_BLOB_BYTES as usize],
            vec![b'b'; crate::blob::MAX_BLOB_BYTES as usize],
            vec![b'z'; 10],
        ] {
            let hash = disk.put(&bytes).unwrap();
            conn.execute(
                "INSERT INTO blobs VALUES(?1,?2,?3,'disk',0,NULL)",
                params![project, hash.to_string(), bytes.len() as i64],
            )
            .unwrap();
        }
    }
    conn.execute(
        "INSERT INTO retry_queue VALUES('r','missing',1,1,?1)",
        [include_str!(
            "../../migrations/retry_occurrences/fixtures/g0.json"
        )],
    )
    .unwrap();
    migrations::migrate(&data, &mut conn).unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM blobs WHERE project_id='r'", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    is_corrupt(
        RetryReader::new(&conn, "r", &disk).read_retry("missing"),
        "blob registration",
    );
    is_corrupt(
        RetryReader::new(&conn, "r", &disk).check_named_complete(),
        "blob registration",
    );
    for project in ["p", "q"] {
        let reader = RetryReader::new(&conn, project, &disk);
        reader.check_named_complete().unwrap();
        for (task, document) in fixtures {
            let expected = match task {
                "inline" => "synthetic inline\n\0€".into(),
                "g0" | "c3" => "a".repeat(65_537),
                "abz" => format!(
                    "{}{}{}",
                    "a".repeat(crate::blob::MAX_BLOB_BYTES as usize),
                    "b".repeat(crate::blob::MAX_BLOB_BYTES as usize),
                    "z".repeat(10)
                ),
                "abaz" => format!(
                    "{}{}{}{}",
                    "a".repeat(crate::blob::MAX_BLOB_BYTES as usize),
                    "b".repeat(crate::blob::MAX_BLOB_BYTES as usize),
                    "a".repeat(crate::blob::MAX_BLOB_BYTES as usize),
                    "z".repeat(10)
                ),
                _ => "a".into(),
            };
            assert_eq!(reader.read_retry(task).unwrap().unwrap().error, expected);
            if task.starts_with('c') && task != "c3" || task == "space" || task == "inline" {
                assert_eq!(
                    conn.query_row(
                        "SELECT error FROM retry_queue WHERE project_id=?1 AND task_id=?2",
                        params![project, task],
                        |r| r.get::<_, String>(0)
                    )
                    .unwrap(),
                    document
                );
            }
        }
        // Every whole-value selection and the bounded stream must agree, too.
        let due = reader.read_due_retries(1, 10).unwrap();
        let page = reader.read_retries(None, 10).unwrap();
        assert_eq!(due, page.rows);
        let expected: Vec<u8> = due.iter().flat_map(|r| r.error.bytes()).collect();
        let mut sink = Sink {
            expected: Some(expected),
            ..Sink::default()
        };
        let bounded = bounded_retry_page_split(
            &conn,
            project,
            &disk,
            None,
            10,
            &RetryStreamAdmission::new(128_000),
            &mut sink,
            &CancellationToken::new(),
            crate::blob::MAX_BLOB_BYTES,
        )
        .unwrap();
        assert_eq!(bounded.rows, due.len());
        assert_eq!(sink.seen, due.iter().map(|r| r.error.len()).sum::<usize>());
    }
    conn.execute("DELETE FROM blobs WHERE project_id='p'", [])
        .unwrap();
    is_corrupt(
        RetryReader::new(&conn, "p", &disk).read_retry("g0"),
        "blob registration",
    );
    is_corrupt(
        RetryReader::new(&conn, "p", &disk).check_named_complete(),
        "blob registration",
    );
    assert!(RetryReader::new(&conn, "q", &disk).read_retry("g0").is_ok());
}

#[test]
fn replacements_and_deletion_remove_only_this_projects_occurrences() {
    let mut rig = rig();
    let value = retry("t", 1, 1, &"a".repeat(65_537));
    for project in ["p", "q"] {
        let who = caller(project);
        let tx = rig.conn.transaction().unwrap();
        Retries::new(&tx, &who, &rig.blobs)
            .with_split(32768)
            .put_retry(&value, 0)
            .unwrap();
        tx.commit().unwrap();
    }
    assert_eq!(
        rig.reader("p")
            .with_split(32768)
            .named_objects()
            .unwrap()
            .len(),
        3
    );
    rig.put("p", &retry("t", 2, 2, &"b".repeat(70_000)));
    assert_eq!(rig.reader("p").named_objects().unwrap().len(), 1);
    assert_eq!(
        rig.reader("q")
            .with_split(32768)
            .named_objects()
            .unwrap()
            .len(),
        3
    );
    rig.put("p", &retry("t", 3, 3, "inline"));
    assert!(rig.reader("p").named_objects().unwrap().is_empty());
    assert!(rig.registrations("p").len() > 1);
    rig.put("p", &value);
    assert!(rig.commit("p", |r| r.delete_retry("t").unwrap()));
    rig.reader("p").check_named_complete().unwrap();
    assert!(
        rig.reader("p")
            .named_objects_page(None, 10)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        rig.reader("q")
            .with_split(32768)
            .named_objects()
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn sqlite_cursor_interrupt_is_latched_as_native_sql_after_pull_verification() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Interrupt {
        flag: Arc<AtomicBool>,
        on_begin: bool,
    }
    impl RetryTextSink for Interrupt {
        fn begin(
            &mut self,
            _: RetryTextRow<'_>,
            _: &RetryStreamAdmission,
        ) -> Result<(), RetryStreamError> {
            if self.on_begin {
                self.flag.store(true, Ordering::SeqCst);
            }
            Ok(())
        }
        fn write(&mut self, _: &[u8], _: &RetryStreamAdmission) -> Result<(), RetryStreamError> {
            self.flag.store(true, Ordering::SeqCst);
            Ok(())
        }
    }
    for on_begin in [true, false] {
        let mut rig = rig();
        let who = caller("p");
        let tx = rig.conn.transaction().unwrap();
        Retries::new(&tx, &who, &rig.blobs)
            .with_split(32768)
            .put_retry(&retry("t", 1, 1, &"a".repeat(65_537)), 0)
            .unwrap();
        tx.commit().unwrap();
        let flag = Arc::new(AtomicBool::new(false));
        let observed = flag.clone();
        rig.conn
            .progress_handler(1, Some(move || observed.load(Ordering::SeqCst)))
            .unwrap();
        let result = bounded_retry_page_split(
            &rig.conn,
            "p",
            &rig.blobs,
            None,
            1,
            &RetryStreamAdmission::new(80_000),
            &mut Interrupt { flag, on_begin },
            &CancellationToken::new(),
            32768,
        );
        rig.conn.progress_handler(0, None::<fn() -> bool>).unwrap();
        match result {
            Err(BoundedRetryError::Sql(SqliteError::Sql(rusqlite::Error::SqliteFailure(
                error,
                _,
            )))) => assert_eq!(error.code, rusqlite::ErrorCode::OperationInterrupted),
            _ => panic!("native SQLite interrupt was lost"),
        }
        assert!(rig.reader("p").with_split(32768).read_retry("t").is_ok());
    }
}

#[test]
fn changed_header_count_precedes_tail_size_damage_on_every_read() {
    let mut rig = rig();
    rig.put("p", &retry("t", 1, 1, &"a".repeat(70_000)));
    let mut header: serde_json::Value = serde_json::from_str(&rig.stored("p", "t")).unwrap();
    header["refs"]["bytes"] = (crate::blob::MAX_BLOB_BYTES + 1).into();
    rig.set_stored("p", "t", &header.to_string());
    let reader = rig.reader("p");
    is_corrupt(reader.read_retry("t"), "chunk count");
    is_corrupt(reader.read_due_retries(1, 1), "chunk count");
    is_corrupt(reader.read_retries(None, 1), "chunk count");
    is_corrupt(reader.check_named_complete(), "chunk count");
    match bounded_retry_page_split(
        &rig.conn,
        "p",
        &rig.blobs,
        None,
        1,
        &RetryStreamAdmission::new(80_000),
        &mut Sink::default(),
        &CancellationToken::new(),
        crate::blob::MAX_BLOB_BYTES,
    ) {
        Err(BoundedRetryError::Sql(SqliteError::RetryMessageCorrupt(label))) => {
            assert_eq!(label, "chunk count")
        }
        _ => panic!("changed count must win over tail size"),
    }
}

#[test]
fn bounded_metadata_damage_is_public_corrupt_before_any_callback() {
    for sql in [
        "UPDATE blobs SET size=size+1",
        "DELETE FROM blobs",
        "DELETE FROM retry_blob_refs",
        "INSERT INTO retry_blob_refs SELECT project_id,task_id,1,sha256,size FROM retry_blob_refs",
    ] {
        let mut rig = rig();
        rig.put("p", &retry("t", 1, 1, &"a".repeat(70_000)));
        rig.conn.execute(sql, []).unwrap();
        let mut sink = Sink::default();
        let result = super::super::retries::bounded_retry_page(
            &rig.conn,
            "p",
            &rig.blobs,
            None,
            1,
            &RetryStreamAdmission::new(80_000),
            &mut sink,
            &CancellationToken::new(),
        );
        assert!(
            matches!(
                result,
                Err(BoundedRetryError::Public(RetryStreamError::Corrupt))
            ),
            "{sql}: {result:?}"
        );
        assert_eq!((sink.declared, sink.seen, sink.writes), (0, 0, 0));
    }
}
