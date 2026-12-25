//! What the bounded array reads, by the file accesses of the disk adapter and
//! the inline payloads the reader reports.

use super::super::BLOB_TAG;
use super::*;
use crate::data_dir::DataDir;
use crate::sqlite::{ConnectionRole, Synchronous, migrations::migrate, open_connection};
use orch_domain::{RunEvent, RunEventType};
use rusqlite::{StatementStatus, limits::Limit, params};

/// More than any fixture of this file needs.
const AMPLE: usize = 8 * 1024 * 1024;

fn rig() -> (tempfile::TempDir, DataDir, DiskBlobStore) {
    let (temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    migrate(&data, &mut writer).unwrap();
    drop(writer);
    (temp, data, disk)
}

fn payload(text: &str) -> String {
    serde_json::to_string(&RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: RunEventType::AgentOutput,
        data: serde_json::json!({"text": text}),
    })
    .unwrap()
}

/// The result for these encoded events.
fn joined<S: AsRef<str>>(payloads: &[S]) -> Vec<u8> {
    let events: Vec<_> = payloads.iter().map(AsRef::as_ref).collect();
    format!("[{}]", events.join(",")).into_bytes()
}

fn insert(conn: &Connection, project: &str, run: &str, seq: i64, kind: &str, stored: &str) {
    conn.execute(
        "INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES (?1,?2,?3,0,?4,?5)",
        params![project, run, seq, kind, stored],
    )
    .unwrap();
}

fn add(conn: &Connection, seq: i64, stored: &str) {
    insert(conn, "p", "run", seq, "agent_output", stored);
}

fn register(conn: &Connection, project: &str, hash: &BlobHash, size: i64, location: &str) {
    conn.execute(
        "INSERT INTO blobs(project_id,sha256,size,storage_location,created_at)
         VALUES (?1,?2,?3,?4,0)",
        params![project, hash.to_string(), size, location],
    )
    .unwrap();
}

fn marker(hash: &BlobHash) -> String {
    serde_json::to_string(&[BLOB_TAG, &hash.to_string()]).unwrap()
}

/// Store `bytes` as an object of project `p` and give the reference to it.
fn object(conn: &Connection, disk: &DiskBlobStore, bytes: &[u8]) -> (String, BlobHash) {
    let hash = disk.put(bytes).unwrap();
    register(conn, "p", &hash, bytes.len() as i64, "disk");
    (marker(&hash), hash)
}

fn path(temp: &tempfile::TempDir, hash: &BlobHash) -> std::path::PathBuf {
    let hex = hash.to_string();
    temp.path()
        .join("data/blobs/sha256")
        .join(&hex[0..2])
        .join(&hex[2..4])
        .join(hex)
}

#[derive(Default)]
struct Seen<'a> {
    admitted: usize,
    inline: Vec<u64>,
    checks: usize,
    /// The number of the first check that answers no.
    stop_at: Option<usize>,
    on_admitted: Option<Box<dyn FnOnce() + 'a>>,
}

impl Watch for Seen<'_> {
    fn keep_going(&mut self) -> bool {
        self.checks += 1;
        self.stop_at.is_none_or(|at| self.checks < at)
    }

    fn admitted(&mut self) {
        self.admitted += 1;
        if let Some(act) = self.on_admitted.take() {
            act();
        }
    }

    fn inline(&mut self, seq: u64) {
        self.inline.push(seq);
    }
}

struct Run<'a> {
    result: Result<Array>,
    seen: Seen<'a>,
    /// Each file access, with the bytes a read got.
    files: Vec<(&'static str, usize)>,
}

impl Run<'_> {
    fn opened(&self) -> usize {
        self.files.iter().filter(|(op, _)| *op == "open").count()
    }

    fn bytes_read(&self) -> usize {
        self.files.iter().map(|(_, got)| got).sum()
    }

    /// The array, byte for byte. Not `assert_eq!`: a failure would print both.
    fn assert_json(&self, expected: &[u8], name: &str) {
        match &self.result {
            Ok(Array::Json(json)) => assert!(json == expected, "{name}: another array"),
            other => panic!("{name}: {:?}", other.as_ref().map(|_| "refused")),
        }
    }

    fn assert_refused_unread(&self, name: &str) {
        assert!(
            matches!(self.result, Ok(Array::StoredOverBound)),
            "{name}: not refused by the stored bound"
        );
        assert_eq!(self.seen.admitted, 0, "{name}");
        assert!(self.seen.inline.is_empty(), "{name}");
        assert!(self.files.is_empty(), "{name}");
    }
}

fn go_with<'a>(
    conn: &Connection,
    disk: &DiskBlobStore,
    run: &str,
    last: Option<u32>,
    max: usize,
    mut seen: Seen<'a>,
) -> Run<'a> {
    disk.take_accesses();
    let result = read(conn, "p", run, last, max, disk, &mut seen);
    Run {
        result,
        seen,
        files: disk
            .take_accesses()
            .iter()
            .map(|access| (access.op, access.got))
            .collect(),
    }
}

fn go(conn: &Connection, disk: &DiskBlobStore, last: Option<u32>, max: usize) -> Run<'static> {
    go_with(conn, disk, "run", last, max, Seen::default())
}

#[test]
fn both_bounds_are_inclusive_and_count_brackets_commas_and_repeated_objects() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let first = payload("é🙂 \n\u{1}\"\\");
    let stored = payload("an object, é");
    let last = payload("last");
    let (reference, _) = object(&conn, &disk, stored.as_bytes());
    add(&conn, 1, &first);
    add(&conn, 3, &reference);
    add(&conn, 4, &reference);
    add(&conn, 9, &last);
    let all = [&first, &stored, &stored, &last];

    for (count, from, opened) in [
        (None, 0, 2),
        (Some(4), 0, 2),
        (Some(5), 0, 2),
        (Some(u32::MAX), 0, 2),
        (Some(2), 2, 1),
    ] {
        let name = format!("{count:?}");
        let expected = joined(&all[from..]);
        for max in [expected.len(), expected.len() + 1] {
            let run = go(&conn, &disk, count, max);
            run.assert_json(&expected, &name);
            assert_eq!(run.opened(), opened, "{name}");
        }
        go(&conn, &disk, count, expected.len() - 1).assert_refused_unread(&name);
        // The events alone fit: only the brackets and commas do not.
        let events = all[from..].iter().map(|event| event.len()).sum();
        go(&conn, &disk, count, events).assert_refused_unread(&name);
    }
}

#[test]
fn an_oversize_selection_opens_no_file_and_reads_no_whole_payload() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let event = payload(&"x".repeat(500));
    let (reference, _) = object(&conn, &disk, event.as_bytes());
    for seq in 1..=200 {
        add(&conn, seq, if seq % 2 == 0 { &reference } else { &event });
    }
    let budget = 17 * event.len();
    for count in [None, Some(200), Some(1_000)] {
        let run = go(&conn, &disk, count, budget);
        run.assert_refused_unread(&format!("{count:?}"));
        // The row that passes the bound is the last one looked at. A tail is
        // asked once more, before it looks for its first row.
        assert_eq!(
            run.seen.checks,
            17 + usize::from(count.is_some()),
            "{count:?}"
        );
    }
    // The same rows within the bound: the counters do see what is read.
    let run = go(&conn, &disk, Some(200), AMPLE);
    assert_eq!(run.seen.admitted, 1);
    assert_eq!(run.seen.inline.len(), 100);
    assert_eq!(run.opened(), 100);
    assert_eq!(run.bytes_read(), 100 * event.len());
}

#[test]
fn measuring_returns_no_payload_wider_than_a_reference() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let (reference, _) = object(&conn, &disk, payload("object").as_bytes());
    let wide = payload(&"x".repeat(70_000));
    add(&conn, 1, &reference);
    add(&conn, 2, &wide);
    add(&conn, 3, &payload("y"));
    let mut measure = conn.prepare(MEASURE).unwrap();
    // Each row's stored size, and the size of what came out of its payload.
    let projected: Vec<(usize, Option<usize>)> = measure
        .query_map(
            params!["p", "run", 0, TYPE_BYTES, REFERENCE_BYTES as i64],
            |row| {
                let out: Option<String> = row.get(3)?;
                Ok((row.get::<_, i64>(2)? as usize, out.map(|out| out.len())))
            },
        )
        .unwrap()
        .map(std::result::Result::unwrap)
        .collect();
    assert_eq!(
        projected,
        [
            (REFERENCE_BYTES, Some(reference.len())),
            (wide.len(), None),
            (payload("y").len(), None),
        ]
    );
}

/// 1,002 rows of run `run` at numbers 3, 13, 23 and so on, and rows that a
/// selection must not see: another project's and another run's.
fn long_run(data: &DataDir) -> Vec<String> {
    let mut conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let tx = conn.transaction().unwrap();
    let rows: Vec<_> = (0..1_002).map(|n| payload(&format!("row {n}"))).collect();
    for (n, row) in (0..).zip(&rows) {
        add(&tx, 10 * n + 3, row);
    }
    insert(
        &tx,
        "other",
        "run",
        5_000_000,
        "agent_output",
        &payload("no"),
    );
    insert(
        &tx,
        "p",
        "another",
        9_000_000,
        "agent_output",
        &payload("no"),
    );
    tx.commit().unwrap();
    rows
}

#[test]
fn a_tail_is_the_last_rows_by_sequence() {
    let (_temp, data, disk) = rig();
    let rows = long_run(&data);
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    for (count, expected) in [
        (None, 1_002),
        (Some(1), 1),
        (Some(999), 999),
        (Some(1_000), 1_000),
        (Some(1_001), 1_001),
        (Some(1_002), 1_002),
        (Some(1_003), 1_002),
        (Some(u32::MAX), 1_002),
    ] {
        let run = go(&conn, &disk, count, AMPLE);
        run.assert_json(&joined(&rows[1_002 - expected..]), &format!("{count:?}"));
        assert_eq!(run.seen.inline.len(), expected, "{count:?}");
    }
    // Nothing is selected, so nothing is read.
    let run = go(&conn, &disk, Some(0), AMPLE);
    run.assert_json(b"[]", "a tail of none");
    assert_eq!((run.seen.checks, run.seen.inline.len()), (0, 0));
}

#[test]
fn the_selection_walks_the_key_without_a_sort_or_the_older_rows() {
    let (_temp, data, _disk) = rig();
    long_run(&data);
    let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let plan = |sql: &str, bound: &[i64]| -> String {
        let mut select = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let mut values: Vec<&dyn rusqlite::ToSql> = vec![&"p", &"run"];
        values.extend(bound.iter().map(|value| value as &dyn rusqlite::ToSql));
        select
            .query_map(&values[..], |row| row.get::<_, String>(3))
            .unwrap()
            .map(|detail| detail.unwrap())
            .collect()
    };
    for (sql, bound) in [
        (TAIL_FLOOR, &[0_i64][..]),
        (MEASURE, &[0, TYPE_BYTES, REFERENCE_BYTES as i64]),
        (HYDRATE, &[0]),
    ] {
        let detail = plan(sql, bound);
        assert!(detail.contains("USING PRIMARY KEY"), "{detail}");
        assert!(!detail.contains("TEMP B-TREE"), "{detail}");
    }
    let steps = |offset: i64| {
        let mut select = conn.prepare(TAIL_FLOOR).unwrap();
        let _: i64 = select
            .query_row(params!["p", "run", offset], |row| row.get(0))
            .unwrap();
        select.get_status(StatementStatus::VmStep)
    };
    assert!(steps(0) < 50, "{}", steps(0));
    assert!(steps(1_001) > 1_000, "{}", steps(1_001));
}

#[test]
fn damage_in_an_excluded_row_is_never_touched() {
    let (temp, data, disk) = rig();
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let tx = conn.transaction().unwrap();
    let (missing, gone) = object(&tx, &disk, payload("gone").as_bytes());
    let (damaged, changed) = object(&tx, &disk, payload("good").as_bytes());
    std::fs::remove_file(path(&temp, &gone)).unwrap();
    std::fs::write(path(&temp, &changed), payload("evil")).unwrap();
    let malformed = "x".repeat(70_000);
    add(&tx, 1, &missing);
    add(&tx, 2, &damaged);
    add(&tx, 3, &malformed);
    let rows: Vec<_> = (4..=1_004).map(|seq| payload(&format!("{seq}"))).collect();
    for (seq, row) in (4..).zip(&rows) {
        add(&tx, seq, row);
    }
    tx.commit().unwrap();

    for count in [1_000, 1_001] {
        let run = go(&conn, &disk, Some(count), AMPLE);
        let from = 1_001 - count as usize;
        run.assert_json(&joined(&rows[from..]), &format!("{count}"));
        assert_eq!(run.files, []);
        assert_eq!(run.seen.inline.first(), Some(&(4 + from as u64)));
        assert_eq!(run.seen.inline.len(), count as usize);
    }
    // Once selected and within the bound, each damaged row fails the read.
    for (count, expected) in [
        (Some(1_002), "invalid inline event payload"),
        (Some(1_003), "does not hash to its name"),
        (None, "no blob"),
    ] {
        let error = go(&conn, &disk, count, AMPLE).result.unwrap_err();
        assert!(error.to_string().contains(expected), "{count:?}: {error}");
    }
    // Over the bound, the refusal comes before the damage could be seen.
    for count in [Some(1_002), Some(1_004), None] {
        go(&conn, &disk, count, 70_000).assert_refused_unread(&format!("{count:?}"));
    }
}

/// Puts one damaged row at sequence 2.
type Damage = fn(&tempfile::TempDir, &Connection, &DiskBlobStore);

fn good_object(conn: &Connection, disk: &DiskBlobStore) -> (String, BlobHash) {
    object(conn, disk, payload("object").as_bytes())
}

/// An object whose registration says `change` bytes more than it holds.
fn misregistered(conn: &Connection, disk: &DiskBlobStore, change: i64) {
    let (reference, hash) = good_object(conn, disk);
    conn.execute(
        "UPDATE blobs SET size = size + ?1 WHERE sha256 = ?2",
        params![change, hash.to_string()],
    )
    .unwrap();
    add(conn, 2, &reference);
}

fn registered_as(conn: &Connection, project: &str, size: i64, location: &str) {
    let hash = BlobHash::of(b"never stored");
    register(conn, project, &hash, size, location);
    add(conn, 2, &marker(&hash));
}

fn stored_object(conn: &Connection, disk: &DiskBlobStore, bytes: &[u8]) {
    add(conn, 2, &object(conn, disk, bytes).0);
}

#[test]
fn damage_in_a_selected_row_fails_the_whole_read() {
    let cases: [(&str, &str, bool, Damage); 22] = [
        ("unknown type", "unknown type column", false, |_, c, _| {
            insert(c, "p", "run", 2, "unknown", &payload("row"));
        }),
        ("huge type", "unknown type column", false, |_, c, _| {
            insert(c, "p", "run", 2, &"x".repeat(100_000), &payload("row"));
        }),
        (
            "another tag",
            "invalid event blob reference",
            false,
            |_, c, d| {
                add(c, 2, &good_object(c, d).0.replace(".v1", ".v9"));
            },
        ),
        ("not a hash", "not a blob hash", false, |_, c, d| {
            let (reference, hash) = good_object(c, d);
            add(c, 2, &reference.replace(&hash.to_string(), &"z".repeat(64)));
        }),
        (
            "padded array",
            "invalid inline event payload",
            false,
            |_, c, d| {
                add(c, 2, &good_object(c, d).0.replacen('[', "[ ", 1));
            },
        ),
        (
            "another project's",
            "metadata is missing",
            false,
            |_, c, _| {
                registered_as(c, "other", 12, "disk");
            },
        ),
        ("negative size", "metadata is invalid", false, |_, c, _| {
            registered_as(c, "p", -1, "disk");
        }),
        (
            "unknown location",
            "metadata is invalid",
            false,
            |_, c, _| {
                registered_as(c, "p", 12, "elsewhere");
            },
        ),
        (
            "another word of four bytes",
            "metadata is invalid",
            false,
            |_, c, _| {
                registered_as(c, "p", 12, "tape");
            },
        ),
        (
            "over the object limit",
            "metadata is invalid",
            false,
            |_, c, _| {
                registered_as(c, "p", MAX_BLOB_BYTES as i64 + 1, "disk");
            },
        ),
        (
            "longer than the file",
            "disagrees with metadata",
            true,
            |_, c, d| {
                misregistered(c, d, 1);
            },
        ),
        (
            "shorter than the file",
            "disagrees with metadata",
            true,
            |_, c, d| {
                misregistered(c, d, -1);
            },
        ),
        ("missing file", "no blob", true, |t, c, d| {
            let (reference, hash) = good_object(c, d);
            std::fs::remove_file(path(t, &hash)).unwrap();
            add(c, 2, &reference);
        }),
        (
            "other bytes",
            "does not hash to its name",
            true,
            |t, c, d| {
                let (reference, hash) = good_object(c, d);
                std::fs::write(path(t, &hash), payload("tcejbo")).unwrap();
                add(c, 2, &reference);
            },
        ),
        ("object not UTF-8", "not UTF-8", true, |_, c, d| {
            stored_object(c, d, &[0xff, 0xfe]);
        }),
        (
            "object not JSON",
            "payload is not an event",
            true,
            |_, c, d| {
                stored_object(c, d, b"{broken");
            },
        ),
        (
            "object of another type",
            "disagrees with its payload",
            true,
            |_, c, d| {
                let done = payload("row").replace("agent_output", "done");
                stored_object(c, d, done.as_bytes());
            },
        ),
        (
            "an event as an array",
            "invalid inline",
            false,
            |_, c, _| {
                add(c, 2, r#"["2026-01-01T00:00:00Z","agent_output",null]"#);
            },
        ),
        ("not JSON", "payload is not an event", false, |_, c, _| {
            add(c, 2, "{broken");
        }),
        (
            "another type",
            "disagrees with its payload",
            false,
            |_, c, _| {
                add(c, 2, &payload("row").replace("agent_output", "done"));
            },
        ),
        ("sequence zero", "sequence is zero", false, |_, c, _| {
            add(c, 0, &payload("row"));
        }),
        ("not UTF-8", "Utf8", false, |_, c, _| {
            c.execute(
                "INSERT INTO run_events(project_id,run_id,seq,at,type,payload)
                 VALUES ('p','run',2,0,'agent_output',CAST(x'7BFF7D' AS TEXT))",
                [],
            )
            .unwrap();
        }),
    ];
    for (name, expected, reaches_a_file, damage) in cases {
        let (temp, data, disk) = rig();
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        // A sound row on each side, so that a shortened result would show.
        add(&conn, 1, &payload("before"));
        damage(&temp, &conn, &disk);
        add(&conn, 3, &payload("after"));
        // The last two rows, or three where the damaged one sorts first.
        let tail = if name == "sequence zero" { 3 } else { 2 };
        for count in [None, Some(tail)] {
            let run = go(&conn, &disk, count, 2 * MAX_BLOB_BYTES as usize);
            let error = match &run.result {
                Err(error) => format!("{error} {error:?}"),
                Ok(_) => panic!("{name}: the damage passed"),
            };
            assert!(error.contains(expected), "{name}: {error}");
            assert_eq!(run.opened(), usize::from(reaches_a_file), "{name}");
            let extent = payload("object").len();
            assert!(run.bytes_read() <= extent + 1, "{name}");
        }
    }
}

#[test]
fn a_tag_inside_an_object_opens_nothing() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let (reference, _) = object(&conn, &disk, payload("never").as_bytes());
    let holding = payload(&reference);
    // An object exactly as wide as a reference is still an object.
    let narrow = r#"{"timestamp":"","type":"done","data":""}"#;
    let narrow = narrow.replace(
        r#""timestamp":"""#,
        &format!(
            r#""timestamp":"{}""#,
            "t".repeat(REFERENCE_BYTES - narrow.len())
        ),
    );
    assert_eq!(narrow.len(), REFERENCE_BYTES);
    add(&conn, 1, &holding);
    insert(&conn, "p", "run", 2, "done", &narrow);
    let run = go(&conn, &disk, None, AMPLE);
    run.assert_json(&joined(&[&holding, &narrow]), "objects");
    assert_eq!(run.files, []);
    assert_eq!(run.seen.inline, [1, 2]);
}

#[test]
fn sparse_numbers_stay_in_order_and_a_run_without_events_is_empty() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let rows = ["1", "5", "almost", "max"].map(payload);
    for (seq, row) in [1, 5, i64::MAX - 1, i64::MAX].into_iter().zip(&rows) {
        add(&conn, seq, row);
    }
    for run in ["run", "pruned"] {
        conn.execute(
            "INSERT INTO run_event_gaps(project_id,run_id,after_seq,dropped) VALUES ('p',?1,1,3)",
            params![run],
        )
        .unwrap();
    }
    go(&conn, &disk, None, AMPLE).assert_json(&joined(&rows), "all");
    go(&conn, &disk, Some(2), AMPLE).assert_json(&joined(&rows[2..]), "two");
    for run in ["pruned", "missing"] {
        for count in [None, Some(7)] {
            go_with(&conn, &disk, run, count, AMPLE, Seen::default()).assert_json(b"[]", run);
        }
    }
}

/// Stores `rows` from sequence 2 on, twice: as a run to read whole, and behind
/// one older row as a run whose tail they are.
fn both_selections(conn: &Connection, case: &str, rows: &[&str]) -> [(String, Option<u32>); 2] {
    let (whole, tail) = (case.to_owned(), format!("{case}, tail"));
    insert(conn, "p", &tail, 1, "agent_output", &payload("older"));
    for (seq, row) in (2..).zip(rows) {
        insert(conn, "p", &whole, seq, "agent_output", row);
        insert(conn, "p", &tail, seq, "agent_output", row);
    }
    [(whole, None), (tail, Some(rows.len() as u32))]
}

fn encoded(stored: &str) -> String {
    serde_json::to_string(&serde_json::from_str::<RunEvent>(stored).unwrap()).unwrap()
}

/// A row that is sent 200 bytes longer than it is stored: encoding spells out
/// each of its numbers.
fn expanding() -> String {
    let numbers = vec!["1e2"; 100].join(",");
    format!(r#"{{"timestamp":"2026-01-01T00:00:00Z","type":"agent_output","data":[{numbers}]}}"#)
}

#[test]
fn a_row_is_admitted_as_stored_and_sent_as_encoded() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let at = |(run, count): &(String, Option<u32>), max| {
        go_with(&conn, &disk, run, *count, max, Seen::default())
    };

    // Padding that encoding drops is still charged at admission.
    let canonical = payload("padded");
    let padded = format!("{{   {}", &canonical[1..]);
    assert_eq!(encoded(&padded), canonical);
    for read in both_selections(&conn, "padded", &[&padded]) {
        at(&read, canonical.len() + 2).assert_refused_unread(&read.0);
        at(&read, padded.len() + 2).assert_json(&joined(&[&canonical]), &read.0);
    }

    // Numbers that encoding spells out are admitted and then refused.
    let short = expanding();
    let long = encoded(&short);
    let (reference, _) = object(&conn, &disk, payload("after").as_bytes());
    let whole = joined(&[long.clone(), payload("after")]);
    for read in both_selections(&conn, "expands", &[&short, &reference]) {
        at(&read, whole.len()).assert_json(&whole, &read.0);
        let run = at(&read, whole.len() - 1);
        assert!(
            matches!(run.result, Ok(Array::EncodedOverBound)),
            "{}",
            read.0
        );
    }

    // A historical inline row above today's spill size is read whole.
    let historical = payload(&"é".repeat(40_000));
    for read in both_selections(&conn, "historical", &[&historical]) {
        at(&read, historical.len() + 2).assert_json(&joined(&[&historical]), &read.0);
        at(&read, historical.len() + 1).assert_refused_unread(&read.0);
    }
}

#[test]
fn a_comma_that_cannot_fit_stops_before_the_next_row() {
    let (temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let short = expanding();
    let long = encoded(&short);
    let (intact, _) = object(&conn, &disk, payload("intact").as_bytes());
    let (missing, gone) = object(&conn, &disk, payload("gone").as_bytes());
    std::fs::remove_file(path(&temp, &gone)).unwrap();
    let inline = payload("inline");
    // The first row as an array, to the byte. Both rows are admitted as stored.
    let full = long.len() + 2;
    assert!(short.len() + inline.len() + 3 <= full);

    // The row alone fits: a last row needs no comma.
    for read in both_selections(&conn, "alone", &[&short]) {
        let run = go_with(&conn, &disk, &read.0, read.1, full, Seen::default());
        run.assert_json(&joined(&[&long]), &read.0);
    }
    for (case, next) in [
        ("intact", &intact),
        ("missing", &missing),
        ("inline", &inline),
    ] {
        for read in both_selections(&conn, case, &[&short, next]) {
            let run = go_with(&conn, &disk, &read.0, read.1, full, Seen::default());
            assert!(
                matches!(run.result, Ok(Array::EncodedOverBound)),
                "{}: not refused by the encoded bound",
                read.0
            );
            assert_eq!(run.seen.admitted, 1, "{}", read.0);
            assert_eq!(run.seen.inline, [2], "{}", read.0);
            assert_eq!(run.files, [], "{}", read.0);
        }
    }
    // With room for the comma the next row is read, and its damage is found.
    let run = go_with(&conn, &disk, "intact", None, full + 1, Seen::default());
    assert!(matches!(run.result, Ok(Array::EncodedOverBound)));
    assert_eq!(run.opened(), 1);
    let run = go_with(&conn, &disk, "missing", None, full + 1, Seen::default());
    let error = run.result.unwrap_err().to_string();
    assert!(error.contains("no blob"), "{error}");
}

#[test]
fn a_wide_location_is_refused_without_being_loaded() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let (reference, _) = object(&conn, &disk, payload("object").as_bytes());
    add(&conn, 1, &reference);
    conn.execute(
        "UPDATE blobs SET storage_location = ?1",
        params!["d".repeat(100_000)],
    )
    .unwrap();
    // From here SQLite itself fails a statement that loads a value that wide.
    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 10_000).unwrap();
    let loaded = conn.query_row("SELECT storage_location FROM blobs", [], |row| {
        row.get::<_, String>(0)
    });
    assert!(loaded.is_err(), "the limit does not see the value");

    for count in [None, Some(1)] {
        let run = go(&conn, &disk, count, AMPLE);
        let error = match &run.result {
            Err(error) => error.to_string(),
            Ok(_) => panic!("{count:?}: the damage passed"),
        };
        assert!(
            error.contains("event blob metadata is invalid"),
            "{count:?}: {error}"
        );
        assert_eq!(run.seen.admitted, 0, "{count:?}");
        assert_eq!(run.files, [], "{count:?}");
    }
}

#[test]
fn a_budget_without_room_for_the_brackets_gives_no_array() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    for count in [None, Some(0), Some(7)] {
        for max in [0, 1] {
            go(&conn, &disk, count, max).assert_refused_unread(&format!("{count:?}, {max}"));
        }
        go(&conn, &disk, count, 2).assert_json(b"[]", &format!("{count:?}"));
    }
}

#[test]
fn what_was_admitted_is_what_is_hydrated() {
    let (_temp, data, disk) = rig();
    let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let first = payload("first");
    let second = payload("second");
    let newer = payload("newer");
    let (reference, hash) = object(&writer, &disk, second.as_bytes());
    add(&writer, 1, &first);
    add(&writer, 2, &reference);

    for (count, from) in [(None, 0), (Some(1), 1)] {
        let mut reader =
            open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let snapshot = reader.transaction().unwrap();
        let change = || {
            add(&writer, 3, &newer);
            writer
                .execute("UPDATE blobs SET size = size - 1", [])
                .unwrap();
        };
        let seen = Seen {
            on_admitted: Some(Box::new(change)),
            ..Seen::default()
        };
        let run = go_with(&snapshot, &disk, "run", count, AMPLE, seen);
        run.assert_json(&joined(&[&first, &second][from..]), "in flight");
        assert_eq!(run.seen.admitted, 1);
        drop(snapshot);

        // A new read sees both changes.
        let error = go(&writer, &disk, None, AMPLE).result.unwrap_err();
        assert!(error.to_string().contains("disagrees with metadata"));
        writer
            .execute(
                "UPDATE blobs SET size = size + 1 WHERE sha256 = ?1",
                params![hash.to_string()],
            )
            .unwrap();
        go(&writer, &disk, None, AMPLE)
            .assert_json(&joined(&[&first, &second, &newer]), "afterwards");
        writer
            .execute("DELETE FROM run_events WHERE seq = 3", [])
            .unwrap();
    }
}

#[test]
fn a_stop_is_honoured_before_every_row_and_window() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let large = payload(&"x".repeat(200_000));
    let (reference, _) = object(&conn, &disk, large.as_bytes());
    add(&conn, 1, &payload("before"));
    add(&conn, 2, &reference);
    add(&conn, 3, &payload("after"));
    // Three rows and the end twice, four windows and the probe. A tail of all
    // three is asked once more, before it looks for its first row.
    for (count, expected) in [(None, 13), (Some(3), 14)] {
        let checks = go(&conn, &disk, count, AMPLE).seen.checks;
        assert_eq!(checks, expected, "{count:?}");
        for at in 1..=checks {
            let seen = Seen {
                stop_at: Some(at),
                ..Seen::default()
            };
            let run = go_with(&conn, &disk, "run", count, AMPLE, seen);
            assert!(matches!(run.result, Ok(Array::Stopped)), "{at}");
            assert_eq!(run.seen.checks, at, "{at}");
            assert!(run.bytes_read() <= large.len(), "{at}");
        }
    }
}

#[test]
fn a_stopped_read_does_not_step_to_the_next_row() {
    let (_temp, data, disk) = rig();
    let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    add(&conn, 1, &payload("first"));
    add(&conn, 2, &payload(&"x".repeat(20_000)));
    // Measuring loads no payload, but the step to the second row fails here.
    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 10_000).unwrap();
    let error = go(&conn, &disk, None, AMPLE).result.unwrap_err();
    assert!(error.to_string().contains("too big"), "{error}");

    // Checks 1 to 3 measure; 4 and 5 come before the two steps that hydrate.
    let seen = Seen {
        stop_at: Some(5),
        ..Seen::default()
    };
    let run = go_with(&conn, &disk, "run", None, AMPLE, seen);
    assert!(matches!(run.result, Ok(Array::Stopped)));
    assert_eq!(run.seen.inline, [1]);
}
