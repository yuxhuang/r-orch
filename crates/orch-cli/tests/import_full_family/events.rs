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

// Spec R111 bounds a source line and spec R97 bounds the stored encoding, both at
// 65,536 bytes, but over different spellings of one event. Two source lines of exactly
// that length must land on opposite sides of the spill threshold.
#[tokio::test]
async fn imported_utf8_spill_boundary_preserves_bytes_and_reader_order_after_reopen() {
    use orch_core::store::{
        Caller, Principal, Storage,
        events::{EventGap, SequencedEvent, read_event_tail_with_gaps},
    };
    use orch_domain::RunEvent;
    use orch_infra::{
        blob::{BlobHash, DiskBlobStore},
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let prefix = r#"{"timestamp":"2026-01-02T00:00:00Z","type":"agent_output","data":""#;
    let inline_line = format!(
        "{prefix}{}xx\"}}",
        "é".repeat((65_536 - prefix.len() - 4) / 2)
    );
    let prefix = r#"{"timestamp":"2026-01-01T00:00:00Z","type":"agent_output","data":[1e1,""#;
    let spill_line = format!(
        "{prefix}{}{}\"]}}",
        "雪".repeat((65_536 - prefix.len() - 3) / 3),
        "y".repeat((65_536 - prefix.len() - 3) % 3)
    );
    let final_line = r#"{"timestamp":"tail","type":"done","data":null}"#;
    let expected: Vec<_> = [(1, &*inline_line), (4, &*spill_line), (6, final_line)]
        .into_iter()
        .map(|(seq, line)| SequencedEvent {
            seq,
            event: serde_json::from_str::<RunEvent>(line).unwrap(),
        })
        .collect();
    let inline = serde_json::to_string(&expected[0].event).unwrap();
    let spill = serde_json::to_string(&expected[1].event).unwrap();
    assert_eq!(inline_line.len(), 65_536);
    assert_eq!(spill_line.len(), 65_536);
    assert_eq!(inline.len(), 65_536);
    // Re-encoding 1e1 as 10.0 crosses the storage threshold after source admission.
    assert_eq!(spill.len(), 65_537);
    assert!(inline.chars().count() < inline.len());
    assert!(spill.chars().count() < 65_536);
    // The same event in its longer spelling exceeds the physical line limit.
    let bytes = format!("{inline_line}\n\nbroken\n{spill_line}\n{spill}\n{final_line}");
    let path = root.path().join("source/.orchestry/runs/run_events.jsonl");
    fs::write(&path, &bytes).unwrap();
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_eq!(dry["preflight"]["counts"]["run_events"], 3);
    assert_eq!(dry["preflight"]["counts"]["run_event_gaps"], 2);
    run(root.path(), &[], 0);

    // The import child has exited. Inspect the persisted rows and reacquire the data directory.
    let rows = observe(root.path());
    assert_eq!(rows["run_events"].as_array().unwrap().len(), 3);
    let row_at = |seq: i64| {
        rows["run_events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row[2] == seq)
            .unwrap()
    };
    let inline_row = row_at(1);
    assert_eq!(
        inline_row[5].as_str().unwrap().as_bytes(),
        inline.as_bytes()
    );
    let hash = BlobHash::of(spill.as_bytes());
    let marker = format!(r#"["orch.event.blob.v1","{hash}"]"#);
    assert_eq!(row_at(4)[5], marker, "canonical event spill marker");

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
    let disk = DiskBlobStore::open(data.root()).unwrap();
    assert_eq!(disk.get(&hash).unwrap(), spill.as_bytes());
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let view = storage
        .read(Caller {
            project: inline_row[0].as_str().unwrap().into(),
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        })
        .await
        .unwrap();
    assert_eq!(
        view.read_events("run_events", 0, 3).await.unwrap(),
        expected
    );
    let tail = read_event_tail_with_gaps(&*view, "run_events", 3)
        .await
        .unwrap();
    assert_eq!(tail.events, expected);
    assert_eq!(
        tail.gaps,
        [
            EventGap {
                after_seq: 1,
                dropped: 2
            },
            EventGap {
                after_seq: 4,
                dropped: 1
            },
        ]
    );
    drop(view);
    storage.close().await.unwrap();
    assert_eq!(fs::read(path).unwrap(), bytes.as_bytes());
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

const RESERVED: &str = "$serde_json::private::RawValue";

/// `total` physical lines in one Run's file. Every tenth line is a control that
/// is ordinary data (the reserved key as a later member, as a string value, and
/// nested later in an array); `offending` is a line whose object starts with the
/// reserved key, which the stored-event readers would re-parse.
fn many_events(root: &Path, total: usize, offending: Option<usize>) -> Vec<String> {
    let lines: Vec<String> = (1..=total)
        .map(|n| {
            let data = if Some(n) == offending {
                format!(r#"{{"{RESERVED}":"[\"zzprivate\"]"}}"#)
            } else {
                match n % 10 {
                    5 => format!(r#"{{"k":{n},"{RESERVED}":"[1]"}}"#),
                    7 => format!(r#""{RESERVED}""#),
                    9 => format!(r#"[{{"a":1,"{RESERVED}":"[2]"}}]"#),
                    _ => format!(r#""line {n}""#),
                }
            };
            format!(r#"{{"timestamp":"t{n}","type":"agent_output","data":{data}}}"#)
        })
        .collect();
    fs::write(
        root.join("source/.orchestry/runs/run_events.jsonl"),
        lines.join("\n") + "\n",
    )
    .unwrap();
    lines
}

#[test]
fn an_event_the_readers_would_reparse_after_a_batch_boundary_is_refused_in_every_mode() {
    for offending in [65, 130] {
        // Fresh destination: dry run and import refuse alike and create nothing.
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        many_events(root.path(), 150, Some(offending));
        let dry = run(root.path(), &["--dry-run"], 2);
        let write = run(root.path(), &[], 2);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(write["imported"], 0);
        assert_eq!(write["unfinished"], false);
        let listed = write["preflight"]["refusals"]["listed"].as_array().unwrap();
        assert_eq!(listed.len(), 1, "{write}");
        assert_eq!(listed[0]["rule"], "event_readback");
        assert_eq!(listed[0]["observed"], offending.to_string());
        let text = serde_json::to_string(&write).unwrap();
        assert!(
            !text.contains("RawValue") && !text.contains("zzprivate"),
            "{text}"
        );
        assert!(!root.path().join("data").exists());

        // Retained prefix: the source gains the offending line after the first
        // import stopped; resume refuses the same way and writes nothing.
        let root = tempfile::tempdir().unwrap();
        source(root.path());
        many_events(root.path(), 150, None);
        super::legacy_runs::unfinished(root.path(), &[]);
        let database = database(root.path());
        let rows = super::completion::all_rows(&database);
        let events = observe(root.path());
        assert_eq!(events["run_events"].as_array().unwrap().len(), 150);
        many_events(root.path(), 150, Some(offending));
        let dry = run(root.path(), &["--dry-run", "--resume"], 2);
        let resumed = run(root.path(), &["--resume"], 2);
        assert_eq!(dry["preflight"], resumed["preflight"]);
        assert_eq!(resumed["imported"], 0);
        assert_eq!(
            resumed["preflight"]["refusals"]["listed"][0]["rule"],
            "event_readback"
        );
        assert_eq!(
            resumed["preflight"]["refusals"]["listed"][0]["observed"],
            offending.to_string()
        );
        let text = serde_json::to_string(&resumed).unwrap();
        assert!(
            !text.contains("RawValue") && !text.contains("zzprivate"),
            "{text}"
        );
        assert_eq!(super::completion::all_rows(&database), rows);
        assert_eq!(observe(root.path()), events);
    }
}

#[tokio::test]
async fn ordinary_reserved_key_data_imports_and_reads_back_equal_through_both_readers() {
    use orch_core::store::{Caller, Principal, Storage};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let lines = many_events(root.path(), 150, None);
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_eq!(dry["preflight"]["counts"]["run_events"], 150);
    run(root.path(), &[], 0);
    let project = observe(root.path())["run_events"][0][0]
        .as_str()
        .unwrap()
        .to_owned();
    let data = std::sync::Arc::new(
        DataDir::acquire(
            database(root.path()).parent().unwrap(),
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
    let forward = view.read_events("run_events", 0, 1000).await.unwrap();
    let tail = view.read_events_tail("run_events", 150).await.unwrap();
    for read in [&forward, &tail] {
        assert_eq!(read.len(), 150);
        for (index, stored) in read.iter().enumerate() {
            let source: Value = serde_json::from_str(&lines[index]).unwrap();
            assert_eq!(stored.seq, index as u64 + 1);
            assert_eq!(stored.event.timestamp, source["timestamp"]);
            assert_eq!(stored.event.data, source["data"], "line {}", index + 1);
        }
    }
    drop(view);
    storage.close().await.unwrap();
}

/// One physical line of a synthetic run file.
#[derive(Clone, Copy)]
enum Physical {
    /// A stored event. Its text carries the line number so a mix-up shows in the payload.
    Event,
    /// A blank or whitespace-only line, in the spelling of the round.
    Blank,
    /// A line that is not JSON.
    Invalid,
}

fn render(lines: &[Physical], blank: &str, eol: &str, final_eol: bool) -> Vec<u8> {
    let mut out = String::new();
    for (index, line) in lines.iter().enumerate() {
        match line {
            Physical::Event => out.push_str(&format!(
                r#"{{"timestamp":"t{0}","type":"agent_output","data":"line {0}"}}"#,
                index + 1
            )),
            Physical::Blank => out.push_str(blank),
            Physical::Invalid => out.push_str("invalid"),
        }
        if index + 1 < lines.len() || final_eol {
            out.push_str(eol);
        }
    }
    out.into_bytes()
}

/// The rows R111 prescribes, derived from the physical lines alone: an event keeps its
/// physical line number, and unusable lines that follow one another are one gap that
/// follows the last stored line (0 before the first) and counts its lines.
fn expected(lines: &[Physical]) -> (Vec<u64>, Vec<(u64, u64)>) {
    let mut events = Vec::new();
    let mut gaps: Vec<(u64, u64)> = Vec::new();
    let mut in_gap = false;
    for (index, line) in lines.iter().enumerate() {
        match line {
            Physical::Event => {
                events.push(index as u64 + 1);
                in_gap = false;
            }
            _ if in_gap => gaps.last_mut().unwrap().1 += 1,
            _ => {
                gaps.push((events.last().copied().unwrap_or(0), 1));
                in_gap = true;
            }
        }
    }
    (events, gaps)
}

fn persisted_rows_follow_physical_lines(
    lines: &[Physical],
    blank: &str,
    eol: &str,
    final_eol: bool,
) {
    let label = format!(
        "lines={} blank={blank:?} eol={eol:?} final_eol={final_eol}",
        {
            lines
                .iter()
                .map(|l| match l {
                    Physical::Event => 'E',
                    Physical::Blank => 'b',
                    Physical::Invalid => 'x',
                })
                .collect::<String>()
        }
    );
    let root = tempfile::tempdir().unwrap();
    source(root.path());
    let file = root.path().join("source/.orchestry/runs/run_events.jsonl");
    let bytes = render(lines, blank, eol, final_eol);
    fs::write(&file, &bytes).unwrap();
    let (events, gaps) = expected(lines);
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_eq!(
        dry["preflight"]["counts"]["run_events"],
        events.len(),
        "{label}"
    );
    assert_eq!(
        dry["preflight"]["counts"]["run_event_gaps"],
        gaps.len(),
        "{label}"
    );
    assert!(
        !root.path().join("data").exists(),
        "{label}: a dry run wrote"
    );
    run(root.path(), &[], 0);
    let rows = observe(root.path());
    let stored: Vec<u64> = rows["run_events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[2].as_u64().unwrap())
        .collect();
    assert_eq!(stored, events, "{label}");
    let stored_gaps: Vec<(u64, u64)> = rows["run_event_gaps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row[2].as_u64().unwrap(), row[3].as_u64().unwrap()))
        .collect();
    assert_eq!(stored_gaps, gaps, "{label}");
    run(root.path(), &["--resume"], 0);
    assert_eq!(observe(root.path()), rows, "{label}: a resume changed rows");
    assert_eq!(
        fs::read(&file).unwrap(),
        bytes,
        "{label}: the source changed"
    );
}

// Issue 146 N1. 1.0's reader skips a line that Rust's Unicode-aware `trim()` empties. The
// importer does not: such a line cannot be stored, so it joins the adjacent gap, and every
// stored event keeps the number of its physical line. The report-level test
// `r111_adjacent_blank_and_malformed_lines_form_one_gap_in_both_mode_reports` stops at
// the counts; this one reads the persisted rows after a write and after a resume.
#[test]
fn every_spelling_of_a_blank_line_joins_the_adjacent_gap_with_exact_persisted_positions() {
    use Physical::{Blank, Event, Invalid};
    for blank in ["", " ", "\t", "\u{2003}", "\u{a0}", "\u{85}"] {
        for eol in ["\n", "\r\n"] {
            persisted_rows_follow_physical_lines(
                &[Event, Blank, Blank, Invalid, Event],
                blank,
                eol,
                true,
            );
        }
    }
}

#[test]
fn blank_lines_at_the_edges_of_a_file_and_a_missing_final_newline_keep_physical_numbering() {
    use Physical::{Blank, Event, Invalid};
    let scenarios: [&[Physical]; 8] = [
        &[Event, Blank, Event],
        &[Blank, Blank, Event],
        &[Event, Blank, Blank],
        &[Event, Blank, Event, Blank, Invalid, Event],
        &[Blank, Blank, Blank],
        &[Event, Event, Event],
        &[Event],
        &[Invalid, Blank, Event, Blank],
    ];
    for lines in scenarios {
        for eol in ["\n", "\r\n"] {
            for final_eol in [true, false] {
                // A blank last line with no ending after it is an empty unterminated tail,
                // which is not a line, so that spelling is the file that ends with the
                // previous line's ending. It is the same file as the `final_eol` one.
                if !final_eol && matches!(lines.last(), Some(Blank)) {
                    continue;
                }
                persisted_rows_follow_physical_lines(lines, " ", eol, final_eol);
            }
        }
    }
}
