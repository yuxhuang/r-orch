//! R68 calibration on invented projects. Read the allocated bytes of the
//! destination and data home before import, at phase ends and after close.
//! A fresh import starts at zero. A resume starts at the retained allocation.
//! The reference is the largest observed total minus that baseline, plus the
//! full WAL allowance. Even the WAL present in a reading counts toward the
//! total. Double the combined reference for the minimum passing estimate.
//! These observations cannot establish a peak and exclude external scratch.

use super::super::space::{MARGIN, WAL_LIMIT_BYTES, estimate, seam};
use super::*;
use std::collections::HashSet;
use std::io::ErrorKind::NotFound;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::sync::Mutex;

const TEN_TIMES_ABOVE: u64 = 10 << 20;
const PHASES: [&str; 5] = [
    "rows_imported",
    "state_imported",
    "events_imported",
    "attachments_imported",
    "completion_finished",
];

fn add(
    path: &Path,
    meta: std::fs::Metadata,
    seen: &mut HashSet<(u64, u64)>,
    bytes: &mut u64,
) -> std::io::Result<()> {
    if !seen.insert((meta.dev(), meta.ino())) {
        return Ok(());
    }
    *bytes = meta
        .blocks()
        .checked_mul(512)
        .and_then(|allocated| bytes.checked_add(allocated))
        .ok_or_else(|| std::io::Error::other("allocated bytes overflowed"))?;
    if meta.is_dir() {
        for entry in std::fs::read_dir(path)? {
            let child = entry?.path();
            add(&child, std::fs::symlink_metadata(&child)?, seen, bytes)?;
        }
    }
    Ok(())
}

fn reading(roots: &[PathBuf; 2], expected: [bool; 2]) -> Result<u64, String> {
    let (mut seen, mut bytes) = (HashSet::new(), 0);
    for (root, present) in roots.iter().zip(expected) {
        let failed = |e: std::io::Error| format!("measurement failed below {root:?}: {e}");
        match std::fs::symlink_metadata(root) {
            Ok(meta) if present && meta.is_dir() => {
                add(root, meta, &mut seen, &mut bytes).map_err(failed)?;
            }
            Err(e) if !present && e.kind() == NotFound => {}
            Err(e) => return Err(failed(e)),
            Ok(_) => {
                return Err(format!(
                    "unexpected entry at {root:?}; expected directory: {present}"
                ));
            }
        }
    }
    Ok(bytes)
}

async fn calibrate(case: &str, root: &Path, source: &Path, resume: bool) -> (u64, String, String) {
    let destination = root.join("destination");
    let roots = [destination.clone(), root.join("unused")];
    let baseline = reading(&roots, [resume, false]).expect(case);
    let phase_readings = Arc::new(Mutex::new(Vec::new()));
    let outcome = {
        let samples = phase_readings.clone();
        let roots = roots.clone();
        let _hook = staged(
            destination,
            Box::new(move |point, _| {
                if let Some(index) = PHASES.iter().position(|phase| *phase == point) {
                    let home_published = point == "completion_finished";
                    let measurement = reading(&roots, [true, home_published]);
                    samples.lock().unwrap().push((index, measurement));
                }
                Vec::new()
            }),
        );
        import_offline(
            ledger_request(root, source, None, false, resume),
            Arc::new(AtomicBool::new(false)),
        )
        .await
    };
    assert_eq!(outcome.exit_code, 0, "{case}: {}", outcome.detail);
    let source_bytes = seam::counted().expect(case);
    let estimate_bytes = estimate(source_bytes).expect(case);
    let measurements = phase_readings.lock().unwrap();
    assert_eq!(
        measurements
            .iter()
            .map(|(index, _)| *index)
            .collect::<Vec<_>>(),
        (0..PHASES.len()).collect::<Vec<_>>(),
        "{case}: phase readings missing or out of order"
    );
    let mut largest = baseline.max(reading(&roots, [true, true]).expect(case));
    for (index, measurement) in measurements.iter() {
        let bytes = match measurement {
            Ok(bytes) => *bytes,
            Err(error) => panic!("{case} at {}: {error}", PHASES[*index]),
        };
        largest = largest.max(bytes);
    }
    let additional = largest.checked_sub(baseline).expect(case);
    let reference = additional.checked_add(WAL_LIMIT_BYTES).expect(case);
    let minimum = reference.checked_mul(MARGIN).expect(case);
    let line = format!(
        "case={case} source_bytes={source_bytes} baseline_bytes={baseline} \
         largest_total_bytes={largest} additional_bytes={additional} wal_limit_bytes={WAL_LIMIT_BYTES} \
         reference_bytes={reference} minimum_bytes={minimum} estimate_bytes={estimate_bytes}"
    );
    println!("{line}");
    assert!(additional > 0, "no growth observed: {line}");
    assert!(
        estimate_bytes >= minimum,
        "estimate below the doubled reference: {line}"
    );
    if additional > TEN_TIMES_ABOVE {
        assert!(
            u128::from(estimate_bytes) <= 10 * u128::from(reference),
            "estimate over ten times the reference: {line}"
        );
    }
    (additional, line, outcome.report_json)
}

/// A 1.0 state directory, still empty, in a private temporary project.
fn empty_source(root: &Path) -> PathBuf {
    let source = root.join("source");
    std::fs::create_dir_all(source.join(".orchestry")).unwrap();
    std::fs::create_dir(root.join("tmp")).unwrap();
    source
}

fn write_task(source: &Path, id: &str, description: &str, attachments: &[String]) {
    let tasks = source.join(".orchestry/tasks");
    std::fs::create_dir_all(&tasks).unwrap();
    std::fs::write(
        tasks.join(format!("{id}.yml")),
        serde_json::json!({
            "id": id, "title": "synthetic", "description": description,
            "status": "done", "priority": 1, "attempts": 0, "max_attempts": 3,
            "created_at": "2025-01-01T00:00:00.000Z",
            "updated_at": "2025-01-01T00:00:00.000Z",
            "attachments": attachments,
        })
        .to_string(),
    )
    .unwrap();
}

fn write_context(source: &Path, entries: usize) {
    let context = source.join(".orchestry/context");
    std::fs::create_dir(&context).unwrap();
    for n in 0..entries {
        let key = format!("k{n:04}");
        std::fs::write(
            context.join(format!("{key}.json")),
            serde_json::json!({
                "key": key, "value": "v",
                "created_at": "2025-01-01T00:00:00Z",
                "updated_at": "2025-01-01T00:00:00Z",
            })
            .to_string(),
        )
        .unwrap();
    }
}

/// The documented proxy for an empty import: a source with no row at all is
/// refused, so one tiny entry shows what an empty database and its log take.
#[tokio::test]
async fn the_smallest_source_stays_within_the_estimate() {
    let _serial = SERIAL.lock().await;
    let root = tempfile::tempdir().unwrap();
    let source = empty_source(root.path());
    write_context(&source, 1);
    calibrate("smallest", root.path(), &source, false).await;
}

#[tokio::test]
async fn many_tiny_records_stay_within_the_estimate() {
    let _serial = SERIAL.lock().await;
    let root = tempfile::tempdir().unwrap();
    let source = empty_source(root.path());
    write_context(&source, 5_000);
    calibrate("many_tiny", root.path(), &source, false).await;
}

/// Every description and event payload differs, so that nothing is stored once
/// for two of them.
fn large_event_source(root: &Path) -> PathBuf {
    let source = empty_source(root);
    for n in 0..16 {
        let description = format!("{n:02}").repeat(250_000);
        write_task(&source, &format!("large{n:02}"), &description, &[]);
    }
    let runs = source.join(".orchestry/runs");
    std::fs::create_dir(&runs).unwrap();
    let lines: String = (0..1024)
        .map(|n| {
            serde_json::json!({
                "timestamp": "2025-01-01T00:00:00.000Z", "type": "done",
                "data": {"k": format!("{n:06}").repeat(10_000)},
            })
            .to_string()
                + "\n"
        })
        .collect();
    std::fs::write(runs.join("run_a.jsonl"), lines).unwrap();
    source
}

#[tokio::test]
async fn few_large_records_stay_within_the_estimate() {
    let _serial = SERIAL.lock().await;
    let root = tempfile::tempdir().expect("create the large-event calibration project");
    let source = large_event_source(root.path());
    let dry = run(ledger_request(root.path(), &source, None, true, false)).await;
    assert_eq!(dry.exit_code, 0, "{}", dry.detail);
    assert!(!root.path().join("destination").exists());
    let (_, _, written_report) = calibrate("few_large", root.path(), &source, false).await;
    assert_eq!(dry.report_json, written_report);
}

#[tokio::test]
async fn large_event_batches_resume_after_a_committed_prefix_at_the_default_limit() {
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

    let _serial = SERIAL.lock().await;
    let _clear = ClearFault;
    let root = tempfile::tempdir().expect("create the large-event resume project");
    let source = large_event_source(root.path());
    let destination = root.path().join("destination");
    let rows = || -> (i64, i64, i64) {
        let holder = Holder {
            kind: LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "orch import".into(),
        };
        let data = DataDir::acquire(&destination, &holder)
            .expect("acquire the destination after the importer releases its lock");
        let db = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the destination for reading after the importer exits");
        db.query_row(
            "SELECT count(*), min(seq), max(seq) FROM run_events",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("read the committed event count and sequence bounds")
    };

    fault::stop_after_event_batch();
    let stopped = run(ledger_request(root.path(), &source, None, false, false)).await;
    assert_eq!(
        (stopped.exit_code, stopped.unfinished),
        (1, true),
        "{}",
        stopped.detail
    );
    assert_eq!(
        stopped.detail,
        "event source changed, cancelled or disk below floor; import unfinished"
    );
    let (prefix, first, last) = rows();
    assert!((1..=64).contains(&prefix), "{prefix}");
    assert_eq!((first, last), (1, prefix));

    let resumed = run(ledger_request(root.path(), &source, None, false, true)).await;
    assert_eq!(
        (resumed.exit_code, resumed.unfinished),
        (0, false),
        "{}",
        resumed.detail
    );
    assert_eq!(rows(), (1024, 1, 1024));
}

/// The case that has to be above 10 MiB, so that the upper bound is exercised.
#[tokio::test]
async fn attachments_stay_within_the_estimate() {
    let _serial = SERIAL.lock().await;
    let root = tempfile::tempdir().unwrap();
    let source = empty_source(root.path());
    let names: Vec<String> = (0..8).map(|n| format!("a{n}.bin")).collect();
    write_task(&source, "attached", "d", &names);
    let directory = source.join(".orchestry/attachments/attached");
    std::fs::create_dir_all(&directory).unwrap();
    for (n, name) in names.iter().enumerate() {
        let bytes: Vec<u8> = (0..8 << 20).map(|i: usize| (i % 251 + n) as u8).collect();
        std::fs::write(directory.join(name), bytes).unwrap();
    }
    let (additional, line, _) = calibrate("attachments", root.path(), &source, false).await;
    assert!(
        additional > TEN_TIMES_ABOVE,
        "large case did not grow: {line}"
    );
}

#[tokio::test]
async fn a_resume_stays_within_the_full_estimate() {
    let _serial = SERIAL.lock().await;
    let _clear = ClearFault;
    let root = tempfile::tempdir().unwrap();
    let source = empty_source(root.path());
    for n in 0..60 {
        write_task(&source, &format!("t{n:03}"), "d", &[]);
    }
    let stopped = {
        let mut started = 0;
        let _hook = staged(
            root.path().join("destination"),
            Box::new(move |at, _| {
                if at == "task_stage" {
                    started += 1;
                    if started == 30 {
                        fault::set_floor_below(true);
                    }
                }
                Vec::new()
            }),
        );
        import_offline(
            ledger_request(root.path(), &source, None, false, false),
            Arc::new(AtomicBool::new(false)),
        )
        .await
    };
    fault::clear();
    assert_eq!(
        (stopped.exit_code, stopped.unfinished),
        (1, true),
        "{}",
        stopped.detail
    );
    calibrate("resume", root.path(), &source, true).await;
}

/// Validate root presence and type without running an import.
#[test]
fn the_phase_reading_requires_the_expected_roots() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("destination"), temp.path().join("home")];
    assert!(reading(&roots, [false, false]).is_ok());
    assert!(reading(&roots, [true, false]).is_err());
    std::fs::write(&roots[0], "synthetic").unwrap();
    assert!(reading(&roots, [true, false]).is_err());
    assert!(reading(&roots, [false, false]).is_err());
}

#[test]
fn a_file_under_two_names_or_directories_is_counted_once() {
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("destination"), temp.path().join("home")];
    for root in &roots {
        std::fs::create_dir(root).unwrap();
    }
    std::fs::write(roots[0].join("one"), vec![7u8; 1 << 20]).unwrap();
    std::fs::hard_link(roots[0].join("one"), roots[1].join("again")).unwrap();
    let first = reading(
        &[roots[0].clone(), temp.path().join("absent")],
        [true, false],
    )
    .unwrap();
    assert!(first >= 1 << 20);
    let home = std::fs::metadata(&roots[1]).unwrap().blocks() * 512;
    assert_eq!(reading(&roots, [true, true]).unwrap(), first + home);
}

#[test]
fn a_directory_that_cannot_be_listed_fails_the_measurement() {
    if nix::unistd::geteuid().is_root() {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let roots = [temp.path().join("destination"), temp.path().join("home")];
    let closed = roots[0].join("closed");
    std::fs::create_dir_all(&closed).unwrap();
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
    let answer = reading(&roots, [true, false]);
    std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(answer.is_err());
}
