//! R68/R85 admission through the offline import itself: a refusal leaves the data
//! home, destination, lock, pointer and source as they were.
use super::super::space::{estimate, seam};
use super::*;
use orch_engine::disk_floor::FilesystemSpace;

const GIB: u64 = 1024 * 1024 * 1024;
/// Every scripted filesystem has this floor.
const FLOOR: u64 = 5 * GIB;
/// Room over the floor that every synthetic source here fits in.
const AMPLE: u64 = FLOOR + GIB;

/// Answer for the data filesystem and, for a path inside `source`, the workspaces
/// filesystem. `None` is a failed measurement.
fn measured(source: &Path, data: Option<u64>, workspaces: Option<u64>) -> seam::Scripted {
    let source = source.canonicalize().unwrap();
    seam::script(move |path| {
        let available_bytes = if path.starts_with(&source) {
            workspaces
        } else {
            data
        }?;
        Some(FilesystemSpace {
            available_bytes,
            total_bytes: 40 * GIB,
        })
    })
}

async fn import(request: ImportRequest) -> ImportOutcome {
    import_offline(request, Arc::new(AtomicBool::new(false))).await
}

/// The default layout, so the data home and the destination are both still absent.
fn absent_home(root: &Path, source: &Path, dry_run: bool) -> ImportRequest {
    let mut request = ledger_request(root, source, None, dry_run, false);
    request.data_home = root.join("home/nested");
    request.data_dir = None;
    request
}

fn size(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().len()
}

fn task(id: &str, more: &str) -> String {
    format!(
        "id: {id}\ntitle: synthetic\ndescription: source file\nstatus: todo\npriority: 1\n\
         created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
         attempts: 0\nmax_attempts: 3\n{more}"
    )
}

#[tokio::test]
async fn a_shortage_or_a_failed_measurement_on_either_filesystem_creates_nothing() {
    let _serial = SERIAL.lock().await;
    let ample = Some(AMPLE);
    let below = Some(FLOOR - 1);
    for (data, workspaces, expected) in [
        (below, ample, "quota_exceeded: the data directory"),
        // The floor alone is not enough: the estimate is needed on top of it.
        (Some(FLOOR), ample, "quota_exceeded: the data directory"),
        (ample, below, "quota_exceeded: the project workspaces"),
        (below, below, "quota_exceeded: the data directory"),
        (below, None, "quota_exceeded: the data directory"),
        (None, below, "quota_exceeded: the project workspaces"),
        (
            None,
            ample,
            "cannot measure free space on the data directory",
        ),
        (
            ample,
            None,
            "cannot measure free space on the project workspaces",
        ),
    ] {
        for dry_run in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let source = ledger_source(root.path(), 1);
            let before = snapshot(&source);
            let _space = measured(&source, data, workspaces);
            let refused = import(absent_home(root.path(), &source, dry_run)).await;
            let context = format!("{data:?}/{workspaces:?} dry run {dry_run}");
            assert_eq!(
                (refused.exit_code, refused.unfinished, refused.imported),
                (2, false, 0),
                "{context}: {}",
                refused.detail
            );
            assert!(
                refused.detail.starts_with(expected)
                    && refused.detail.contains("execution not_executed"),
                "{context}: {}",
                refused.detail
            );
            assert!(!root.path().join("home").exists(), "{context}");
            assert_untouched(&snapshot(&source), &before, &context);
        }
    }
}

#[tokio::test]
async fn the_floor_plus_the_estimate_admits_and_one_byte_less_refuses() {
    let _serial = SERIAL.lock().await;
    let root = tempfile::tempdir().unwrap();
    let source = ledger_source(root.path(), 1);
    let orch = source.join(".orchestry");
    let bytes = size(&orch.join("tasks/alpha.yml"))
        + size(&orch.join("tasks/_index.json"))
        + size(&orch.join("runs/run_a.jsonl"));
    let need = FLOOR + estimate(bytes).unwrap();
    let before = snapshot(&source);
    for dry_run in [true, false] {
        let _space = measured(&source, Some(need - 1), Some(FLOOR));
        let refused = import(absent_home(root.path(), &source, dry_run)).await;
        assert_eq!(seam::counted(), Some(bytes), "{}", refused.detail);
        assert_eq!(refused.exit_code, 2, "{}", refused.detail);
        assert!(
            refused
                .detail
                .contains(&format!("under the {need} required"))
                && refused.detail.contains("estimate"),
            "{}",
            refused.detail
        );
        assert!(!root.path().join("home").exists());
        assert_untouched(&snapshot(&source), &before, "one byte below");
    }
    let _space = measured(&source, Some(need), Some(FLOOR));
    let dry = import(absent_home(root.path(), &source, true)).await;
    assert_eq!(dry.exit_code, 0, "{}", dry.detail);
    for figure in [
        format!("space needed: {need} bytes free on the data directory"),
        format!(
            "the disk floor of {FLOOR} plus an estimate of {} bytes",
            estimate(bytes).unwrap()
        ),
        format!("{FLOOR} on the project workspaces"),
    ] {
        assert!(dry.detail.contains(&figure), "{figure}: {}", dry.detail);
    }
    assert!(!root.path().join("home").exists());
    assert_untouched(&snapshot(&source), &before, "admitted dry run");
    let done = import(absent_home(root.path(), &source, false)).await;
    assert_eq!(done.exit_code, 0, "{}", done.detail);
    assert!(done.imported > 0);
}

/// A refused resume keeps the unfinished import: the same rows, lock bytes and
/// source, no pointer and no project record, and it completes once space
/// returns. The already committed source files still count toward the estimate.
#[tokio::test]
async fn a_refused_resume_preserves_the_unfinished_import() {
    let _serial = SERIAL.lock().await;
    let root = tempfile::tempdir().unwrap();
    let (source, state) = recovered_without_completion(root.path()).await;
    let destination = root.path().join("destination");
    let rows = fingerprint(&destination);
    let lock = || std::fs::read(destination.join("orch.lock")).unwrap();
    let held = lock();
    let before = snapshot(&source);
    for (data, workspaces) in [(Some(FLOOR - 1), Some(FLOOR)), (Some(AMPLE), None)] {
        let _space = measured(&source, data, workspaces);
        let refused = import(naming(root.path(), &source)).await;
        assert!(
            seam::counted().unwrap() > size(&state),
            "{}",
            refused.detail
        );
        assert_eq!(
            (refused.exit_code, refused.unfinished),
            (2, true),
            "{}",
            refused.detail
        );
        assert!(
            refused.detail.contains("not_executed")
                && refused.detail.contains("no stored row was changed"),
            "{}",
            refused.detail
        );
        assert_eq!(lock(), held, "lock bytes changed");
        assert_untouched(&snapshot(&source), &before, "refused resume");
    }
    assert_eq!(fingerprint(&destination), rows);
    assert!(!source.join(".orch-project").exists());
    assert!(!root.path().join("unused/projects").exists());
    let _space = measured(&source, Some(AMPLE), Some(FLOOR));
    let resumed = import(naming(root.path(), &source)).await;
    assert_eq!(resumed.exit_code, 0, "{}", resumed.detail);
}

/// The Task rows the unfinished destination holds, and how many of them its
/// manifest records as committed.
fn committed_tasks(root: &Path) -> (i64, Vec<String>) {
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    let holder = Holder {
        kind: LockKind::Import,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "orch import".into(),
    };
    let data = DataDir::acquire(&root.join("destination"), &holder).unwrap();
    let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let rows = conn
        .query_row("SELECT count(*) FROM tasks", [], |row| row.get(0))
        .unwrap();
    let manifest = conn
        .prepare("SELECT entity_id FROM import_manifest WHERE entity='task' ORDER BY entity_id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    (rows, manifest)
}

/// Every scripted filesystem answers `available`; 5 % of it, rounded up, is one
/// byte over 5 GiB.
fn answering(available: impl Fn() -> u64 + 'static) -> seam::Scripted {
    seam::script(move |_| {
        Some(FilesystemSpace {
            available_bytes: available(),
            total_bytes: 20 * FLOOR + 1,
        })
    })
}

/// Simulate ENOSPC at the third Task write after successful admission.
/// The importer must preserve the committed prefix and the 1.0 files, and only
/// go on when the full estimate is available again.
#[tokio::test]
async fn a_full_disk_mid_import_leaves_the_source_untouched_and_the_import_unfinished() {
    let _serial = SERIAL.lock().await;
    let _clear = ClearFault;
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    let tasks = source.join(".orchestry/tasks");
    std::fs::create_dir_all(&tasks).unwrap();
    std::fs::create_dir(root.path().join("tmp")).unwrap();
    for id in ["aaa", "bbb", "ccc"] {
        std::fs::write(tasks.join(format!("{id}.yml")), task(id, "")).unwrap();
    }
    std::fs::write(
        tasks.join("_index.json"),
        r#"[{"id":"aaa"},{"id":"bbb"},{"id":"ccc"}]"#,
    )
    .unwrap();
    let all = ["aaa.yml", "bbb.yml", "ccc.yml", "_index.json"]
        .iter()
        .map(|name| size(&tasks.join(name)))
        .sum();
    let before = snapshot(&source);
    let stopped = {
        let _space = answering(|| 2 * FLOOR);
        let mut started = 0;
        let _hook = staged(
            root.path().join("destination"),
            Box::new(move |at, _| {
                if at == "task_stage" {
                    started += 1;
                    if started == 3 {
                        fault::refuse_next_task_write_as_full();
                    }
                }
                Vec::new()
            }),
        );
        import(ledger_request(root.path(), &source, None, false, false)).await
    };
    assert_eq!(seam::counted(), Some(all));
    assert_eq!(
        (stopped.exit_code, stopped.unfinished, stopped.imported),
        (1, true, 2),
        "{}",
        stopped.detail
    );
    assert!(
        stopped
            .detail
            .contains("native batch did not confirm success"),
        "{}",
        stopped.detail
    );
    assert_eq!(
        committed_tasks(root.path()),
        (2, vec!["aaa".to_owned(), "bbb".to_owned()])
    );
    assert!(!source.join(".orch-project").exists());
    assert!(!root.path().join("unused/projects").exists());
    assert_untouched(&snapshot(&source), &before, "stopped import");
    let need = FLOOR + 1 + estimate(all).unwrap();
    {
        let _space = answering(move || need - 1);
        let refused = import(ledger_request(root.path(), &source, None, false, true)).await;
        assert_eq!(seam::counted(), Some(all), "{}", refused.detail);
        assert!(
            refused.detail.contains(&format!(
                "has {} bytes free, under the {need} required",
                need - 1
            )),
            "{}",
            refused.detail
        );
        assert_eq!(
            (refused.exit_code, refused.unfinished),
            (2, true),
            "{}",
            refused.detail
        );
    }
    let _space = answering(move || need);
    let resumed = import(ledger_request(root.path(), &source, None, false, true)).await;
    assert_eq!(resumed.exit_code, 0, "{}", resumed.detail);
    assert!(source.join(".orch-project").exists());
}

/// R125 repair adds no work: the missing pointer is written on a full filesystem.
#[tokio::test]
async fn pointer_repair_of_a_finished_import_needs_no_free_space() {
    let _serial = SERIAL.lock().await;
    let root = tempfile::tempdir().unwrap();
    let source = ledger_source(root.path(), 1);
    let home = root.path().join("home");
    let request = |resume| home_request(root.path(), &source, &home, false, (false, resume));
    let done = import(request(false)).await;
    assert_eq!(done.exit_code, 0, "{}", done.detail);
    std::fs::remove_file(source.join(".orch-project")).unwrap();
    let _space = measured(&source, Some(0), None);
    let repaired = import(request(false)).await;
    assert_eq!(repaired.exit_code, 0, "{}", repaired.detail);
    assert!(source.join(".orch-project").exists());
}
