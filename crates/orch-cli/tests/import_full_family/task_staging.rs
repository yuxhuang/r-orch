//! Real offline command, independent SQLite observations and process death.
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn command(root: &Path, destination: &str, resume: bool) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_orch"));
    command
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("cache"))
        .env("XDG_RUNTIME_DIR", root.join("runtime"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_DIR", root.join(destination))
        .env("ORCH_SOCKET", root.join("socket"))
        .env("NO_COLOR", "1")
        .env(
            "RUST_LOG",
            "orch_infra::sqlite::storage::import_batch=debug",
        )
        .current_dir(root)
        .args(["--json", "import", "--from"])
        .arg(root.join("source"));
    if resume {
        command.arg("--resume");
    }
    command
}
fn source(root: &Path, labels: usize, external: bool) {
    let tasks = root.join("source/.orchestry/tasks");
    fs::create_dir_all(&tasks).unwrap();
    let mut task = orch_core::test_support::make_task();
    task.id = "staged".into();
    task.created_at = "2025-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    task.labels = (0..labels).map(|i| format!("label{i:05}")).collect();
    if external {
        task.description = "external UTF8 é".repeat(8000);
        task.labels.push("x".repeat(70_000));
    }
    fs::write(
        tasks.join("staged.yml"),
        serde_yaml_ng::to_string(&task).unwrap(),
    )
    .unwrap();
}
fn database(root: &Path, destination: &str) -> PathBuf {
    root.join(destination).join("orch.db")
}
fn sql(root: &Path, destination: &str, script: &str) -> Value {
    let result = Command::new("python3")
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .args(["-I", "-c", script])
        .arg(database(root, destination))
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    serde_json::from_slice(&result.stdout).unwrap()
}
fn snapshot(root: &Path, destination: &str) -> Value {
    sql(
        root,
        destination,
        r#"import sqlite3,sys,json
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
c.row_factory=sqlite3.Row
out={t:[dict(r) for r in c.execute('SELECT * FROM '+t+' ORDER BY 1,2,3')] for t in ['tasks','task_details','task_blob_refs','task_dependencies','task_labels','task_scopes','blobs','counters','task_attachments']}
out['manifest']=[list(r) for r in c.execute('SELECT project_id,entity,entity_id,source_sha256 FROM import_manifest ORDER BY 1,2,3')]
out['progress']=[list(r) for r in c.execute("SELECT key,value,revision FROM daemon_config WHERE key LIKE 'import:%' ORDER BY key")]
print(json.dumps(out))"#,
    )
}
fn run(root: &Path, destination: &str, resume: bool) -> Vec<u64> {
    let output = command(root, destination, resume).output().unwrap();
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["unfinished"], true);
    assert_eq!(
        value["detail"],
        "supported native rows retained; import unfinished: state, events, attachments, R121 and R125 are not implemented",
        "{value}"
    );
    assert_eq!(value["preflight"]["counts"]["tasks"], 1);
    let log = String::from_utf8(output.stderr).unwrap();
    log.lines()
        .filter(|line| line.contains("bounded Task import step"))
        .map(|line| {
            let value = line
                .split("physical_mutations=")
                .nth(1)
                .unwrap_or_else(|| panic!("missing count in {line:?}"))
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!(value <= 1000, "{line}");
            value
        })
        .collect()
}
#[test]
fn real_cli_stages_exact_thousand_and_aggregate_over_thousand_with_zero_write_replay() {
    for (labels, external) in [
        (995, false),
        (996, false),
        (997, false),
        (1001, false),
        (1994, false),
        (1995, false),
        (1996, false),
        (1001, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        source(root.path(), labels, external);
        let transactions = run(root.path(), "data", false);
        if labels == 995 {
            assert_eq!(transactions, vec![1000]);
        }
        if labels >= 996 {
            assert!(transactions.iter().sum::<u64>() > 1000);
        }
        let before = snapshot(root.path(), "data");
        assert_eq!(before["task_labels"].as_array().unwrap().len(), labels);
        assert_eq!(before["tasks"][0]["revision"], 1);
        assert_eq!(before["tasks"][0]["position"], 1);
        assert_eq!(before["tasks"][0]["created_by_kind"], "owner");
        assert_eq!(
            before["manifest"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row[1] == "task")
                .count(),
            1
        );
        assert!(before["task_attachments"].as_array().unwrap().is_empty());
        assert_eq!(run(root.path(), "data", true), Vec::<u64>::new());
        assert_eq!(snapshot(root.path(), "data"), before);
        eprintln!(
            "real CLI labels={labels} external={external}: committed physical transaction counts={transactions:?}"
        );
    }
}
#[test]
fn real_cli_killed_staging_resumes_to_clean_native_rows() {
    let root = tempfile::tempdir().unwrap();
    source(root.path(), 10_000, true);
    let mut child = command(root.path(), "interrupted", false)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let began = Instant::now();
    let mut pinned = false;
    while began.elapsed() < Duration::from_secs(15) {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        let path = database(root.path(), "interrupted");
        if path.is_file() {
            // A separate read-only Python process sees a committed cursor; no
            // mutation or SQL fixture trigger is added to the importing process.
            let observation = Command::new("python3")
                .env_clear()
                .args([
                    "-I",
                    "-c",
                    r#"import sqlite3,sys,json
try:
 c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True,timeout=.05)
 rows=c.execute("SELECT value FROM daemon_config WHERE key LIKE 'import:%'").fetchall()
 print(json.dumps(any(json.loads(r[0]).get('task') is not None for r in rows)))
except sqlite3.Error: print('false')"#,
                ])
                .arg(path)
                .output()
                .unwrap();
            if observation.status.success() && observation.stdout == b"true\n" {
                pinned = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    // Always reap the child before an assertion can unwind this fixture.
    let killed = child.kill();
    let output = child.wait_with_output().unwrap();
    assert!(
        pinned,
        "no committed staged prefix observed; {output:?}; kill={killed:?}"
    );
    assert!(killed.is_ok(), "{killed:?}");
    assert!(!output.status.success());
    let partial = snapshot(root.path(), "interrupted");
    assert!(partial["manifest"].as_array().unwrap().is_empty());
    assert_eq!(partial["tasks"].as_array().unwrap().len(), 1);
    assert!(!partial["task_labels"].as_array().unwrap().is_empty());
    run(root.path(), "interrupted", true);
    run(root.path(), "clean", false);
    let interrupted = snapshot(root.path(), "interrupted");
    let clean = snapshot(root.path(), "clean");
    for (table, expected) in clean.as_object().unwrap() {
        let actual = &interrupted[table];
        assert!(
            actual == expected,
            "native table {table} differs: first actual={:?}; first expected={:?}",
            (
                actual.as_array().unwrap().len(),
                actual.as_array().unwrap().first()
            ),
            (
                expected.as_array().unwrap().len(),
                expected.as_array().unwrap().first()
            )
        );
    }
    assert!(run(root.path(), "interrupted", true).is_empty());
}

/// Work evidence for the T21 hang fix. The importer's own counters are
/// deterministic row-visit counts and the only thing these tests compare;
/// elapsed time is printed for humans and never asserted. Counters are
/// process-global, so every in-process import below holds one lock.
mod work_evidence {
    use super::source;
    use orch_infra::import::work::{self, Counter};
    use std::{
        fs,
        path::Path,
        process::Command,
        sync::{Arc, Mutex, MutexGuard, atomic::AtomicBool},
        time::{Duration, Instant},
    };

    /// Tasks at 1x; 2x and 4x are exact multiples.
    const BASE_TASKS: usize = 64;
    /// A single in-process import may not outlive the E55 300 s ceiling.
    const CAP: Duration = Duration::from_secs(300);
    const STAGED_DETAIL: &str = "supported native rows retained; import unfinished: state, events, attachments, R121 and R125 are not implemented";

    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());
    fn exclusive() -> MutexGuard<'static, ()> {
        // The importer refuses to run as an agent, and a test cannot clear these
        // safely (`set_var` is unsafe and process-global).
        assert!(
            std::env::var_os("ORCH_TASK_ID").is_none()
                && std::env::var_os("ORCH_AGENT_ID").is_none(),
            "run with ORCH_TASK_ID and ORCH_AGENT_ID unset: import is an owner-only operation"
        );
        ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct Work {
        plan_rows: u64,
        prefix_rows: u64,
        accounting: u64,
        cold: u64,
    }
    fn snapshot() -> Work {
        Work {
            plan_rows: work::get(Counter::PlanRowsEncoded),
            prefix_rows: work::get(Counter::StageRowsRevisited),
            accounting: work::get(Counter::AccountingScans),
            cold: work::get(Counter::ColdTransitions),
        }
    }

    /// Work is linear when it stays within a constant per item, and no size
    /// grows faster than its size ratio. A growing-prefix rescan has a marginal
    /// cost proportional to the prefix, which the second rule catches even when
    /// its coefficient is small.
    fn linear(series: &[(usize, u64)], per_item_max: u64, fixed_max: u64) -> bool {
        series
            .iter()
            .all(|&(n, w)| w <= per_item_max * n as u64 + fixed_max)
            && series.windows(2).all(|pair| {
                let ((n1, w1), (n2, w2)) = (pair[0], pair[1]);
                w2 * n1 as u64 * 100 <= w1 * n2 as u64 * 112
            })
    }

    fn small_tasks(root: &Path, count: usize) {
        let tasks = root.join("source/.orchestry/tasks");
        fs::create_dir_all(&tasks).unwrap();
        for i in 0..count {
            let mut task = orch_core::test_support::make_task();
            task.id = format!("task_{i:05}");
            task.created_at = "2025-01-01T00:00:00.000Z".into();
            task.updated_at = task.created_at.clone();
            fs::write(
                tasks.join(format!("{}.yml", task.id)),
                serde_yaml_ng::to_string(&task).unwrap(),
            )
            .unwrap();
        }
    }

    /// The request fields and the outcome of a Task-only import are the two
    /// places a later slice that extends the operation has to adapt.
    fn request(root: &Path) -> orch_daemon::ImportRequest {
        orch_daemon::ImportRequest {
            source: root.join("source"),
            data_home: root.join("data-home"),
            data_dir: None,
            tmp_dir: root.to_owned(),
            socket: Some(root.join("socket")),
            dry_run: false,
            resume: false,
            assume_stopped: Vec::new(),
        }
    }
    fn assert_staged(outcome: &orch_daemon::ImportOutcome, at_least: u64) {
        // Templates and config are retained beside the Tasks.
        assert!(
            (
                outcome.exit_code,
                outcome.unfinished,
                outcome.imported >= at_least
            ) == (1, true, true),
            "{}",
            outcome.detail
        );
        assert_eq!(outcome.detail, STAGED_DETAIL);
    }

    /// The typed offline operation, run in this process so its counters can be read.
    fn import(root: &Path, _guard: &MutexGuard<'static, ()>) -> (orch_daemon::ImportOutcome, Work) {
        let request = request(root);
        work::reset();
        let started = Instant::now();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let cancel = Arc::new(AtomicBool::new(false));
        let outcome = runtime
            .block_on(async {
                tokio::time::timeout(CAP, orch_daemon::import_offline(request, cancel.clone()))
                    .await
            })
            .unwrap_or_else(|_| {
                cancel.store(true, std::sync::atomic::Ordering::Relaxed);
                panic!("import exceeded {CAP:?}; work so far {:?}", snapshot())
            });
        runtime.shutdown_timeout(Duration::from_secs(30));
        eprintln!(
            "T21-EVIDENCE work={:?} elapsed_ms={}",
            snapshot(),
            started.elapsed().as_millis()
        );
        (outcome, snapshot())
    }

    #[test]
    fn the_linear_rule_refuses_a_growing_prefix_rescan() {
        let sizes = [BASE_TASKS, 2 * BASE_TASKS, 4 * BASE_TASKS];
        let series = |f: fn(u64) -> u64| -> Vec<(usize, u64)> {
            sizes.iter().map(|&n| (n, f(n as u64))).collect()
        };
        assert!(linear(&series(|n| 6 * n + 3), 8, 64));
        // One whole-prefix read per Task, and the same with a smaller coefficient.
        assert!(!linear(&series(|n| n * (n + 1) / 2), 8, 64));
        assert!(!linear(&series(|n| 4 * n + (n / 8) * (n / 2)), 8, 64));
    }

    #[test]
    fn many_small_tasks_stage_with_linear_work_at_1x_2x_and_4x() {
        let guard = exclusive();
        let (mut plan, mut prefix, mut accounting, mut cold) = (vec![], vec![], vec![], vec![]);
        for tasks in [BASE_TASKS, 2 * BASE_TASKS, 4 * BASE_TASKS] {
            let root = tempfile::tempdir().unwrap();
            small_tasks(root.path(), tasks);
            let (outcome, work) = import(root.path(), &guard);
            assert_staged(&outcome, tasks as u64);
            plan.push((tasks, work.plan_rows));
            prefix.push((tasks, work.prefix_rows));
            accounting.push((tasks, work.accounting));
            cold.push((tasks, work.cold));
        }
        // Compiled once to check and once to stage, whatever the project holds.
        assert!(linear(&plan, 8, 64), "plan rows (tasks, rows) = {plan:?}");
        // No committed Task is read back while later Tasks are staged.
        assert!(
            prefix.iter().all(|&(_, rows)| rows == 0),
            "retained rows revisited (tasks, rows) = {prefix:?}"
        );
        // Project accounting and cold observation run once per invocation, not
        // once per Task: both are the same constant at every size.
        assert!(
            accounting.iter().all(|&(_, n)| n == 1),
            "project accounting scans (tasks, scans) = {accounting:?}"
        );
        assert!(
            cold.iter().all(|&(_, n)| n == 1),
            "cold transitions (tasks, count) = {cold:?}"
        );
    }

    #[test]
    fn one_task_with_many_stages_compiles_and_checks_only_linear_work() {
        let guard = exclusive();
        let (mut plan, mut prefix) = (vec![], vec![]);
        for labels in [1024usize, 2048, 4096] {
            let root = tempfile::tempdir().unwrap();
            source(root.path(), labels, false);
            let (outcome, work) = import(root.path(), &guard);
            assert_staged(&outcome, 1);
            // More than one physical transaction is needed at every size, and
            // none of them compiles the Task again or reads the prefix back.
            assert!(labels > 998);
            assert_eq!((work.accounting, work.cold), (1, 1), "labels={labels}");
            plan.push((labels, work.plan_rows));
            prefix.push((labels, work.prefix_rows));
        }
        assert!(linear(&plan, 3, 64), "plan rows (labels, rows) = {plan:?}");
        // Exactly two compiles: the resume check and the first write stage.
        let rows_per_compile: Vec<_> = plan.iter().map(|&(l, rows)| (l, rows / 2)).collect();
        assert!(
            plan.iter().all(|&(_, rows)| rows % 2 == 0)
                && rows_per_compile
                    .windows(2)
                    .all(|pair| pair[1].1 - pair[0].1 == (pair[1].0 - pair[0].0) as u64),
            "plan rows (labels, rows) = {plan:?}"
        );
        assert!(
            prefix.iter().all(|&(_, rows)| rows == 0),
            "retained rows revisited (labels, rows) = {prefix:?}"
        );
    }

    fn holder() -> orch_infra::data_dir::Holder {
        orch_infra::data_dir::Holder {
            kind: orch_infra::data_dir::LockKind::Import,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "t21 task work".into(),
        }
    }
    fn caller() -> orch_core::store::Caller {
        orch_core::store::Caller {
            project: "synthetic".into(),
            principal: orch_core::store::Principal::Owner {
                identity: "local_owner".into(),
            },
        }
    }
    fn committed(attempt: &orch_infra::sqlite::WriteAttempt) -> bool {
        attempt.outcome == orch_infra::sqlite::WriteOutcome::Committed && attempt.result.is_ok()
    }
    fn open(data: &Arc<orch_infra::data_dir::DataDir>) -> orch_infra::sqlite::SqliteStorage {
        orch_infra::sqlite::SqliteStorage::open(
            data.clone(),
            orch_infra::sqlite::StorageOptions::default(),
        )
        .unwrap()
    }

    /// Stage one transaction of a `labels`-label Task, close the writer as a
    /// crash would, and return what a resumed invocation has to commit.
    fn interrupted(
        labels: usize,
    ) -> (
        tempfile::TempDir,
        Arc<orch_infra::data_dir::DataDir>,
        String,
        orch_infra::import::ImportRow,
    ) {
        let root = tempfile::tempdir().unwrap();
        source(root.path(), labels, false);
        let source = root.path().join("source").to_string_lossy().into_owned();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (data, row) = runtime.block_on(async {
            let prepared = orch_infra::import::preflight::prepare_offline(
                root.path().join("source"),
                orch_infra::import::preflight::Options::default(),
                Arc::new(orch_infra::import::preflight::SystemProbe),
            )
            .await
            .unwrap();
            let prepared = Arc::new(prepared);
            let input = prepared.clone();
            let row = tokio::task::spawn_blocking(move || input.load_row(0))
                .await
                .unwrap()
                .unwrap();
            let data = Arc::new(
                orch_infra::data_dir::DataDir::acquire(&root.path().join("dest"), &holder())
                    .unwrap(),
            );
            let storage = open(&data);
            let (attempt, session) = storage
                .begin_import_tasks(caller(), source.clone())
                .await
                .unwrap();
            assert!(committed(&attempt));
            let mut session = session.unwrap();
            let (attempt, sealed) = storage
                .stage_import_task_in_session(&mut session, row.clone(), false)
                .await
                .unwrap();
            assert!(committed(&attempt) && !sealed, "first stage must stay open");
            drop(session);
            storage.close().await.unwrap();
            (data, row)
        });
        (root, data, source, row)
    }

    /// Rows the interrupted invocation committed for the Task, counted by an
    /// independent read-only process.
    fn committed_rows(data: &orch_infra::data_dir::DataDir) -> u64 {
        let output = Command::new("python3")
            .env_clear()
            .args([
                "-I",
                "-c",
                r#"import sqlite3,sys
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
tables=[('tasks',''),('counters'," WHERE name='position:task'"),('task_details',''),('task_blob_refs',''),('task_dependencies',''),('task_labels',''),('task_scopes','')]
print(sum(c.execute('SELECT count(*) FROM '+t+w).fetchone()[0] for t,w in tables))"#,
            ])
            .arg(data.database_path())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap()
    }

    #[test]
    fn a_resumed_task_reads_its_committed_prefix_once_whatever_stages_remain() {
        let guard = exclusive();
        let mut series = Vec::new();
        for labels in [3000usize, 6000, 9000] {
            let (_root, data, source, row) = interrupted(labels);
            let _ = &guard;
            let prefix = committed_rows(&data);
            assert!(prefix > 3 && prefix <= 998, "{prefix} rows committed");
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let work = runtime.block_on(async {
                work::reset();
                let storage = open(&data);
                let (attempt, session) = storage
                    .begin_import_tasks(caller(), source.clone())
                    .await
                    .unwrap();
                assert!(committed(&attempt));
                let mut session = session.unwrap();
                let (mut attempt, mut sealed) = storage
                    .stage_import_task_in_session(&mut session, row.clone(), false)
                    .await
                    .unwrap();
                let mut stages = 1;
                while !sealed {
                    assert!(committed(&attempt), "stage {stages} not committed");
                    (attempt, sealed) = storage
                        .continue_import_task_in_session(&mut session)
                        .await
                        .unwrap();
                    stages += 1;
                }
                assert!(committed(&attempt));
                assert!(stages >= 3, "{labels} labels staged in {stages} stages");
                storage.close().await.unwrap();
                snapshot()
            });
            series.push((labels, prefix, work));
        }
        // Whatever the interruption committed is read back exactly once,
        // however many stages follow it.
        for &(labels, prefix, work) in &series {
            assert_eq!(work.prefix_rows, prefix, "labels={labels}: {work:?}");
            // Session entry, plus the one resumed prefix: never one per stage.
            assert_eq!(work.cold, 2, "labels={labels}: {work:?}");
            assert_eq!(work.accounting, 1, "labels={labels}: {work:?}");
        }
        assert!(
            linear(
                &series
                    .iter()
                    .map(|&(l, _, w)| (l, w.plan_rows))
                    .collect::<Vec<_>>(),
                2,
                64
            ),
            "{series:?}"
        );
    }

    #[test]
    fn persistent_damage_to_a_committed_prefix_refuses_the_resumed_session() {
        let guard = exclusive();
        let _ = &guard;
        let (_root, data, source, row) = interrupted(3000);
        let script = "DELETE FROM task_labels WHERE label='label00001'";
        let output = Command::new("python3")
            .env_clear()
            .args([
                "-I",
                "-c",
                "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()",
            ])
            .arg(data.database_path())
            .arg(script)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let storage = open(&data);
            let (attempt, session) = storage
                .begin_import_tasks(caller(), source.clone())
                .await
                .unwrap();
            assert!(committed(&attempt));
            let mut session = session.unwrap();
            // The resumed invocation begins cold, so the missing row is observed.
            let (attempt, sealed) = storage
                .stage_import_task_in_session(&mut session, row.clone(), false)
                .await
                .unwrap();
            assert!(!committed(&attempt) && !sealed);
            // A refused step destroys the session: nothing more can be staged.
            assert!(
                storage
                    .continue_import_task_in_session(&mut session)
                    .await
                    .is_err()
            );
            assert!(
                storage
                    .stage_import_task_in_session(&mut session, row, false)
                    .await
                    .is_err()
            );
            storage.close().await.unwrap();
        });
    }

    /// A resumed invocation observes the project cold once, checks every sealed
    /// Task against its own rows, and replays each without a write. No step
    /// revalidates the Tasks that came before it.
    #[test]
    fn a_resumed_session_checks_each_sealed_task_once_with_linear_work() {
        let guard = exclusive();
        let _ = &guard;
        let (mut plan, mut prefix, mut accounting, mut cold) = (vec![], vec![], vec![], vec![]);
        for tasks in [BASE_TASKS, 2 * BASE_TASKS, 4 * BASE_TASKS] {
            let root = tempfile::tempdir().unwrap();
            small_tasks(root.path(), tasks);
            let source = root.path().join("source");
            let text = source.to_string_lossy().into_owned();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let work = runtime.block_on(async {
                let prepared = Arc::new(
                    orch_infra::import::preflight::prepare_offline(
                        source,
                        orch_infra::import::preflight::Options::default(),
                        Arc::new(orch_infra::import::preflight::SystemProbe),
                    )
                    .await
                    .unwrap(),
                );
                let mut rows = Vec::new();
                for index in 0..prepared.row_count() {
                    let input = prepared.clone();
                    let row = tokio::task::spawn_blocking(move || input.load_row(index))
                        .await
                        .unwrap()
                        .unwrap();
                    if matches!(row.entity, orch_core::store::Entity::Task(_)) {
                        rows.push(row);
                    }
                }
                assert_eq!(rows.len(), tasks);
                let data = Arc::new(
                    orch_infra::data_dir::DataDir::acquire(&root.path().join("dest"), &holder())
                        .unwrap(),
                );
                // The first invocation seals every small Task in one stage.
                let storage = open(&data);
                let (attempt, session) = storage
                    .begin_import_tasks(caller(), text.clone())
                    .await
                    .unwrap();
                assert!(committed(&attempt));
                let mut session = session.unwrap();
                for row in &rows {
                    let (attempt, sealed) = storage
                        .stage_import_task_in_session(&mut session, row.clone(), false)
                        .await
                        .unwrap();
                    assert!(committed(&attempt) && sealed);
                }
                drop(session);
                storage.close().await.unwrap();

                work::reset();
                let storage = open(&data);
                let (attempt, session) = storage.begin_import_tasks(caller(), text).await.unwrap();
                assert!(committed(&attempt));
                let mut session = session.unwrap();
                for check_only in [true, false] {
                    for row in &rows {
                        let (attempt, sealed) = storage
                            .stage_import_task_in_session(&mut session, row.clone(), check_only)
                            .await
                            .unwrap();
                        assert!(committed(&attempt) && sealed);
                    }
                }
                storage.close().await.unwrap();
                snapshot()
            });
            plan.push((tasks, work.plan_rows));
            prefix.push((tasks, work.prefix_rows));
            accounting.push((tasks, work.accounting));
            cold.push((tasks, work.cold));
        }
        eprintln!(
            "T21-EVIDENCE resume plan={plan:?} prefix={prefix:?} accounting={accounting:?} cold={cold:?}"
        );
        // Each sealed Task is compiled and read back once per pass, whatever
        // else the project holds.
        assert!(linear(&plan, 16, 64), "plan rows (tasks, rows) = {plan:?}");
        assert!(
            linear(&prefix, 16, 64),
            "retained rows revisited (tasks, rows) = {prefix:?}"
        );
        assert!(
            accounting.iter().all(|&(_, n)| n == 1),
            "project accounting scans (tasks, scans) = {accounting:?}"
        );
        assert!(
            cold.iter().all(|&(_, n)| n == 1),
            "cold transitions (tasks, count) = {cold:?}"
        );
    }
}
