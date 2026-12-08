//! Real offline command, independent SQLite observations and process death.
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

/// Bounded child outcomes for the real-CLI fixtures.
///
/// A failure message must say how the child ended (exit code, signal, still
/// running) and show a bounded excerpt of what it printed. Streams of a
/// spawned child go to files, never to pipes nobody reads, so a chatty child
/// cannot block on a full pipe; a message carries at most the head and tail of
/// each stream, whatever the child wrote.
pub(super) mod child {
    use std::{
        fs::{self, File},
        io::{Read, Seek, SeekFrom},
        os::unix::{
            fs::{OpenOptionsExt, PermissionsExt},
            process::ExitStatusExt,
        },
        path::Path,
        process::{Child, Command, ExitStatus, Output, Stdio},
        time::{Duration, Instant},
    };

    /// Bytes kept from the start and from the end of each stream.
    pub const EXCERPT: usize = 2048;

    fn render(head: &[u8], omitted: u64, tail: &[u8]) -> String {
        let mut text = String::from_utf8_lossy(head).into_owned();
        if omitted > 0 {
            text.push_str(&format!("\n[... {omitted} bytes omitted ...]\n"));
            text.push_str(&String::from_utf8_lossy(tail));
        }
        text
    }
    /// The head and tail of in-memory bytes, with the omitted count between.
    pub fn excerpt_bytes(bytes: &[u8]) -> String {
        if bytes.len() <= 2 * EXCERPT {
            return render(bytes, 0, &[]);
        }
        let tail = bytes.len() - EXCERPT;
        render(&bytes[..EXCERPT], (tail - EXCERPT) as u64, &bytes[tail..])
    }
    /// The head and tail of a file as it was when first measured, and that
    /// measured length. Reads at most `2 * EXCERPT` bytes whatever happens to
    /// the file afterwards: every read is capped by the measured length, so a
    /// writer still appending (a live child) cannot make the diagnostic grow.
    pub fn excerpt_file(path: &Path) -> (u64, String) {
        excerpt_file_after(path, || {})
    }
    /// [`excerpt_file`] with a hook that runs between measuring the file and
    /// reading it, so a test can change the file at exactly that point.
    pub fn excerpt_file_after(path: &Path, after_measure: impl FnOnce()) -> (u64, String) {
        let read = || -> std::io::Result<(u64, String)> {
            let mut file = File::open(path)?;
            let length = file.metadata()?.len();
            after_measure();
            let mut head = Vec::new();
            (&mut file)
                .take(length.min(EXCERPT as u64))
                .read_to_end(&mut head)?;
            if length <= 2 * EXCERPT as u64 {
                // The rest of the measured bytes, never past the measured end.
                (&mut file)
                    .take(length - head.len() as u64)
                    .read_to_end(&mut head)?;
                return Ok((length, render(&head, 0, &[])));
            }
            file.seek(SeekFrom::Start(length - EXCERPT as u64))?;
            let mut tail = Vec::new();
            (&mut file).take(EXCERPT as u64).read_to_end(&mut tail)?;
            Ok((length, render(&head, length - 2 * EXCERPT as u64, &tail)))
        };
        read().unwrap_or_else(|error| (0, format!("<unreadable: {error}>")))
    }
    pub fn status(status: ExitStatus) -> String {
        match (status.code(), status.signal()) {
            (Some(code), _) => format!("exit code {code}"),
            (None, Some(signal)) => format!("killed by signal {signal}"),
            (None, None) => status.to_string(),
        }
    }
    /// A bounded description of collected output: status, then both streams.
    pub fn describe(output: &Output) -> String {
        format!(
            "{}\nstdout ({} bytes):\n{}\nstderr ({} bytes):\n{}",
            status(output.status),
            output.stdout.len(),
            excerpt_bytes(&output.stdout),
            output.stderr.len(),
            excerpt_bytes(&output.stderr)
        )
    }
    /// Panics with a bounded description unless `output` has exactly `code`.
    pub fn expect_code(output: &Output, code: i32, what: &str) {
        assert_eq!(
            output.status.code(),
            Some(code),
            "{what}: {}",
            describe(output)
        );
    }

    /// A running child whose streams are files, killed and reaped on drop.
    pub struct Captured {
        child: Child,
        dir: tempfile::TempDir,
        exited: Option<ExitStatus>,
    }
    impl Captured {
        pub fn spawn(mut command: Command) -> Self {
            let dir = tempfile::tempdir().unwrap();
            // Owner-only whatever the umask or the shared temporary root.
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
            let capture = |name: &str| {
                fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(dir.path().join(name))
                    .unwrap()
            };
            command
                .stdin(Stdio::null())
                .stdout(capture("stdout"))
                .stderr(capture("stderr"));
            let child = command.spawn().unwrap();
            Self {
                child,
                dir,
                exited: None,
            }
        }
        /// The exit status once the child has ended on its own or been killed.
        pub fn exited(&mut self) -> Option<ExitStatus> {
            if self.exited.is_none() {
                self.exited = self.child.try_wait().unwrap();
            }
            self.exited
        }
        pub fn describe(&mut self) -> String {
            let state = self
                .exited()
                .map_or_else(|| "still running".to_owned(), status);
            let (stdout_bytes, stdout) = excerpt_file(&self.dir.path().join("stdout"));
            let (stderr_bytes, stderr) = excerpt_file(&self.dir.path().join("stderr"));
            format!(
                "{state}\nstdout ({stdout_bytes} bytes):\n{stdout}\nstderr ({stderr_bytes} bytes):\n{stderr}"
            )
        }
        /// The child's process id, for tests of cleanup.
        pub fn id(&self) -> u32 {
            self.child.id()
        }
        /// The private directory holding the captured streams.
        pub fn capture_dir(&self) -> &Path {
            self.dir.path()
        }
        /// Kills the child if it still runs, reaps it and returns its status.
        pub fn kill(&mut self) -> ExitStatus {
            if self.exited.is_none() {
                self.child.kill().unwrap();
                self.exited = Some(self.child.wait().unwrap());
            }
            self.exited.unwrap()
        }
        /// Polls `probe` until it returns a witness. An exit of the child
        /// before the witness, and the deadline, are errors that carry the
        /// elapsed time and the child's bounded outcome. A witness is accepted
        /// only inside the deadline: an expired deadline is refused before the
        /// probe runs, and a probe that returns after the deadline passed
        /// during it is refused too.
        pub fn watch<T>(
            &mut self,
            deadline: Duration,
            pause: Duration,
            probe: impl FnMut() -> Option<T>,
        ) -> Result<T, String> {
            let began = Instant::now();
            self.watch_by(deadline, pause, || began.elapsed(), probe)
        }
        /// [`Self::watch`] against an explicit clock reading the time elapsed
        /// since the watch began, so a test can place the deadline exactly.
        pub fn watch_by<T>(
            &mut self,
            deadline: Duration,
            pause: Duration,
            mut elapsed: impl FnMut() -> Duration,
            mut probe: impl FnMut() -> Option<T>,
        ) -> Result<T, String> {
            loop {
                if self.exited().is_some() {
                    return Err(format!(
                        "child exited by itself {:?} in, before the witness: {}",
                        elapsed(),
                        self.describe()
                    ));
                }
                let before = elapsed();
                if before >= deadline {
                    return Err(format!(
                        "no witness within {deadline:?} (elapsed {before:?}); child: {}",
                        self.describe()
                    ));
                }
                if let Some(witness) = probe() {
                    let after = elapsed();
                    if after >= deadline {
                        return Err(format!(
                            "witness arrived after the {deadline:?} deadline (elapsed {after:?}); child: {}",
                            self.describe()
                        ));
                    }
                    return Ok(witness);
                }
                std::thread::sleep(pause);
            }
        }
    }
    impl Drop for Captured {
        fn drop(&mut self) {
            if self.exited.is_none() {
                let _ = self.child.kill();
                let _ = self.child.wait();
            }
        }
    }
}

pub(super) fn command(root: &Path, destination: &str, resume: bool) -> Command {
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
        .env("ORCH_DATA_HOME", root.join(format!("{destination}-home")))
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
    assert!(
        result.status.success(),
        "query: {}",
        child::describe(&result)
    );
    serde_json::from_slice(&result.stdout)
        .unwrap_or_else(|error| panic!("query json: {error}: {}", child::describe(&result)))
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
    child::expect_code(&output, 0, "import");
    let value: Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("import json: {error}: {}", child::describe(&output)));
    assert_eq!(value["unfinished"], false, "{}", child::describe(&output));
    if !resume {
        assert_eq!(value["preflight"]["counts"]["tasks"], 1);
    } else {
        assert!(value["preflight"].is_null() || value["preflight"]["counts"]["tasks"] == 1);
    }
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
    let mut importer = child::Captured::spawn(command(root.path(), "interrupted", false));
    let path = database(root.path(), "interrupted");
    // The witness is a committed staged cursor seen by a separate read-only
    // Python process; no mutation or SQL fixture trigger is added to the
    // importing process. A child that ends first, or no witness in time, fails
    // with the child's exit status and a bounded excerpt of its output.
    importer
        .watch(Duration::from_secs(15), Duration::from_millis(1), || {
            if !path.is_file() {
                return None;
            }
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
                .arg(&path)
                .output()
                .unwrap();
            (observation.status.success() && observation.stdout == b"true\n").then_some(())
        })
        .unwrap_or_else(|failure| panic!("no committed staged prefix observed: {failure}"));
    let interruption = importer.kill();
    assert!(
        !interruption.success(),
        "interrupted import: {}",
        importer.describe()
    );
    let partial = snapshot(root.path(), "interrupted");
    assert!(partial["manifest"].as_array().unwrap().is_empty());
    assert_eq!(partial["tasks"].as_array().unwrap().len(), 1);
    assert!(!partial["task_labels"].as_array().unwrap().is_empty());
    run(root.path(), "interrupted", true);
    fs::remove_file(root.path().join("source/.orch-project")).unwrap();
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
            confirm_preapproval: false,
            assume_stopped: Vec::new(),
            memory_limit: None,
        }
    }
    fn assert_staged(outcome: &orch_daemon::ImportOutcome, at_least: u64) {
        // Templates and config are retained beside the Tasks.
        assert!(
            (
                outcome.exit_code,
                outcome.unfinished,
                outcome.imported >= at_least
            ) == (0, false, true),
            "{}",
            outcome.detail
        );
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
        // Initial validation, first staging and final source validation each
        // compile a three-row plan. Only the final pass revisits retained rows.
        assert!(linear(&plan, 9, 0), "plan rows (tasks, rows) = {plan:?}");
        assert!(
            plan.iter().all(|&(tasks, rows)| rows == 9 * tasks as u64),
            "plan rows (tasks, rows) = {plan:?}"
        );
        assert!(linear(&prefix, 3, 0), "retained rows = {prefix:?}");
        assert!(
            prefix.iter().all(|&(tasks, rows)| rows == 3 * tasks as u64),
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
            // none of the continuation stages compiles the Task again or reads
            // the prefix back. Final source validation checks the retained Task.
            assert!(labels > 998);
            assert_eq!((work.accounting, work.cold), (1, 1), "labels={labels}");
            plan.push((labels, work.plan_rows));
            prefix.push((labels, work.prefix_rows));
        }
        assert!(linear(&plan, 3, 9), "plan rows (labels, rows) = {plan:?}");
        // Three compiles of labels+3 rows: initial validation, first staging and
        // final source validation. Only the final pass reads the retained rows.
        assert!(
            plan.iter()
                .all(|&(labels, rows)| rows == 3 * (labels as u64 + 3)),
            "plan rows (labels, rows) = {plan:?}"
        );
        assert!(linear(&prefix, 1, 3), "retained rows = {prefix:?}");
        assert!(
            prefix
                .iter()
                .all(|&(labels, rows)| rows == labels as u64 + 3),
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
        assert!(linear(&plan, 6, 0), "plan rows (tasks, rows) = {plan:?}");
        assert!(
            plan.iter().all(|&(tasks, rows)| rows == 6 * tasks as u64),
            "plan rows (tasks, rows) = {plan:?}"
        );
        assert!(
            prefix.iter().all(|&(tasks, rows)| rows == 6 * tasks as u64),
            "retained rows revisited (tasks, rows) = {prefix:?}"
        );
        assert!(
            linear(&prefix, 6, 0),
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

/// The failure diagnostics of the real-CLI fixtures, proven on small real
/// children (`sh`): they must name how the child ended, stay bounded however
/// much the child writes, and never leave a chatty child blocked on a pipe.
mod child_outcome_tests {
    use super::child::{self, Captured, EXCERPT};
    use std::{
        cell::Cell,
        fs,
        os::unix::{fs::PermissionsExt, process::ExitStatusExt},
        path::Path,
        process::Command,
        time::Duration,
    };

    const LONG: Duration = Duration::from_secs(30);
    const PAUSE: Duration = Duration::from_millis(1);
    // Generous bound for one message: both excerpts, markers and framing.
    const MESSAGE_LIMIT: usize = 4 * EXCERPT + 1024;

    fn shell(script: &str) -> Command {
        let mut command = Command::new("/bin/sh");
        command.env_clear().args(["-c", script]);
        command
    }

    #[test]
    fn a_child_that_exits_before_the_witness_is_reported_with_its_exit_code_and_stderr() {
        let mut child = Captured::spawn(shell("echo from-stdout; echo from-stderr >&2; exit 3"));
        let failure = child.watch(LONG, PAUSE, || None::<()>).unwrap_err();
        assert!(failure.contains("exited by itself"), "{failure}");
        assert!(failure.contains("exit code 3"), "{failure}");
        assert!(failure.contains("from-stdout"), "{failure}");
        assert!(failure.contains("from-stderr"), "{failure}");
    }

    #[test]
    fn a_child_killed_by_a_signal_is_reported_by_signal_number() {
        let mut child = Captured::spawn(shell("kill -9 $$"));
        let failure = child.watch(LONG, PAUSE, || None::<()>).unwrap_err();
        assert!(failure.contains("killed by signal 9"), "{failure}");
    }

    #[test]
    fn a_child_that_outlives_the_deadline_is_reported_still_running_with_the_elapsed_time() {
        let mut child = Captured::spawn(shell("exec sleep 120"));
        let failure = child
            .watch(Duration::from_millis(30), PAUSE, || None::<()>)
            .unwrap_err();
        assert!(failure.contains("no witness within 30ms"), "{failure}");
        assert!(failure.contains("elapsed"), "{failure}");
        assert!(failure.contains("still running"), "{failure}");
        assert_eq!(child.kill().signal(), Some(9));
    }

    #[test]
    fn a_witness_is_returned_while_the_child_runs_and_the_child_is_then_killed() {
        let mut child = Captured::spawn(shell("exec sleep 120"));
        let mut polls = 0;
        let witness = child.watch(LONG, PAUSE, || {
            polls += 1;
            (polls == 3).then_some("seen")
        });
        assert_eq!(witness, Ok("seen"));
        assert!(child.exited().is_none());
        assert_eq!(child.kill().signal(), Some(9));
    }

    #[test]
    fn a_child_writing_megabytes_to_both_streams_neither_stalls_nor_floods_the_message() {
        // Three MB on each stream is far over any pipe buffer: a child whose
        // streams were pipes nobody reads would block here and never exit.
        let mut child = Captured::spawn(shell(
            "yes out | head -c 3000000; yes err | head -c 3000000 >&2; exit 4",
        ));
        let failure = child.watch(LONG, PAUSE, || None::<()>).unwrap_err();
        assert!(
            failure.contains("exit code 4"),
            "child stalled or ended otherwise"
        );
        assert!(
            failure.contains("stdout (3000000 bytes)"),
            "{}",
            &failure[..200]
        );
        assert!(
            failure.contains("stderr (3000000 bytes)"),
            "{}",
            &failure[..200]
        );
        assert!(failure.contains("bytes omitted"));
        assert!(failure.len() < MESSAGE_LIMIT, "{} bytes", failure.len());
    }

    #[test]
    fn an_excerpt_keeps_the_head_and_tail_of_a_long_stream_and_omits_the_middle() {
        let mut bytes = vec![b'a'; EXCERPT];
        bytes.extend(vec![b'M'; 5000]);
        bytes.extend(vec![b'z'; EXCERPT]);
        let text = child::excerpt_bytes(&bytes);
        assert!(text.starts_with(&"a".repeat(EXCERPT)));
        assert!(text.ends_with(&"z".repeat(EXCERPT)));
        assert!(text.contains("[... 5000 bytes omitted ...]"));
        assert!(!text.contains('M'));
    }

    #[test]
    fn an_excerpt_of_a_stream_at_the_limit_is_returned_whole() {
        let bytes = vec![b'q'; 2 * EXCERPT];
        assert_eq!(child::excerpt_bytes(&bytes), "q".repeat(2 * EXCERPT));
        assert_eq!(child::excerpt_bytes(b""), "");
    }

    #[test]
    fn a_collected_output_is_described_with_status_and_both_bounded_streams() {
        let output = shell("yes o | head -c 100000; echo e >&2; exit 2")
            .output()
            .unwrap();
        let text = child::describe(&output);
        assert!(text.starts_with("exit code 2"), "{}", &text[..40]);
        assert!(text.contains("stderr (2 bytes):\ne\n"));
        assert!(text.contains("stdout (100000 bytes)"));
        assert!(text.len() < MESSAGE_LIMIT, "{} bytes", text.len());
    }

    #[test]
    fn an_unexpected_exit_code_panics_with_the_bounded_outcome() {
        let output = shell("echo boom >&2; exit 9").output().unwrap();
        let panic =
            std::panic::catch_unwind(|| child::expect_code(&output, 0, "probe")).unwrap_err();
        let message = panic.downcast_ref::<String>().unwrap();
        assert!(message.contains("probe"), "{message}");
        assert!(message.contains("exit code 9"), "{message}");
        assert!(message.contains("boom"), "{message}");
    }

    // Deadline contract, on a scripted clock (no real waiting): the probe's
    // own side effects move the clock, so each case pins one control path.
    const DEADLINE: Duration = Duration::from_secs(10);

    #[test]
    fn a_witness_inside_the_deadline_is_accepted_on_a_scripted_clock() {
        let now = Cell::new(Duration::ZERO);
        let mut child = Captured::spawn(shell("exec sleep 120"));
        let witness = child.watch_by(
            DEADLINE,
            Duration::ZERO,
            || now.get(),
            || {
                now.set(DEADLINE - Duration::from_millis(1));
                Some("seen")
            },
        );
        assert_eq!(witness, Ok("seen"));
    }

    #[test]
    fn an_expired_deadline_is_refused_before_a_ready_probe_runs() {
        let now = Cell::new(Duration::ZERO);
        let probed = Cell::new(0);
        let mut child = Captured::spawn(shell("exec sleep 120"));
        // A zero deadline is expired on entry, even though the probe would
        // succeed at once.
        let failure = child
            .watch_by(
                Duration::ZERO,
                Duration::ZERO,
                || now.get(),
                || {
                    probed.set(probed.get() + 1);
                    Some("late")
                },
            )
            .unwrap_err();
        assert_eq!(probed.get(), 0, "probe ran after the deadline: {failure}");
        assert!(failure.contains("no witness within 0ns"), "{failure}");
    }

    #[test]
    fn a_poll_resumed_after_the_deadline_is_refused_without_probing_again() {
        let now = Cell::new(Duration::ZERO);
        let probed = Cell::new(0);
        let mut child = Captured::spawn(shell("exec sleep 120"));
        // The first probe finds nothing, then the scheduler stalls the
        // watcher past the deadline; the resumed poll would find a witness.
        let failure = child
            .watch_by(
                DEADLINE,
                Duration::ZERO,
                || now.get(),
                || {
                    probed.set(probed.get() + 1);
                    if probed.get() == 1 {
                        now.set(DEADLINE + Duration::from_secs(1));
                        None
                    } else {
                        Some("late")
                    }
                },
            )
            .unwrap_err();
        assert_eq!(probed.get(), 1, "resumed poll still probed: {failure}");
        assert!(failure.contains("no witness within 10s"), "{failure}");
        assert!(failure.contains("still running"), "{failure}");
    }

    #[test]
    fn a_probe_that_returns_a_witness_after_crossing_the_deadline_is_refused() {
        let now = Cell::new(Duration::ZERO);
        let mut child = Captured::spawn(shell("exec sleep 120"));
        let failure = child
            .watch_by(
                DEADLINE,
                Duration::ZERO,
                || now.get(),
                || {
                    now.set(DEADLINE);
                    Some("too-late")
                },
            )
            .unwrap_err();
        assert!(failure.contains("witness arrived after"), "{failure}");
        assert!(failure.contains("elapsed 10s"), "{failure}");
    }

    #[test]
    fn a_child_that_exited_wins_over_an_expired_deadline_in_the_report() {
        let now = Cell::new(DEADLINE * 2);
        let mut child = Captured::spawn(shell("echo gone >&2; exit 5"));
        while child.exited().is_none() {
            std::thread::yield_now();
        }
        let failure = child
            .watch_by(DEADLINE, Duration::ZERO, || now.get(), || None::<()>)
            .unwrap_err();
        assert!(failure.contains("exited by itself"), "{failure}");
        assert!(failure.contains("exit code 5"), "{failure}");
    }

    // Bounded capture of a file a live child still appends to.
    fn grow(path: &Path, bytes: usize) -> impl FnOnce() + '_ {
        move || {
            use std::io::Write;
            fs::OpenOptions::new()
                .append(true)
                .open(path)
                .unwrap()
                .write_all(&vec![b'Q'; bytes])
                .unwrap();
        }
    }

    #[test]
    fn a_small_file_appended_after_it_was_measured_is_read_only_to_its_measured_length() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        fs::write(&path, vec![b'a'; 100]).unwrap();
        let (length, text) = child::excerpt_file_after(&path, grow(&path, 1_000_000));
        assert_eq!(length, 100);
        assert_eq!(text, "a".repeat(100));
    }

    #[test]
    fn a_file_exactly_at_the_whole_excerpt_limit_ignores_bytes_appended_after_measuring() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        fs::write(&path, vec![b'a'; 2 * EXCERPT]).unwrap();
        let (length, text) = child::excerpt_file_after(&path, grow(&path, 1_000_000));
        assert_eq!(length as usize, 2 * EXCERPT);
        assert_eq!(text, "a".repeat(2 * EXCERPT));
    }

    #[test]
    fn a_long_file_appended_after_it_was_measured_keeps_its_measured_head_and_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        let mut bytes = vec![b'a'; EXCERPT];
        bytes.extend(vec![b'M'; EXCERPT]);
        bytes.extend(vec![b'z'; EXCERPT]);
        fs::write(&path, &bytes).unwrap();
        let (length, text) = child::excerpt_file_after(&path, grow(&path, 1_000_000));
        assert_eq!(length as usize, 3 * EXCERPT);
        assert!(text.starts_with(&"a".repeat(EXCERPT)), "head");
        assert!(text.ends_with(&"z".repeat(EXCERPT)), "tail");
        assert!(text.contains(&format!("[... {EXCERPT} bytes omitted ...]")));
        assert!(!text.contains('Q'));
    }

    #[test]
    fn a_file_truncated_after_it_was_measured_gives_a_bounded_excerpt_not_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out");
        fs::write(&path, vec![b'a'; 3 * EXCERPT]).unwrap();
        let (length, text) = child::excerpt_file_after(&path, || {
            fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(10)
                .unwrap();
        });
        assert_eq!(length as usize, 3 * EXCERPT);
        assert!(!text.contains("unreadable"), "{text}");
        assert!(text.len() < MESSAGE_LIMIT, "{} bytes", text.len());
    }

    #[test]
    fn an_unreadable_capture_reports_itself_instead_of_panicking() {
        let (length, text) = child::excerpt_file(Path::new("/nonexistent/capture"));
        assert_eq!(length, 0);
        assert!(text.starts_with("<unreadable: "), "{text}");
    }

    #[test]
    fn a_timeout_report_of_a_child_still_flooding_its_streams_stays_bounded_and_the_child_is_reaped()
     {
        // The child never stops writing to both streams, so the files grow
        // while the report is read. The report must stay under the same bound.
        let mut child = Captured::spawn(shell(
            "while :; do echo xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; \
             echo yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy >&2; done",
        ));
        let failure = child
            .watch(Duration::from_millis(100), PAUSE, || None::<()>)
            .unwrap_err();
        assert!(failure.contains("no witness within 100ms"), "{failure}");
        assert!(failure.len() < MESSAGE_LIMIT, "{} bytes", failure.len());
        assert_eq!(child.kill().signal(), Some(9));
    }

    // Cleanup.
    fn gone(pid: u32) -> bool {
        !Path::new(&format!("/proc/{pid}")).exists()
    }

    #[test]
    fn dropping_a_watched_child_after_a_timeout_kills_and_reaps_it() {
        let mut child = Captured::spawn(shell("exec sleep 120"));
        let pid = child.id();
        child
            .watch(Duration::from_millis(20), PAUSE, || None::<()>)
            .unwrap_err();
        assert!(!gone(pid), "child should still run before the drop");
        drop(child);
        assert!(gone(pid), "child {pid} survived or was left a zombie");
    }

    #[test]
    fn dropping_a_child_that_already_exited_on_its_own_is_clean() {
        let mut child = Captured::spawn(shell("exit 0"));
        while child.exited().is_none() {
            std::thread::yield_now();
        }
        let pid = child.id();
        drop(child);
        assert!(gone(pid));
    }

    #[test]
    fn captures_are_private_to_the_owner() {
        let child = Captured::spawn(shell("echo secret; echo secret >&2"));
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(child.capture_dir()), 0o700);
        assert_eq!(mode(&child.capture_dir().join("stdout")), 0o600);
        assert_eq!(mode(&child.capture_dir().join("stderr")), 0o600);
    }
}
