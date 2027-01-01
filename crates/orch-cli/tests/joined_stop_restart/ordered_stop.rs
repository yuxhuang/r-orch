//! A kill on either side of the first publication of the stop record (SP-4),
//! the order of a stop as it is seen from outside (SP-5), and a clean stop that
//! exits 0 and names no run (R139).
//!
//! The daemon is held at the publication by `stop_record_gate.c`, preloaded
//! into it, so that the kill and the observations do not depend on timing.
//!
//! The `publication_*`, `lost_*`, `gap_*`, `clean_*` tests judge the checks
//! alone. The `gate_*` tests judge the gate on a helper of their own, which is
//! not a daemon. Every other test runs in hosted CI only.
//!
//! Not observable from outside, and so not claimed here: that the numbers are
//! taken after the writer's last transaction; the order between writer end,
//! survivor reports, reads and storage close; the deadlines inside the 20 s
//! bound; and a `shutting_down` reply, since an idle connection is closed soon
//! after a stop begins.

use super::*;
use orch_infra::data_dir::DataDirError;

const GATE_SOURCE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/stop_record_gate.c");
const REACHED: &str = "gate-reached";
const RELEASE: &str = "gate-release";
/// The gate's mode that holds before the rename and then again after it, and
/// the markers of the second hold.
const BOTH: &str = "both";
const REACHED_SECOND: &str = "gate-reached-after";
const RELEASE_SECOND: &str = "gate-release-after";
const RECORD_NAME: &str = "events-at-stop";
const SCRATCH_PREFIX: &str = "events-at-stop.tmp-";
/// A release of the write lock that is well inside the 11 s drain.
const EARLY_RELEASE: Duration = Duration::from_secs(3);
/// The exit status of a client that finds no daemon.
const NO_DAEMON: i32 = 7;

// ── the checks ────────────────────────────────────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Before,
    After,
}

impl Side {
    fn name(self) -> &'static str {
        match self {
            Side::Before => "before",
            Side::After => "after",
        }
    }
}

/// What `spool/` holds of the stop record: the published file and every scratch
/// file, by content.
#[derive(Debug, Default)]
struct Spool {
    record: Option<String>,
    scratch: Vec<String>,
}

/// The one file that holds the stop's ranges on `side` of the rename: before
/// it a single scratch file and no record, after it the record and no scratch.
fn published_on(side: Side, spool: &Spool) -> Result<&str, String> {
    match (side, spool.record.as_deref(), spool.scratch.as_slice()) {
        (Side::Before, None, [scratch]) => Ok(scratch),
        (Side::After, Some(record), []) => Ok(record),
        (_, record, scratch) => Err(format!(
            "{} the rename: record present {}, {} scratch files",
            side.name(),
            record.is_some(),
            scratch.len()
        )),
    }
}

/// With the write lock held from before group 2 was printed, the stop proves
/// missing exactly one range: it starts right above the last stored number and
/// reaches at least the last line that was printed.
fn check_lost(spans: &[(u64, u64)], stored: u64, printed_through: u64) -> Result<(), String> {
    match spans {
        [(first, last)] if *first == stored + 1 && *last >= printed_through => Ok(()),
        _ => Err(format!(
            "ranges {spans:?} are not the one range above {stored} through {printed_through}"
        )),
    }
}

/// One gap for each recorded range and no other gap.
fn check_gaps(gaps: &[Gap], spans: &[(u64, u64)]) -> Result<(), String> {
    let expected: Vec<Gap> = spans
        .iter()
        .map(|&(first, last)| (first - 1, last - first + 1))
        .collect();
    if gaps == expected {
        Ok(())
    } else {
        Err(format!("gaps {gaps:?}, expected {expected:?}"))
    }
}

/// A clean stop: exit status 0 and no line that reports lost output, of any run.
fn check_clean(code: Option<i32>, stderr: &str) -> Result<(), String> {
    let reports: Vec<&str> = stderr
        .lines()
        .filter(|line| LOSS_REPORTS.iter().any(|report| line.contains(report)))
        .collect();
    if code == Some(0) && reports.is_empty() {
        Ok(())
    } else {
        Err(format!("exit status {code:?}, loss reports {reports:?}"))
    }
}

fn spool_of(record: Option<&str>, scratch: &[&str]) -> Spool {
    Spool {
        record: record.map(str::to_owned),
        scratch: scratch.iter().map(|&text| text.to_owned()).collect(),
    }
}

#[test]
fn publication_accepts_the_file_that_holds_the_ranges_on_each_side() {
    let before = spool_of(None, &["ranges"]);
    let after = spool_of(Some("ranges"), &[]);
    assert_eq!(
        (
            published_on(Side::Before, &before),
            published_on(Side::After, &after)
        ),
        (Ok("ranges"), Ok("ranges"))
    );
}

#[test]
fn publication_refuses_a_record_that_is_visible_before_the_rename() {
    let spool = spool_of(Some("ranges"), &["ranges"]);
    assert_eq!(
        published_on(Side::Before, &spool),
        Err("before the rename: record present true, 1 scratch files".to_owned())
    );
}

#[test]
fn publication_refuses_a_missing_scratch_before_the_rename() {
    assert_eq!(
        published_on(Side::Before, &Spool::default()),
        Err("before the rename: record present false, 0 scratch files".to_owned())
    );
}

#[test]
fn publication_refuses_a_missing_record_after_the_rename() {
    let spool = spool_of(None, &["ranges"]);
    assert_eq!(
        published_on(Side::After, &spool),
        Err("after the rename: record present false, 1 scratch files".to_owned())
    );
}

#[test]
fn lost_accepts_one_range_from_above_the_stored_rows_through_the_last_line() {
    assert_eq!(check_lost(&[(6, 10)], 5, 10), Ok(()));
}

#[test]
fn lost_refuses_a_range_that_starts_elsewhere_ends_early_or_is_split() {
    let overlapping = check_lost(&[(5, 10)], 5, 10).is_err();
    let short = check_lost(&[(6, 9)], 5, 10).is_err();
    let split = check_lost(&[(6, 7), (9, 10)], 5, 10).is_err();
    let none = check_lost(&[], 5, 10).is_err();
    assert_eq!((overlapping, short, split, none), (true, true, true, true));
}

#[test]
fn gap_check_accepts_one_gap_for_each_range() {
    assert_eq!(check_gaps(&[(5, 5)], &[(6, 10)]), Ok(()));
}

#[test]
fn gap_check_refuses_a_missing_a_repeated_and_a_shifted_gap() {
    let missing = check_gaps(&[], &[(6, 10)]).is_err();
    let repeated = check_gaps(&[(5, 5), (5, 5)], &[(6, 10)]).is_err();
    let shifted = check_gaps(&[(6, 5)], &[(6, 10)]).is_err();
    assert_eq!((missing, repeated, shifted), (true, true, true));
}

#[test]
fn clean_accepts_a_zero_exit_without_a_loss_report() {
    assert_eq!(
        check_clean(Some(0), "INFO run started run=run_mine"),
        Ok(())
    );
}

#[test]
fn clean_refuses_a_failed_exit_and_a_signalled_one() {
    let failed = check_clean(Some(1), "").is_err();
    let signalled = check_clean(None, "").is_err();
    assert_eq!((failed, signalled), (true, true));
}

#[test]
fn clean_refuses_each_loss_report_even_with_a_zero_exit() {
    let refused =
        LOSS_REPORTS.map(|report| check_clean(Some(0), &format!("WARN x: {report}")).is_err());
    assert_eq!(refused, [true; 3]);
}

// ── the gate ──────────────────────────────────────────────────────────────

/// Compile the gate into `dir` with `compiler`. It runs in a group of its own,
/// which is gone when this returns, and is ended where it outlasts `within`.
pub(super) fn compile_gate(
    mut compiler: Command,
    dir: &Path,
    within: Duration,
) -> Result<PathBuf, String> {
    let library = dir.join("stop_record_gate.so");
    let errors = dir.join("stop_record_gate.err");
    compiler
        .args(["-shared", "-fPIC", "-Wall", "-Wextra", "-Werror", "-o"])
        .arg(&library)
        .arg(GATE_SOURCE)
        .arg("-ldl")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(fs::File::create(&errors).expect("the compiler's error file"));
    match OwnedGroup::start(compiler).finish(within) {
        None => Err(format!("the compiler did not end in {within:?}")),
        Some(status) if !status.success() => Err(format!(
            "{status}: {}",
            fs::read_to_string(&errors).unwrap_or_default()
        )),
        Some(_) => Ok(library),
    }
}

fn build_gate(dir: &Path) -> PathBuf {
    compile_gate(Command::new("cc"), dir, CALL).expect("compile the gate")
}

/// A helper that makes one `renameat` of `from` to `to` in `dir` under the
/// gate. It is a script of its own and not a daemon.
fn gated_rename(dir: &Path, library: &Path, mode: &str, from: &str, to: &str) -> Command {
    let script = r#"
import os, sys
d = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY)
os.rename(sys.argv[2], sys.argv[3], src_dir_fd=d, dst_dir_fd=d)
"#;
    let mut command = Command::new("/usr/bin/python3");
    command
        .env_clear()
        .env("HOME", dir)
        .env("TMPDIR", dir)
        .env("LD_PRELOAD", library)
        .env("STOP_GATE_DIR", dir)
        .env("STOP_GATE_SIDE", mode)
        .args(["-I", "-c", script])
        .arg(dir)
        .args([from, to])
        .stdin(Stdio::null())
        .stdout(Stdio::null());
    command
}

/// Which of the two names exist at each hold of a publication that the gate
/// holds in `mode`, and once the helper has ended. `holds` names the markers of
/// each hold.
fn names_at_the_gate(mode: &str, holds: &[(&str, &str)]) -> Vec<(bool, bool)> {
    let dir = native::scratch("gate-");
    let library = build_gate(dir.path());
    let scratch = dir.path().join("events-at-stop.tmp-synthetic");
    let record = dir.path().join(RECORD_NAME);
    fs::write(&scratch, "synthetic").expect("write the scratch file");
    let helper = OwnedGroup::start(gated_rename(
        dir.path(),
        &library,
        mode,
        "events-at-stop.tmp-synthetic",
        RECORD_NAME,
    ));
    assert_eq!(
        getpgid(Some(helper.pid())),
        Ok(helper.pid()),
        "the helper has no group of its own"
    );
    let mut names = Vec::new();
    for (reached, release) in holds {
        wait_for(CALL, "the rename to reach the gate", || {
            dir.path().join(reached).exists().then_some(())
        });
        // Long enough for an unheld rename and exit to have happened.
        std::thread::sleep(Duration::from_millis(200));
        assert!(helper.running(), "the gate did not hold");
        names.push((scratch.exists(), record.exists()));
        fs::write(dir.path().join(release), "").expect("release the gate");
    }
    let status = helper.finish(CALL).expect("the released helper to end");
    assert!(status.success(), "the helper failed: {status}");
    names.push((scratch.exists(), record.exists()));
    names
}

#[test]
fn gate_holds_a_publication_before_the_record_has_its_name() {
    assert_eq!(
        names_at_the_gate(Side::Before.name(), &[(REACHED, RELEASE)]),
        [(true, false), (false, true)]
    );
}

#[test]
fn gate_holds_a_publication_after_the_record_has_its_name() {
    assert_eq!(
        names_at_the_gate(Side::After.name(), &[(REACHED, RELEASE)]),
        [(false, true), (false, true)]
    );
}

#[test]
fn gate_holds_a_publication_on_each_side_in_turn() {
    let holds = [(REACHED, RELEASE), (REACHED_SECOND, RELEASE_SECOND)];
    assert_eq!(
        names_at_the_gate(BOTH, &holds),
        [(true, false), (false, true), (false, true)]
    );
}

#[test]
fn gate_passes_every_rename_that_is_not_a_publication() {
    let dir = native::scratch("gate-");
    let library = build_gate(dir.path());
    let passed = [
        ("events-at-stop.tmp-synthetic", "another-name"),
        ("another-source", RECORD_NAME),
    ]
    .map(|(from, to)| {
        fs::write(dir.path().join(from), "synthetic").expect("write the source");
        let command = gated_rename(dir.path(), &library, Side::Before.name(), from, to);
        let ended = OwnedGroup::start(command).finish(CALL);
        ended.is_some_and(|status| status.success()) && dir.path().join(to).exists()
    });
    assert_eq!(
        (passed, dir.path().join(REACHED).exists()),
        ([true, true], false)
    );
}

// ── the held stop ─────────────────────────────────────────────────────────

/// A run whose daemon is held at the first publication of its stop record,
/// while another writer's lock keeps group 2 from being stored.
struct AtPublication {
    // The lock holder ends before the scene's folders go.
    lock: WriteLock,
    scene: Scene,
    side: Side,
    lineage: String,
    project: String,
    /// The highest number stored before the lock was taken.
    stored: u64,
    asked: Instant,
}

fn data_lock_held(root: &Path) -> bool {
    match DataDir::acquire_existing(
        &native::data_dir(root),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "data lock probe".into(),
        },
    ) {
        Ok(_) => false,
        Err(DataDirError::Held(_)) => true,
        Err(error) => panic!("probe the data lock: {error}"),
    }
}

impl AtPublication {
    fn stop(side: Side) -> AtPublication {
        AtPublication::stop_in(side.name(), side)
    }

    /// Stop under the gate in `mode`, whose first hold is on `side`.
    fn stop_in(mode: &str, side: Side) -> AtPublication {
        let scene = Scene::start_with(|sandbox, start| {
            let library = build_gate(sandbox.short_dir());
            start
                .env("LD_PRELOAD", library)
                .env("STOP_GATE_DIR", sandbox.short_dir())
                .env("STOP_GATE_SIDE", mode);
        });
        let (lineage, project) = scene.identity();
        assert_eq!(scene.record(), None, "a record is there before the stop");
        let lock = WriteLock::take(&scene);
        // Read under the lock, so that no later commit can raise it.
        let stored = scene
            .read_rows(&scene.database(), "ro")
            .iter()
            .map(|(seq, _)| *seq)
            .max()
            .expect("group 1 is stored");
        scene.cue(2);
        scene.wait_printed(2);
        std::thread::sleep(PIPE_SETTLE);

        let asked = Instant::now();
        scene.daemon.signal(Signal::SIGTERM);
        let reached = scene.sandbox.short_dir().join(REACHED);
        while !reached.exists() {
            assert!(
                asked.elapsed() < STOP_LIMIT,
                "the stop published no record through the gate: {}",
                scene.daemon.stderr()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        println!("publication reached {:?} after SIGTERM", asked.elapsed());
        AtPublication {
            lock,
            scene,
            side,
            lineage,
            project,
            stored,
            asked,
        }
    }

    fn spool(&self) -> Spool {
        let dir = native::data_dir(&self.scene.sandbox.root()).join("spool");
        let mut spool = Spool {
            record: self.scene.record(),
            scratch: Vec::new(),
        };
        for entry in fs::read_dir(dir).expect("list spool") {
            let entry = entry.expect("a spool entry");
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(SCRATCH_PREFIX)
            {
                spool
                    .scratch
                    .push(fs::read_to_string(entry.path()).expect("read a scratch file"));
            }
        }
        spool
    }

    /// The ranges in the file that holds them on `side`, checked to be this
    /// run's and to be exactly what was printed and not stored.
    fn lost_spans(&self, side: Side) -> Vec<(u64, u64)> {
        let spool = self.spool();
        let file = published_on(side, &spool).expect("the spool at the gate");
        let spans = recorded_spans(file, &self.lineage, &self.project, &self.scene.run)
            .unwrap_or_else(|why| panic!("the stop record is refused, {why}: {file}"));
        check_lost(&spans, self.stored, self.stored + u64::from(GROUP_LINES))
            .expect("the recorded ranges");
        spans
    }

    /// Kill the held daemon and give up the write lock.
    fn kill(mut self) -> (Scene, Vec<(u64, u64)>) {
        let spans = self.lost_spans(self.side);
        let status = self.scene.daemon.crash();
        assert_eq!(
            status.signal(),
            Some(Signal::SIGKILL as i32),
            "the daemon had ended before the kill: {status}"
        );
        // Before any later start can tidy it: the kill left what the gate held.
        published_on(self.side, &self.spool()).expect("the spool the kill left");
        self.lock.release();
        (self.scene, spans)
    }
}

// ── hosted only: SP-4, a kill on either side of the publication ───────────

#[test]
fn a_kill_before_the_record_is_renamed_leaves_no_record_and_the_next_start_succeeds() {
    let (scene, _) = AtPublication::stop(Side::Before).kill();
    let (rows, gaps) = scene.restart_and_read("successor");
    check_numbers(&scene.first_rows, &rows, &gaps).expect("after the restart");
    assert_each_stored_once(&rows, &group(1));
    let group_2: usize = group(2).iter().map(|line| holding(&rows, line)).sum();
    let left = fs::read_dir(native::data_dir(&scene.sandbox.root()).join("spool"))
        .expect("list spool")
        .filter(|entry| {
            let name = entry.as_ref().expect("a spool entry").file_name();
            name.to_string_lossy().starts_with(RECORD_NAME)
        })
        .count();
    // Nothing recorded them, so no start may write a gap for them.
    assert_eq!((gaps, group_2, left), (vec![], 0, 0));
}

#[test]
fn a_kill_after_the_record_is_renamed_writes_each_gap_once() {
    let (scene, spans) = AtPublication::stop(Side::After).kill();
    assert!(scene.record().is_some(), "the kill took the record with it");
    let (rows, gaps) = scene.restart_and_read("first-successor");
    let highest = check_numbers(&scene.first_rows, &rows, &gaps).expect("after the first restart");
    check_replay(&spans, &rows, highest, scene.record().is_some()).expect("the replay");
    check_gaps(&gaps, &spans).expect("one gap for each recorded range");
    let again = scene.restart_and_read("second-successor");
    assert_eq!(again, (rows, gaps), "a second restart changed rows or gaps");
}

// ── hosted only: SP-5, the order seen from outside ────────────────────────

#[test]
fn a_new_request_is_refused_and_the_lock_is_free_only_after_the_record() {
    let mut held = AtPublication::stop_in(BOTH, Side::Before);
    let root = held.scene.sandbox.root();

    let late = held.scene.sandbox.run(&["task", "add", "late request"]);
    let socket = held.scene.sandbox.socket().exists();
    let locked = data_lock_held(&root);
    let published = held.scene.record().is_some();
    // No record yet: admission is already closed and the directory is kept.
    assert_eq!(
        (late.status.code(), socket, locked, published),
        (Some(NO_DAEMON), false, true, false),
        "late request: {}",
        text(&late.stderr)
    );

    // The record has its name and the daemon is held again: the lock is kept.
    let short = held.scene.sandbox.short_dir().to_owned();
    fs::write(short.join(RELEASE), "").expect("release the first hold");
    wait_for(CALL, "the published record to reach the gate", || {
        short.join(REACHED_SECOND).exists().then_some(())
    });
    let spans = held.lost_spans(Side::After);
    assert!(
        data_lock_held(&root),
        "the data lock was given up before the record was published, ranges {spans:?}"
    );

    fs::write(short.join(RELEASE_SECOND), "").expect("release the second hold");
    let status = exit_of_stop(&mut held.scene.daemon, held.asked);
    println!("SP-5: daemon {status}");
    let locked = data_lock_held(&root);
    let left = held.lost_spans(Side::After);
    assert_eq!(
        (locked, left),
        (false, spans),
        "the data lock and the record after the exit"
    );
}

// ── hosted only: a clean stop ─────────────────────────────────────────────

/// A clean stop exits 0, names no run and leaves no record, and the start
/// after it finds `lines` once each and no gap.
fn assert_clean_stop(scene: Scene, status: ExitStatus, lines: &[String]) {
    let stderr = scene.daemon.stderr();
    check_clean(status.code(), &stderr).unwrap_or_else(|why| panic!("{why}: {stderr}"));
    assert_eq!(scene.record(), None, "a clean stop left a record");
    let (rows, gaps) = scene.restart_and_read("successor");
    check_numbers(&scene.first_rows, &rows, &gaps).expect("after the restart");
    assert_each_stored_once(&rows, lines);
    assert_eq!(gaps, vec![], "a clean stop left a gap");
}

#[test]
fn a_stop_of_a_running_agent_exits_zero_and_names_no_run() {
    let mut scene = Scene::start();
    assert!(scene.agent.running(), "the agent ended before the stop");

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    let status = exit_of_stop(&mut scene.daemon, asked);

    assert_clean_stop(scene, status, &group(1));
}

#[test]
fn a_stop_command_of_a_running_agent_exits_zero_and_names_no_run() {
    let mut scene = Scene::start();
    assert!(scene.agent.running(), "the agent ended before the stop");

    let asked = Instant::now();
    let stop = scene.sandbox.run(&["daemon", "stop"]);
    let status = exit_of_stop(&mut scene.daemon, asked);
    assert!(stop.status.success(), "{}", text(&stop.stderr));

    assert_clean_stop(scene, status, &group(1));
}

#[test]
fn a_stop_after_the_output_ended_exits_zero_and_names_no_run() {
    let mut scene = Scene::start();
    // The agent closes both output pipes and goes on running.
    let root = scene.sandbox.short_dir();
    fs::write(root.join("close-output"), "").expect("ask the agent to close its output");
    let closed = root.join("output-closed");
    wait_for(READY, "the agent to close its output", || {
        closed.exists().then_some(())
    });
    std::thread::sleep(PIPE_SETTLE);
    assert!(scene.agent.running(), "the agent ended before the stop");

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    let status = exit_of_stop(&mut scene.daemon, asked);

    assert_clean_stop(scene, status, &group(1));
}

#[test]
fn a_write_lock_released_within_the_drain_exits_zero_and_stores_every_line() {
    let mut scene = Scene::start();
    let lock = WriteLock::take(&scene);
    scene.cue(2);
    scene.wait_printed(2);
    std::thread::sleep(PIPE_SETTLE);

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    std::thread::sleep(EARLY_RELEASE);
    // The socket goes only once the stop is admitted.
    assert!(
        !scene.sandbox.socket().exists(),
        "the stop was not admitted before the release"
    );
    let released = asked.elapsed();
    assert!(released < STOP_DRAIN, "released only after {released:?}");
    lock.release();
    let status = exit_of_stop(&mut scene.daemon, asked);

    assert_clean_stop(scene, status, &[group(1), group(2)].concat());
}
