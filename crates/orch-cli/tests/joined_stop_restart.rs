//! No printed line disappears silently across a stop, a kill and a restart of
//! the real daemon (R61, R139; cases SP-1, SP-2, SP-3 and committed lines that
//! are only in the WAL).
//!
//! Every event number of the run must be covered exactly once, by an event row
//! or by a gap row. Each stop must be observed to end within 20 s of its
//! request. In this file a clean stop's exit status is printed and not judged.
//! SP-1 and SP-2 stop after their lines are committed, so they say nothing
//! about lines still on the way to the store. A kill around the publication of
//! the stop record (SP-4), the order of the stop (SP-5) and the strict clean
//! exit are in `ordered_stop`. The installed `daemon stop`, the end of the
//! agent's group and the first release of the data lock are in `service_stop`.
//! Out of scope: power loss.
//!
//! The `coverage_*`, `naming_*`, `record_*`, `replay_*`, `stop_time_*`, `wal_*`
//! and `limit_*` tests judge the checks alone and start no process. Every other
//! test runs in hosted CI only: the stop and kill cases start a daemon with
//! dispatch on, on their own new invented project, and the `agent_group_*`
//! cases start scripts of their own. The controls of `teardown` judge who may
//! signal a process group, on scripts of their own, and run anywhere on Linux.

// The preloaded gate, `flock(1)` and `waitid` are Linux only.
#![cfg(target_os = "linux")]

mod daemon_support;
#[path = "joined_stop_restart/ordered_stop.rs"]
mod ordered_stop;
#[path = "joined_stop_restart/service_stop.rs"]
mod service_stop;
#[path = "joined_stop_restart/teardown.rs"]
mod teardown;

use daemon_support::*;
use nix::errno::Errno;
use nix::fcntl::{Flock, FlockArg};
use nix::sys::signal::Signal;
use nix::unistd::{Pid, getpgid};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};
use teardown::OwnedGroup;

/// The whole stop of a process, from the request to the exit (R139).
const STOP_LIMIT: Duration = Duration::from_secs(20);
/// The most one hosted case may take, fixtures and cleanup included. The hosted
/// diagnostic profile ends a test at 60 s.
const CASE_LIMIT: Duration = Duration::from_secs(55);
/// SP-3 releases between the 11 s drain and the 12 s writer wait.
const RELEASE_AFTER: Duration = Duration::from_millis(11_500);
const STOP_DRAIN: Duration = Duration::from_secs(11);
/// Time for the daemon to read lines that the agent has already written. While
/// another connection holds the write lock nothing outside the daemon shows
/// that it has read them.
const PIPE_SETTLE: Duration = Duration::from_secs(1);
/// The file that tells the fake agent to ignore TERM.
const IGNORE_TERM: &str = "ignore-term";
/// Lines in each group the agent prints.
const GROUP_LINES: u32 = 5;

// ── the checks ────────────────────────────────────────────────────────────

/// One stored event: its number and its payload.
type Row = (u64, String);
/// One stored gap, `(after_seq, dropped)`: it covers `after_seq + 1` to
/// `after_seq + dropped`.
type Gap = (u64, u64);

/// Every row of `earlier` is still stored with the same text, and every number
/// from 1 to the highest is covered exactly once by a row or a gap. Returns
/// that highest number.
fn check_numbers(earlier: &[Row], rows: &[Row], gaps: &[Gap]) -> Result<u64, String> {
    for row in earlier {
        if !rows.contains(row) {
            return Err(format!("row {} is gone or changed: {}", row.0, row.1));
        }
    }
    let mut spans: Vec<(u64, u64)> = rows.iter().map(|(seq, _)| (*seq, *seq)).collect();
    for &(after, dropped) in gaps {
        let last = after
            .checked_add(dropped)
            .filter(|_| dropped > 0)
            .ok_or_else(|| format!("gap after {after} of {dropped} covers no interval"))?;
        spans.push((after + 1, last));
    }
    spans.sort();
    let mut highest = 0_u64;
    for (first, last) in spans {
        if first == 0 {
            return Err("number 0 is stored".to_owned());
        }
        if first <= highest {
            return Err(format!("number {first} is covered twice"));
        }
        if first - 1 > highest {
            return Err(format!("number {} is covered by nothing", highest + 1));
        }
        highest = last;
    }
    Ok(highest)
}

/// What the daemon writes when it reports that a run's output was lost. A line
/// that only mentions a run is not such a report.
const LOSS_REPORTS: [&str; 3] = [
    "run output was neither confirmed nor recorded at ordered stop",
    "collector still open at ordered stop cutoff",
    "unrecorded run output (",
];

fn names_lost_run(stderr: &str, run: &str) -> bool {
    stderr
        .lines()
        .any(|line| line.contains(run) && LOSS_REPORTS.iter().any(|report| line.contains(report)))
}

/// R139: the time from the request of a stop to the observed exit.
fn check_stop_time(took: Duration) -> Result<(), String> {
    if took <= STOP_LIMIT {
        Ok(())
    } else {
        Err(format!("the stop took {took:?}"))
    }
}

/// Where no report names the run, each line the agent printed has its number in
/// a row or a gap: the last of them has at least the number `printed_through`.
fn check_accounted(highest: u64, printed_through: u64, named: bool) -> Result<(), String> {
    if named || highest >= printed_through {
        Ok(())
    } else {
        Err(format!(
            "no report names the run and only {highest} of {printed_through} numbers are covered"
        ))
    }
}

/// The spans of a stop record that a restart has to replay. The record must be
/// of this lineage and name at least one span, each of this run of this
/// project and each holding a number. Anything else is stale or foreign.
fn recorded_spans(
    record: &str,
    lineage: &str,
    project: &str,
    run: &str,
) -> Result<Vec<(u64, u64)>, String> {
    let record: serde_json::Value =
        serde_json::from_str(record).map_err(|error| format!("not JSON: {error}"))?;
    if record["version"] != 1 {
        return Err("not a version 1 record".to_owned());
    }
    let stop = &record["stop"];
    if stop["lineage"] != lineage {
        return Err("a record of another lineage".to_owned());
    }
    let ranges = stop["ranges"]
        .as_array()
        .filter(|ranges| !ranges.is_empty())
        .ok_or_else(|| "the record holds no range".to_owned())?;
    ranges
        .iter()
        .map(|range| {
            if range["project"] != project || range["run"] != run {
                return Err("a range of another run".to_owned());
            }
            match (range["first"].as_u64(), range["last"].as_u64()) {
                (Some(first), Some(last)) if (1..=last).contains(&first) => Ok((first, last)),
                _ => Err("a range that holds no number".to_owned()),
            }
        })
        .collect()
}

/// What the first restart after a recorded stop must have done, given the
/// highest number [`check_numbers`] found: every recorded number is covered, by
/// a gap and by no event row, and the record is gone, so that no later start
/// replays it.
fn check_replay(
    spans: &[(u64, u64)],
    rows: &[Row],
    highest: u64,
    record_left: bool,
) -> Result<(), String> {
    for &(first, last) in spans {
        if last > highest {
            return Err(format!("recorded number {last} is covered by nothing"));
        }
        if let Some((seq, _)) = rows.iter().find(|(seq, _)| (first..=last).contains(seq)) {
            return Err(format!("recorded number {seq} has an event row"));
        }
    }
    if record_left {
        return Err("the record is still there".to_owned());
    }
    Ok(())
}

/// The premise of the WAL case, from the copies taken after the kill: how often
/// the database with its log, and the database file alone, hold the last line.
fn check_wal_only(with_log: usize, file_alone: usize) -> Result<(), String> {
    if with_log != 1 {
        return Err(format!(
            "the database with its log holds it {with_log} times"
        ));
    }
    if file_alone != 0 {
        return Err("setup miss, no row lost: a checkpoint copied it before the kill".to_owned());
    }
    Ok(())
}

/// Acts when a case outlasts its limit. Dropping it in time disarms it.
struct CaseLimit {
    _done: mpsc::Sender<()>,
}

impl CaseLimit {
    fn arm(limit: Duration, expired: impl FnOnce() + Send + 'static) -> CaseLimit {
        let (done, ended) = mpsc::channel::<()>();
        std::thread::spawn(move || {
            if ended.recv_timeout(limit) == Err(mpsc::RecvTimeoutError::Timeout) {
                expired();
            }
        });
        CaseLimit { _done: done }
    }

    /// The limit of a hosted case. It aborts, which runs no destructor: the
    /// sandbox's watchdog then ends what is left and removes the folders.
    fn hosted() -> CaseLimit {
        CaseLimit::arm(CASE_LIMIT, || {
            eprintln!("the case outlasted {CASE_LIMIT:?}");
            std::process::abort();
        })
    }
}

fn rows_of(numbers: &[u64]) -> Vec<Row> {
    numbers
        .iter()
        .map(|&number| (number, format!("line {number}")))
        .collect()
}

#[test]
fn coverage_refuses_a_hole() {
    assert_eq!(
        check_numbers(&[], &rows_of(&[1, 2, 4]), &[]),
        Err("number 3 is covered by nothing".to_owned())
    );
}

#[test]
fn coverage_refuses_a_number_covered_twice() {
    let row_and_gap = check_numbers(&[], &rows_of(&[1, 2, 3]), &[(2, 1)]);
    let two_gaps = check_numbers(&[], &rows_of(&[1, 2]), &[(2, 2), (2, 2)]);
    assert_eq!(
        (row_and_gap, two_gaps),
        (
            Err("number 3 is covered twice".to_owned()),
            Err("number 3 is covered twice".to_owned())
        )
    );
}

#[test]
fn coverage_refuses_a_changed_row() {
    let earlier = rows_of(&[1, 2]);
    let after = vec![(1, "line 1".to_owned()), (2, "other text".to_owned())];
    assert_eq!(
        check_numbers(&earlier, &after, &[]),
        Err("row 2 is gone or changed: line 2".to_owned())
    );
}

#[test]
fn coverage_accepts_each_number_covered_once() {
    let rows_only = check_numbers(&rows_of(&[1, 2]), &rows_of(&[1, 2, 3]), &[]);
    let rows_and_a_gap = check_numbers(&[], &rows_of(&[1, 4]), &[(1, 2)]);
    let a_gap_at_the_end = check_numbers(&[], &rows_of(&[1, 2]), &[(2, 3)]);
    assert_eq!(
        (rows_only, rows_and_a_gap, a_gap_at_the_end),
        (Ok(3), Ok(4), Ok(5))
    );
}

#[test]
fn naming_refuses_a_line_that_only_mentions_the_run() {
    let stderr = "INFO orch_engine: run started run=run_mine\n\
                  WARN orch_engine: run output was neither confirmed nor recorded at ordered stop \
                  run=run_other\n";
    assert!(!names_lost_run(stderr, "run_mine"));
}

#[test]
fn naming_accepts_each_line_that_reports_a_lost_run() {
    let accepted = [
        "WARN x: run output was neither confirmed nor recorded at ordered stop run=run_mine",
        "WARN x: collector still open at ordered stop cutoff; output after cutoff run=run_mine",
        "native stop failed (storage: Some(\"unrecorded run output (1 runs: run_mine)\"))",
    ]
    .map(|line| names_lost_run(line, "run_mine"));
    assert_eq!(accepted, [true; 3]);
}

#[test]
fn coverage_refuses_printed_lines_that_no_number_or_report_accounts_for() {
    assert_eq!(
        check_accounted(9, 10, false),
        Err("no report names the run and only 9 of 10 numbers are covered".to_owned())
    );
}

#[test]
fn coverage_accepts_printed_lines_that_are_covered_or_reported() {
    let covered = check_accounted(10, 10, false);
    let reported = check_accounted(5, 10, true);
    assert_eq!((covered, reported), (Ok(()), Ok(())));
}

#[test]
fn stop_time_accepts_an_exit_at_twenty_seconds() {
    assert_eq!(check_stop_time(Duration::from_millis(20_000)), Ok(()));
}

#[test]
fn stop_time_refuses_an_exit_after_twenty_seconds() {
    assert_eq!(
        check_stop_time(Duration::from_millis(20_001)),
        Err("the stop took 20.001s".to_owned())
    );
}

const LINEAGE: &str = "0123456789abcdef0123456789abcdef";

/// A stop record of one range, in the daemon's layout without its checksum.
fn record_of(lineage: &str, project: &str, run: &str, first: u64, last: u64) -> String {
    serde_json::json!({
        "version": 1,
        "stop": {
            "lineage": lineage,
            "ranges": [{"project": project, "run": run, "first": first, "last": last}],
        },
        "checksum": "",
    })
    .to_string()
}

fn spans_of_mine(record: &str) -> Result<Vec<(u64, u64)>, String> {
    recorded_spans(record, LINEAGE, "prj_mine", "run_mine")
}

#[test]
fn record_accepts_the_spans_of_this_run() {
    let record = record_of(LINEAGE, "prj_mine", "run_mine", 6, 10);
    assert_eq!(spans_of_mine(&record), Ok(vec![(6, 10)]));
}

#[test]
fn record_refuses_a_stale_lineage() {
    let other = "f".repeat(32);
    let record = record_of(&other, "prj_mine", "run_mine", 6, 10);
    assert_eq!(
        spans_of_mine(&record),
        Err("a record of another lineage".to_owned())
    );
}

#[test]
fn record_refuses_a_range_of_another_run_or_project() {
    let run = spans_of_mine(&record_of(LINEAGE, "prj_mine", "run_other", 6, 10));
    let project = spans_of_mine(&record_of(LINEAGE, "prj_other", "run_mine", 6, 10));
    let refused = Err("a range of another run".to_owned());
    assert_eq!((run, project), (refused.clone(), refused));
}

#[test]
fn record_refuses_a_run_named_outside_its_ranges() {
    let record = serde_json::json!({
        "version": 1,
        "stop": {"lineage": LINEAGE, "ranges": []},
        "checksum": "run_mine",
    })
    .to_string();
    assert_eq!(
        spans_of_mine(&record),
        Err("the record holds no range".to_owned())
    );
}

#[test]
fn record_refuses_a_range_that_holds_no_number() {
    let from_zero = spans_of_mine(&record_of(LINEAGE, "prj_mine", "run_mine", 0, 3));
    let inverted = spans_of_mine(&record_of(LINEAGE, "prj_mine", "run_mine", 7, 6));
    let refused = Err("a range that holds no number".to_owned());
    assert_eq!((from_zero, inverted), (refused.clone(), refused));
}

#[test]
fn record_refuses_another_version() {
    let mut record: serde_json::Value =
        serde_json::from_str(&record_of(LINEAGE, "prj_mine", "run_mine", 6, 10)).expect("a record");
    record["version"] = 2.into();
    assert_eq!(
        spans_of_mine(&record.to_string()),
        Err("not a version 1 record".to_owned())
    );
}

#[test]
fn replay_accepts_recorded_numbers_in_gaps_once_the_record_is_gone() {
    assert_eq!(
        check_replay(&[(3, 4)], &rows_of(&[1, 2, 5]), 5, false),
        Ok(())
    );
}

#[test]
fn replay_refuses_a_record_left_behind() {
    assert_eq!(
        check_replay(&[(3, 4)], &rows_of(&[1, 2]), 4, true),
        Err("the record is still there".to_owned())
    );
}

#[test]
fn replay_refuses_a_recorded_number_left_uncovered() {
    assert_eq!(
        check_replay(&[(3, 4)], &rows_of(&[1, 2]), 3, false),
        Err("recorded number 4 is covered by nothing".to_owned())
    );
}

#[test]
fn replay_refuses_a_recorded_number_held_by_an_event_row() {
    assert_eq!(
        check_replay(&[(3, 4)], &rows_of(&[1, 2, 4]), 4, false),
        Err("recorded number 4 has an event row".to_owned())
    );
}

#[test]
fn wal_accepts_a_line_that_is_only_in_the_log() {
    assert_eq!(check_wal_only(1, 0), Ok(()));
}

#[test]
fn wal_refuses_a_committed_line_that_the_database_lacks() {
    assert_eq!(
        check_wal_only(0, 0),
        Err("the database with its log holds it 0 times".to_owned())
    );
}

#[test]
fn wal_calls_a_line_already_checkpointed_a_setup_miss() {
    assert_eq!(
        check_wal_only(1, 1),
        Err("setup miss, no row lost: a checkpoint copied it before the kill".to_owned())
    );
}

#[test]
fn limit_acts_on_a_case_that_outlasts_it() {
    let (tx, rx) = mpsc::channel();
    let _limit = CaseLimit::arm(Duration::ZERO, move || {
        let _ = tx.send(());
    });
    assert_eq!(rx.recv_timeout(CALL), Ok(()));
}

#[test]
fn limit_leaves_a_case_that_ended_in_time() {
    let (tx, rx) = mpsc::channel();
    drop(CaseLimit::arm(CALL, move || {
        let _ = tx.send(());
    }));
    // The sender goes unused with the limit's thread.
    assert_eq!(
        rx.recv_timeout(CALL),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
}

// ── the project, the agent and the store ──────────────────────────────────

/// The marker of line `line` of group `group`, as it stands in a payload.
fn marker(group: u32, line: u32) -> String {
    format!("<g{group}-{line}>")
}

fn group(group: u32) -> Vec<String> {
    (1..=GROUP_LINES).map(|line| marker(group, line)).collect()
}

fn holding(rows: &[Row], marker: &str) -> usize {
    rows.iter()
        .filter(|(_, payload)| payload.contains(marker))
        .count()
}

/// Each line of `lines` is in exactly one row.
fn assert_each_stored_once(rows: &[Row], lines: &[String]) {
    let counts: Vec<(&str, usize)> = lines
        .iter()
        .map(|line| (line.as_str(), holding(rows, line)))
        .filter(|(_, count)| *count != 1)
        .collect();
    assert!(
        counts.is_empty(),
        "lines not stored exactly once: {counts:?}"
    );
}

/// The fake agent. It takes the lock that [`AgentGroup`] reads, names itself,
/// prints group 1, then group 2 and group 3 each at its cue file, then waits.
/// On `end-group` it kills its own process group. At `close-output` it closes
/// its output and goes on. A cue that never comes ends it. With
/// [`IGNORE_TERM`] it and one more child of it ignore TERM.
const AGENT: &str = r#"#!/bin/sh
dir=$1
exec 9>"$dir/alive.lock"
/usr/bin/flock -n 9 || exit 1
if [ -e "$dir/ignore-term" ]; then
    trap '' TERM
    (
        turns=0
        while [ ! -e "$dir/end-group" ] && [ "$turns" -lt 1200 ]; do
            turns=$((turns + 1))
            /bin/sleep 0.05
        done
    ) &
fi
printf '%s\n' "$$" > "$dir/agent-pid"
print_group() {
    for line in 1 2 3 4 5; do printf '<g%s-%s>\n' "$1" "$line"; done
    : > "$dir/printed-$1"
}
await_cue() {
    turns=0
    while [ ! -e "$dir/cue-$1" ]; do
        [ ! -e "$dir/end-group" ] || kill -s KILL -- "-$$"
        if [ -e "$dir/close-output" ] && [ ! -e "$dir/output-closed" ]; then
            exec >/dev/null 2>&1
            : > "$dir/output-closed"
        fi
        turns=$((turns + 1))
        [ "$turns" -lt 1200 ] || exit 1
        /bin/sleep 0.05
    done
}
print_group 1
for next in 2 3; do
    await_cue "$next"
    if [ -e "$dir/observe-stop-term" ]; then
        trap ': > "$dir/stop-term"; trap - TERM; kill -TERM "$$"' TERM
    fi
    print_group "$next"
done
await_cue never
"#;

/// The process group of a script that holds `alive.lock`, a lock each of its
/// children inherits. The test never signals the group's number: a check of the
/// lock followed by a signal would leave a moment in which the group ends and
/// its number is given to someone else. The test writes `end-group` instead and
/// the script, a member of the group while it runs, kills its own group.
struct AgentGroup {
    dir: PathBuf,
}

impl AgentGroup {
    /// The group of the script that runs in `dir` and was recorded as `pid`.
    fn of(dir: &Path, pid: u32) -> AgentGroup {
        let own = fs::read_to_string(dir.join("agent-pid")).expect("the script's own pid");
        assert_eq!(own.trim(), pid.to_string(), "another process was recorded");
        let leader = Pid::from_raw(i32::try_from(pid).expect("a pid"));
        assert_eq!(getpgid(Some(leader)), Ok(leader), "not the group's leader");
        let group = AgentGroup {
            dir: dir.to_owned(),
        };
        assert!(group.running(), "the script holds no lock");
        group
    }

    fn running(&self) -> bool {
        let Ok(file) = fs::File::open(self.dir.join("alive.lock")) else {
            return false;
        };
        matches!(
            Flock::lock(file, FlockArg::LockExclusiveNonblock),
            Err((_, Errno::EWOULDBLOCK))
        )
    }

    /// Ask the group to end itself, if a member is alive. Returns whether one
    /// was.
    fn end(&self) -> bool {
        let running = self.running();
        if running {
            // A folder that is already gone leaves the script to its own limit.
            let _ = fs::write(self.dir.join("end-group"), "");
        }
        running
    }

    /// [`end`](AgentGroup::end), then wait until no member holds the lock.
    fn end_and_wait(&self) -> bool {
        let running = self.end();
        wait_for(READY, "the agent's group to end", || {
            (!self.running()).then_some(())
        });
        running
    }
}

impl Drop for AgentGroup {
    fn drop(&mut self) {
        if self.end() {
            // No assertion here: this also runs while a failed test unwinds.
            let deadline = Instant::now() + Duration::from_secs(5);
            while self.running() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
    }
}

/// Wait for `daemon` to end after a stop asked for at `asked`. The elapsed time
/// is judged once the exit is seen: the wait alone accepts a child that it
/// first finds ended after its deadline.
fn exit_of_stop(daemon: &mut DaemonChild, asked: Instant) -> ExitStatus {
    let status = daemon.wait_exit(STOP_LIMIT.saturating_sub(asked.elapsed()));
    let took = asked.elapsed();
    println!("daemon {status} {took:?} after the stop was asked");
    check_stop_time(took).expect("the stop's bound");
    status
}

/// A dispatched run of the fake agent under a daemon that logs at `info`, with
/// group 1 stored.
struct Scene {
    // Fields drop in this order: the processes end before their folders go, and
    // the case limit covers that cleanup.
    daemon: DaemonChild,
    agent: AgentGroup,
    run: String,
    first_rows: Vec<Row>,
    sandbox: Sandbox,
    _limit: CaseLimit,
}

impl Scene {
    fn start() -> Scene {
        Scene::start_with(|_, _| {})
    }

    /// [`start`](Scene::start), with `prepare` adding to the daemon's command.
    fn start_with(prepare: impl FnOnce(&Sandbox, &mut Command)) -> Scene {
        switch_fixture::require_hosted_ci();
        let limit = CaseLimit::hosted();
        let sandbox = Sandbox::new();
        sandbox.init_project();
        let script = sandbox.short_dir().join("agent.sh");
        fs::write(&script, AGENT).expect("write the fake agent");
        let command = format!(
            "exec /bin/sh '{}' '{}'",
            script.display(),
            sandbox.short_dir().display()
        );
        let (_, task) = sandbox.seed_agent_task("printer", &command, "print lines");
        // The names of lost runs are hidden at the default level.
        let mut start = sandbox.start_cmd(&["--dispatch", "on"]);
        start.env("RUST_LOG", "info");
        prepare(&sandbox, &mut start);
        let mut daemon = DaemonChild::spawn(start, sandbox.short_dir().join("first.err"));
        daemon.expect_ready(&sandbox.socket());
        let run = wait_for(READY, "the dispatched run", || {
            sandbox.running_run_id(&task)
        });
        let pid = sandbox
            .native_running_pid(&task)
            .expect("the pid of the running agent");
        let printed = sandbox.short_dir().join("printed-1");
        wait_for(READY, "the agent to print", || {
            printed.exists().then_some(())
        });
        let agent = AgentGroup::of(sandbox.short_dir(), pid);
        let mut scene = Scene {
            sandbox,
            daemon,
            agent,
            run,
            first_rows: Vec::new(),
            _limit: limit,
        };
        scene.first_rows = scene.wait_stored(&group(1));
        scene
    }

    fn database(&self) -> PathBuf {
        native::data_dir(&self.sandbox.root()).join("orch.db")
    }

    fn stop_record(&self) -> PathBuf {
        native::data_dir(&self.sandbox.root()).join("spool/events-at-stop")
    }

    /// The stop record, or nothing where there is no file.
    fn record(&self) -> Option<String> {
        match fs::read_to_string(self.stop_record()) {
            Ok(record) => Some(record),
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => panic!("read the stop record: {error}"),
        }
    }

    /// The lineage and the project that a stop record of this run has to carry.
    fn identity(&self) -> (String, String) {
        let script = r#"
import json, sqlite3, sys
c = sqlite3.connect("file:" + sys.argv[1] + "?mode=ro", uri=True, timeout=5)
((lineage,),) = c.execute("SELECT value FROM daemon_config WHERE key = 'lineage'").fetchall()
((project,),) = c.execute("SELECT DISTINCT project_id FROM run_events WHERE run_id = ?", (sys.argv[2],)).fetchall()
print(json.dumps([lineage, project]))
"#;
        let mut command = python(&self.sandbox, script);
        command.arg(self.database()).arg(&self.run);
        let out = output_with_deadline(command, CALL);
        assert!(out.status.success(), "{}", text(&out.stderr));
        serde_json::from_slice(&out.stdout).expect("lineage and project as JSON")
    }

    fn cue(&self, group: u32) {
        fs::write(self.sandbox.short_dir().join(format!("cue-{group}")), "")
            .expect("write the cue file");
    }

    fn wait_printed(&self, group: u32) {
        let printed = self.sandbox.short_dir().join(format!("printed-{group}"));
        wait_for(READY, "the agent to print", || {
            printed.exists().then_some(())
        });
    }

    /// The run's rows once each of `lines` is committed, read beside the
    /// running daemon.
    fn wait_stored(&self, lines: &[String]) -> Vec<Row> {
        wait_for(READY, "the printed lines to be stored", || {
            let rows = self.read_rows(&self.database(), "ro");
            lines
                .iter()
                .all(|line| holding(&rows, line) == 1)
                .then_some(rows)
        })
    }

    /// The run's rows of `database`, through SQLite's own reader. A database
    /// file that has no event table yet holds no row.
    fn read_rows(&self, database: &Path, mode: &str) -> Vec<Row> {
        let script = r#"
import json, sqlite3, sys
c = sqlite3.connect("file:" + sys.argv[1] + "?mode=" + sys.argv[3], uri=True, timeout=5)
try:
    rows = c.execute("SELECT seq, payload FROM run_events WHERE run_id = ? ORDER BY seq", (sys.argv[2],)).fetchall()
except sqlite3.OperationalError as error:
    if "no such table" not in str(error):
        raise
    rows = []
print(json.dumps(rows))
"#;
        let mut command = python(&self.sandbox, script);
        command.arg(database).arg(&self.run).arg(mode);
        let out = output_with_deadline(command, CALL);
        assert!(out.status.success(), "{}", text(&out.stderr));
        serde_json::from_slice(&out.stdout).expect("rows as JSON")
    }

    /// The run's rows of a copy of the stopped or running database, with or
    /// without its write-ahead log.
    fn rows_of_copy(&self, with_log: bool) -> Vec<Row> {
        let copy = tempfile::tempdir_in(self.sandbox.short_dir()).expect("copy directory");
        let database = copy.path().join("orch.db");
        fs::copy(self.database(), &database).expect("copy the database");
        if with_log {
            fs::copy(
                self.database().with_file_name("orch.db-wal"),
                copy.path().join("orch.db-wal"),
            )
            .expect("copy the write-ahead log");
        }
        self.read_rows(&database, "rw")
    }

    /// Rows and gaps of the run once no daemon owns the data directory.
    fn stored(&self) -> (Vec<Row>, Vec<Gap>) {
        let data = DataDir::acquire_existing(
            &native::data_dir(&self.sandbox.root()),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "stop and restart fixture".into(),
            },
        )
        .expect("the stopped daemon released its data lock");
        let reader = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the stopped fixture read-only");
        let pairs = |query: &str| -> Vec<(u64, u64)> {
            let mut statement = reader.prepare(query).expect("prepare the gap read");
            statement
                .query_map([self.run.as_str()], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })
                .expect("read the gaps")
                .map(|pair| {
                    let (after, dropped) = pair.expect("a gap row");
                    (
                        u64::try_from(after).expect("after_seq is not negative"),
                        u64::try_from(dropped).expect("dropped is not negative"),
                    )
                })
                .collect()
        };
        let gaps = pairs(
            "SELECT after_seq, dropped FROM run_event_gaps WHERE run_id = ?1 ORDER BY after_seq",
        );
        let mut statement = reader
            .prepare("SELECT seq, payload FROM run_events WHERE run_id = ?1 ORDER BY seq")
            .expect("prepare the row read");
        let rows = statement
            .query_map([self.run.as_str()], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .expect("read the rows")
            .map(|row| {
                let (seq, payload) = row.expect("an event row");
                (u64::try_from(seq).expect("seq is not negative"), payload)
            })
            .collect();
        (rows, gaps)
    }

    /// Start a successor that gives out no work, stop it, and read what it left.
    fn restart_and_read(&self, tag: &str) -> (Vec<Row>, Vec<Gap>) {
        // The first daemon's agent must not live into the next start.
        let left = self.agent.end_and_wait();
        println!("{tag}: the agent was still running: {left}");
        let mut successor = start_ready(&self.sandbox, &["--dispatch", "off"], tag);
        let asked = Instant::now();
        let stop = self.sandbox.run(&["daemon", "stop"]);
        let status = exit_of_stop(&mut successor, asked);
        println!("{tag}: daemon stop {}, daemon {status}", stop.status);
        self.stored()
    }

    /// What holds after the first restart that follows a stop.
    fn assert_restart_covers_every_number(&self) {
        let (rows, gaps) = self.restart_and_read("successor");
        let highest = check_numbers(&self.first_rows, &rows, &gaps).expect("after the restart");
        println!("rows {}, gaps {gaps:?}, highest {highest}", rows.len());
        assert_each_stored_once(&rows, &group(1));
        assert!(
            !self.stop_record().exists(),
            "a record file is left after the restart"
        );
    }
}

/// An isolated `/usr/bin/python3` running `script`.
fn python(sandbox: &Sandbox, script: &str) -> Command {
    let mut command = Command::new("/usr/bin/python3");
    command
        .env_clear()
        .env("HOME", sandbox.short_dir())
        .env("TMPDIR", sandbox.short_dir())
        .process_group(0)
        .args(["-I", "-c", script]);
    command
}

/// Another writer's lock on the fixture's database, held until [`release`]
/// or until the value is dropped.
///
/// [`release`]: WriteLock::release
struct WriteLock {
    child: Child,
    stdin: Option<ChildStdin>,
}

impl WriteLock {
    fn take(scene: &Scene) -> WriteLock {
        let script = r#"
import sqlite3, sys
c = sqlite3.connect(sys.argv[1], timeout=20, isolation_level=None)
c.execute("BEGIN IMMEDIATE")
print("locked", flush=True)
sys.stdin.readline()
c.execute("ROLLBACK")
c.close()
"#;
        let mut child = python(&scene.sandbox, script)
            .arg(scene.database())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the lock holder");
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("the lock holder's output");
        let lock = WriteLock { child, stdin };
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let read = BufReader::new(stdout).read_line(&mut line);
            let _ = tx.send(read.map(|_| line));
        });
        let line = rx
            .recv_timeout(CALL)
            .expect("the lock holder reports in time")
            .expect("read the lock holder");
        assert_eq!(line, "locked\n", "the write lock was not taken");
        lock
    }

    fn release(mut self) {
        let mut stdin = self.stdin.take().expect("the lock is still held");
        stdin.write_all(b"\n").expect("ask for the release");
        drop(stdin);
        let status = wait_for(CALL, "the lock holder to end", || {
            self.child.try_wait().expect("wait for the lock holder")
        });
        assert!(status.success(), "the lock holder failed: {status}");
    }
}

impl Drop for WriteLock {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

// ── hosted only: a stop and a restart ─────────────────────────────────────

#[test]
fn sigterm_leaves_every_number_in_one_row_or_one_gap() {
    let mut scene = Scene::start();

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    exit_of_stop(&mut scene.daemon, asked);

    scene.assert_restart_covers_every_number();
}

#[test]
fn daemon_stop_leaves_every_number_in_one_row_or_one_gap() {
    let mut scene = Scene::start();

    let asked = Instant::now();
    let stop = scene.sandbox.run(&["daemon", "stop"]);
    exit_of_stop(&mut scene.daemon, asked);
    println!("daemon stop {}", stop.status);

    scene.assert_restart_covers_every_number();
}

#[test]
fn a_write_lock_released_after_the_drain_leaves_a_record_or_names_the_run() {
    let mut scene = Scene::start();
    let (lineage, project) = scene.identity();
    let stored = scene.first_rows.iter().map(|(seq, _)| *seq).max();
    // Each printed line is one event, so group 2 ends this far on at least.
    let printed_through = stored.expect("group 1 is stored") + u64::from(GROUP_LINES);
    assert_eq!(scene.record(), None, "a record is there before the stop");
    let lock = WriteLock::take(&scene);
    let root = scene.sandbox.short_dir();
    fs::write(root.join("observe-stop-term"), "").expect("enable the stop signal witness");
    let term = root.join("stop-term");
    scene.cue(2);
    scene.wait_printed(2);
    std::thread::sleep(PIPE_SETTLE);

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    // The held process manager sends TERM only after stop admission. Seeing
    // the agent's TERM receipt puts an upper bound on admission, independent
    // of how long the daemon took to handle the fixture's signal.
    let release_at = asked + RELEASE_AFTER;
    let mut term_seen = None;
    while Instant::now() < release_at {
        if term_seen.is_none() && term.try_exists().expect("read the stop signal witness") {
            term_seen = Some(Instant::now());
        }
        std::thread::sleep(
            Duration::from_millis(5).min(release_at.saturating_duration_since(Instant::now())),
        );
    }
    let releasing = Instant::now();
    let seen_after_request = term_seen.map(|seen| seen.duration_since(asked));
    assert!(
        term_seen.is_some_and(|seen| releasing > seen + STOP_DRAIN),
        "invalid SP-3 timing: release at +{:?} did not demonstrably follow the admitted drain; TERM seen at +{seen_after_request:?}",
        releasing.duration_since(asked)
    );
    lock.release();
    println!(
        "SP-3: lock released between +{:?} and +{:?}; TERM seen at +{seen_after_request:?}",
        releasing.duration_since(asked),
        asked.elapsed()
    );
    let status = exit_of_stop(&mut scene.daemon, asked);

    // A record that is there must be this stop's own, whatever stderr says.
    let spans = scene.record().map(|record| {
        recorded_spans(&record, &lineage, &project, &scene.run)
            .unwrap_or_else(|why| panic!("the stop record is refused, {why}: {record}"))
    });
    let named = names_lost_run(&scene.daemon.stderr(), &scene.run);
    println!("SP-3: daemon {status}, recorded {spans:?}, run named {named}");
    assert!(
        spans.is_some() || named,
        "neither a stop record nor a report names {}: stderr {}",
        scene.run,
        scene.daemon.stderr()
    );

    let (rows, gaps) = scene.restart_and_read("first-successor");
    let highest = check_numbers(&scene.first_rows, &rows, &gaps).expect("after the first restart");
    check_replay(
        spans.as_deref().unwrap_or(&[]),
        &rows,
        highest,
        scene.record().is_some(),
    )
    .expect("the replay of the record");
    check_accounted(highest, printed_through, named).expect("the printed lines");
    let again = scene.restart_and_read("second-successor");
    assert_eq!(again, (rows, gaps), "a second restart changed rows or gaps");
}

#[test]
fn a_write_lock_held_through_the_stop_still_ends_within_twenty_seconds() {
    let mut scene = Scene::start();
    let lock = WriteLock::take(&scene);
    scene.cue(2);
    scene.wait_printed(2);
    std::thread::sleep(PIPE_SETTLE);

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    let status = exit_of_stop(&mut scene.daemon, asked);

    assert!(
        !status.success(),
        "a stop that could not store output reported success: {}",
        scene.daemon.stderr()
    );
    assert!(
        names_lost_run(&scene.daemon.stderr(), &scene.run),
        "the run {} is not named: {}",
        scene.run,
        scene.daemon.stderr()
    );
    lock.release();
    // `restart_and_read` fails unless the successor starts and answers.
    let (rows, gaps) = scene.restart_and_read("successor");
    check_numbers(&scene.first_rows, &rows, &gaps).expect("after the release and the restart");
}

#[test]
fn a_kill_keeps_committed_lines_that_were_only_in_the_wal() {
    let mut scene = Scene::start();
    scene.cue(2);
    let mut committed = [group(1), group(2)].concat();
    let mut rows = scene.wait_stored(&committed);
    let mut last = marker(2, GROUP_LINES);
    // A timer checkpoint may already have copied the line. Try one more group.
    if holding(&scene.rows_of_copy(false), &last) != 0 {
        scene.cue(3);
        committed.extend(group(3));
        rows = scene.wait_stored(&committed);
        last = marker(3, GROUP_LINES);
    }

    scene.daemon.crash();
    // The agent may already be gone with its daemon.
    scene.agent.end_and_wait();

    let with_log = holding(&scene.rows_of_copy(true), &last);
    let file_alone = holding(&scene.rows_of_copy(false), &last);
    check_wal_only(with_log, file_alone).expect("the last line before the restart");
    let log = scene.database().with_file_name("orch.db-wal");
    let logged = fs::metadata(&log).expect("the write-ahead log").len();
    assert!(logged > 0, "the write-ahead log is empty");

    let (after, gaps) = scene.restart_and_read("successor");
    check_numbers(&rows, &after, &gaps).expect("after the restart");
    assert_each_stored_once(&after, &committed);
}

// ── hosted only: the cleanup of the agent's group ─────────────────────────

/// A script that holds the lock as the fake agent does, with one child. It
/// kills its own group on `end-group`, or at its turn limit.
const HOLDER: &str = r#"#!/bin/sh
dir=$1
exec 9>"$dir/alive.lock"
/usr/bin/flock -n 9 || exit 1
/bin/sleep 120 &
printf '%s\n' "$$" > "$dir/agent-pid"
turns=0
while [ ! -e "$dir/end-group" ] && [ "$turns" -lt 1200 ]; do
    turns=$((turns + 1))
    /bin/sleep 0.05
done
kill -s KILL -- "-$$"
"#;

/// `program` in a group of its own, with no environment and no pipes.
fn quiet(program: &str, dir: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .env_clear()
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0);
    command
}

#[test]
fn agent_group_end_takes_the_leader_and_its_children() {
    switch_fixture::require_hosted_ci();
    let dir = native::scratch("group-");
    let script = dir.path().join("holder.sh");
    fs::write(&script, HOLDER).expect("write the holder");
    let mut command = quiet("/bin/sh", dir.path());
    command.arg(&script).arg(dir.path());
    let mut leader = command.spawn().expect("start the holder");
    wait_for(READY, "the holder to name itself", || {
        fs::read_to_string(dir.path().join("agent-pid"))
            .ok()
            .filter(|pid| pid.ends_with('\n'))
    });
    let group = AgentGroup::of(dir.path(), leader.id());

    group.end_and_wait();
    leader.wait().expect("reap the holder");

    wait_for(READY, "the group to be empty", || {
        process_group_empty(leader.id()).then_some(())
    });
}

#[test]
fn agent_group_with_a_free_lock_is_not_signalled() {
    switch_fixture::require_hosted_ci();
    let dir = native::scratch("group-");
    let lock = dir.path().join("alive.lock");
    fs::write(&lock, "").expect("a lock file that nobody holds");
    // Owned, so that a failed assertion cannot leave it running.
    let mut sleeper = quiet("/bin/sleep", dir.path());
    sleeper.arg("120");
    let bystander = OwnedGroup::start(sleeper);
    let group = AgentGroup {
        dir: dir.path().to_owned(),
    };

    let found = group.end();
    assert!(
        !dir.path().join("end-group").exists(),
        "a group with a free lock was asked to end"
    );
    // Had the group been killed, that signal would have ended it, not this one.
    nix::sys::signal::kill(bystander.pid(), Signal::SIGTERM).expect("end the bystander");
    let ended_by = bystander.finish(READY).and_then(|status| status.signal());

    assert_eq!((found, ended_by), (false, Some(Signal::SIGTERM as i32)));
}
