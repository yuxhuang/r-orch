//! Real start modes and tracing setup need the CLI binary. Repeat periods
//! and stderr failures use the daemon harness's paused-time seam instead.
//!
//! A SQLite daemon that loses its data lock fences at once and ends in its
//! ordinary controlled stop with exit code 1: a fault, not a request (P14,
//! E778). These tests state that. They replace the 1.0 tests that expected a
//! daemon to stay reachable after a loss, report LOST and wait for its owner's
//! stop; the P14 receipt names, for each of their assertions, the test here
//! that proves what took its place.

mod daemon_support;
#[path = "common/hang.rs"]
mod hang;

use daemon_support::*;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// How long a read of the daemon's stderr pipe may take. Not a speed bound.
const PROGRESS: std::time::Duration = hang::HANG_LIMIT;

const LINE: &str = "  ⚠ ownership lost: the data directory lock is missing or belongs to something else; dispatch is off and this daemon is stopping. Check the data folder, then start it again with `orch daemon start`";
const TRACED: &str =
    "ownership_lost: the data directory lock is missing or belongs to something else";
/// The daemon ended because it lost its data lock. A stop that was asked for
/// still ends with 0.
const LOST_LOCK: i32 = 1;

fn remove_owned_lock(sandbox: &Sandbox) {
    let root = sandbox.root();
    assert!(
        native::lock_is_held(&root),
        "the daemon must own the data lock"
    );
    fs::remove_file(data_lock(sandbox)).expect("remove the fixture daemon's held lock name");
}

/// The notice, exactly once, where the daemon wrote its stderr.
fn one_line(path: &Path) {
    wait_for(READY, "the fixed stderr notice", || {
        let text = fs::read_to_string(path).unwrap_or_default();
        text.lines().any(|line| line == LINE).then_some(())
    });
    let text = fs::read_to_string(path).unwrap();
    assert_eq!(
        text.lines().filter(|line| *line == LINE).count(),
        1,
        "{text}"
    );
}

/// The lock name of the fixture daemon's data directory.
fn data_lock(sandbox: &Sandbox) -> PathBuf {
    native::data_dir(&sandbox.root()).join("orch.lock")
}

/// Whether `path` locks exclusively now: a holder keeps it busy.
fn free(path: &Path) -> bool {
    use nix::fcntl::{Flock, FlockArg};
    Flock::lock(
        fs::File::open(path).expect("open the lock inode"),
        FlockArg::LockExclusiveNonblock,
    )
    .is_ok()
}

/// The daemon's process state, for a diagnostic when it did not end in time.
/// Linux only; elsewhere the line says the state is unknown.
fn process_state(pid: u32) -> String {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|stat| stat.rsplit_once(") ")?.1.chars().next())
        .map_or_else(|| "unknown".to_owned(), String::from)
}

/// Waits for the daemon to end and returns its status. A daemon still alive
/// at the deadline is reported with its state and the socket's presence.
fn ended(daemon: &mut PipeDaemon, socket: &Path, what: &str) -> std::process::ExitStatus {
    let deadline = Instant::now() + READY;
    loop {
        if let Some(status) = daemon.0.try_wait().expect("wait for the daemon") {
            return status;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: the daemon did not end within {READY:?}; daemon process state: {}, \
             socket still present: {}",
            process_state(daemon.pid()),
            socket.exists()
        );
        std::thread::yield_now();
    }
}

/// A foreground daemon whose stderr is a file, as a terminal would have it.
fn foreground(sandbox: &Sandbox, tag: &str, logging: bool) -> (DaemonChild, PathBuf) {
    let mut command = sandbox.start_cmd(&[]);
    // Sandbox clears the environment, so the default case has neither setting.
    if logging {
        command.env("RUST_LOG", "error");
    }
    let stderr = sandbox.short_dir().join(format!("{tag}.err"));
    let daemon = DaemonChild::spawn(command, stderr.clone());
    (daemon, stderr)
}

/// A second owner of one data directory is refused while the first holds it,
/// and the first goes on answering.
#[test]
fn a_second_daemon_is_refused_while_the_first_owns_the_data_directory() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let mut first = start_ready(&sandbox, &[], "first");
    assert!(native::lock_is_held(&sandbox.root()));
    let second = sandbox.run(&["daemon", "start"]);
    assert!(!second.status.success(), "{second:?}");
    assert_eq!(second.status.code(), Some(4), "{}", text(&second.stderr));
    assert!(
        text(&second.stderr).contains("held by"),
        "{}",
        text(&second.stderr)
    );
    let status = sandbox.status().expect("the first owner still answers");
    assert_eq!(status.pid, first.pid);
    assert!(sandbox.run(&["daemon", "stop"]).status.success());
    assert_eq!(first.wait_exit(READY).code(), Some(0), "an asked-for stop");
}

/// A data lock whose name is removed ends the daemon by itself, with exit
/// code 1, in its ordinary clean stop, with one notice and nothing else on
/// stderr. The name is not repaired, nothing of the daemon is left, and a
/// successor takes the directory.
#[test]
fn a_removed_data_lock_ends_the_daemon_by_itself_with_one_notice() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (mut daemon, stderr) = foreground(&sandbox, "removed", false);
    daemon.expect_ready(&sandbox.socket());
    let before = sandbox.status().expect("the owner answers before the loss");
    assert_eq!(
        before.ownership,
        orch_proto::ops::results::OwnershipStatus::Held
    );
    let lock = data_lock(&sandbox);
    remove_owned_lock(&sandbox);

    let exit = daemon.wait_exit(READY);
    assert_eq!(
        exit.code(),
        Some(LOST_LOCK),
        "{}",
        fs::read_to_string(&stderr).unwrap_or_default()
    );
    assert_eq!(
        fs::read_to_string(&stderr).expect("read the daemon's stderr"),
        format!("{LINE}\n"),
        "the notice once, and nothing else"
    );
    assert!(!lock.exists(), "the lost name is not recreated");
    assert!(
        !sandbox.socket().exists(),
        "the stopped owner left its socket"
    );
    assert!(
        !sandbox.endpoint_record().exists(),
        "the stopped owner left its record"
    );
    let after = sandbox.run(&["--json", "daemon", "status"]);
    assert!(!after.status.success(), "{after:?}");

    // Custody went with the stop, and only with it.
    let mut successor = start_ready(&sandbox, &[], "successor");
    assert!(sandbox.run(&["daemon", "stop"]).status.success());
    assert_eq!(
        successor.wait_exit(READY).code(),
        Some(0),
        "an asked-for stop"
    );
}

/// With logging on, the loss is one error line beside the one notice, and the
/// daemon ends the same way.
#[test]
fn a_removed_data_lock_is_logged_once_with_tracing_on() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (mut daemon, stderr) = foreground(&sandbox, "traced", true);
    daemon.expect_ready(&sandbox.socket());
    remove_owned_lock(&sandbox);

    let exit = daemon.wait_exit(READY);
    assert_eq!(
        exit.code(),
        Some(LOST_LOCK),
        "{}",
        fs::read_to_string(&stderr).unwrap_or_default()
    );
    one_line(&stderr);
    let text = fs::read_to_string(&stderr).expect("read the daemon's stderr");
    assert_eq!(
        text.lines()
            .filter(|line| line.contains("ownership_lost:"))
            .count(),
        1,
        "one error line: {text}"
    );
    assert!(text.contains(TRACED), "{text}");
}

/// Another inode at the lock name ends the daemon the same way. The
/// replacement is left as it was found, and the inode the daemon held stays
/// locked until the daemon has gone: custody is kept through the stop.
#[test]
fn a_replaced_data_lock_ends_the_daemon_and_keeps_custody_until_exit() {
    use std::os::unix::fs::PermissionsExt;

    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (mut daemon, stderr) = foreground(&sandbox, "replaced", false);
    daemon.expect_ready(&sandbox.socket());
    let lock = data_lock(&sandbox);
    // Beside the lock: a rename cannot take the inode to another file system,
    // and the data directory need not be on the one `/tmp` is on.
    let held = lock.with_file_name("held.lock");
    fs::rename(&lock, &held).expect("move the held inode aside");
    fs::write(&lock, b"replacement").expect("put another inode at the name");
    fs::set_permissions(&lock, fs::Permissions::from_mode(0o600))
        .expect("make the replacement private");
    assert!(!free(&held), "the owner still holds the inode it locked");
    assert!(free(&lock), "nobody holds the replacement");

    let exit = daemon.wait_exit(READY);
    assert_eq!(
        exit.code(),
        Some(LOST_LOCK),
        "{}",
        fs::read_to_string(&stderr).unwrap_or_default()
    );
    one_line(&stderr);
    assert_eq!(
        fs::read(&lock).expect("read the replacement"),
        b"replacement",
        "the replacement is neither rewritten nor removed"
    );
    assert!(held.exists(), "the held inode is not moved back");
    assert!(free(&held), "released with the owner's exit");
    assert!(
        !sandbox.socket().exists(),
        "the stopped owner left its socket"
    );
}

/// A detached daemon that lost its data lock writes the notice to its log
/// once and ends.
#[test]
fn a_detached_daemon_that_lost_its_data_lock_logs_one_notice_and_ends() {
    let sandbox = Sandbox::new();
    sandbox.init_project();
    let output = sandbox.run(&["daemon", "start", "--detach"]);
    assert!(output.status.success(), "{output:?}");
    let status = sandbox
        .status()
        .expect("the detached daemon answers after READY");
    let _owned = KillOnDrop(status.pid);
    remove_owned_lock(&sandbox);
    wait_dead(status.pid, "the detached daemon to end after the loss");
    let log = sandbox.state_dir().join("daemon.log");
    assert_eq!(
        fs::read_to_string(&log).expect("read the detached daemon's log"),
        format!("{LINE}\n")
    );
    assert!(
        !data_lock(&sandbox).exists(),
        "the lost name is not recreated"
    );
}

// Each child is ours, including on an assertion's unwind. Unlike DaemonChild,
// this fixture leaves stderr unread until the test reads it.
struct PipeDaemon(std::process::Child);

impl PipeDaemon {
    fn pid(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for PipeDaemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Fills the write end of a pipe until it would block, then returns it to
/// blocking mode: the daemon's stderr is genuinely full from then on.
fn saturate(filler: &mut std::io::PipeWriter) -> usize {
    use nix::fcntl::{FcntlArg, OFlag, fcntl};
    use std::io::Write;
    let flags = OFlag::from_bits_retain(
        fcntl(&*filler, FcntlArg::F_GETFL).expect("read the pipe's descriptor flags"),
    );
    fcntl(&*filler, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK))
        .expect("make the write end nonblocking");
    let mut filled = 0;
    for size in [4096, 1] {
        let bytes = vec![b'x'; size];
        loop {
            match filler.write(&bytes) {
                Ok(n) => {
                    assert!(n > 0);
                    filled += n;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("fill stderr: {e}"),
            }
        }
    }
    fcntl(&*filler, FcntlArg::F_SETFL(flags)).expect("restore the write end's flags");
    assert!(filled > 0, "the pipe took no filler");
    filled
}

/// A foreground daemon with dispatch on, as the 1.0 proofs ran it, whose
/// stderr is a pipe filled after READY with `workers` runtime threads. The
/// reader is the test's, so a notice waits behind the filler until it is read.
/// With `logging`, the daemon runs with `RUST_LOG=error`.
fn behind_a_full_stderr(
    sandbox: &Sandbox,
    workers: usize,
    logging: bool,
) -> (PipeDaemon, std::io::PipeReader, usize) {
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;
    use std::sync::mpsc;

    let (reader, mut filler) = std::io::pipe().expect("a stderr pipe");
    let mut command = sandbox.start_cmd(&["--dispatch", "on"]);
    if logging {
        command.env("RUST_LOG", "error");
    }
    command
        .env("TOKIO_WORKER_THREADS", workers.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(filler.try_clone().expect("the daemon's stderr"));
    let mut daemon = PipeDaemon(command.spawn().expect("spawn the daemon"));
    drop(command);
    let stdout = daemon.0.stdout.take().expect("the daemon's stdout");
    let (ready_tx, ready_rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let line = line.expect("a stdout line");
            if line.starts_with("listening ") {
                let _ = ready_tx.send(line);
                return;
            }
        }
    });
    assert_eq!(
        ready_rx
            .recv_timeout(READY)
            .expect("the daemon becomes READY"),
        format!("listening {}", sandbox.socket().display())
    );
    let status = sandbox.run(&["--json", "daemon", "status"]);
    assert!(status.status.success(), "{status:?}");
    let status: serde_json::Value = serde_json::from_slice(&status.stdout).expect("status JSON");
    assert_eq!(status["ownership"], "held");
    assert_eq!(status["dispatch"]["dispatch_on"], true);

    // Saturate AFTER readiness, as the 1.0 proofs do.
    let filled = saturate(&mut filler);
    drop(filler);
    (daemon, reader, filled)
}

/// The daemon has noticed the loss and is stopping: its socket is gone. It is
/// still running then, and its notice is waiting behind the filler of a full
/// stderr, so a reading from here on is a reading after genuine backpressure.
fn stopping_after_the_loss(sandbox: &Sandbox) {
    wait_for(READY, "the daemon to stop after the loss", || {
        (!sandbox.socket().exists()).then_some(())
    });
}

/// A full stderr holds up neither the loss nor the end, on one runtime worker
/// or two. The daemon notices the loss while its notice waits behind the
/// filler, and once the pipe is read, after that, the notice arrives: one
/// line, and nothing after it.
fn notice_behind_a_full_stderr_once_read(workers: usize) {
    use std::io::{BufRead, BufReader, Read};
    use std::sync::mpsc;

    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (mut daemon, reader, filled) = behind_a_full_stderr(&sandbox, workers, false);
    remove_owned_lock(&sandbox);
    stopping_after_the_loss(&sandbox);

    let (line_tx, line_rx) = mpsc::channel();
    let (rest_tx, rest_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = reader;
        let mut captured = vec![0; filled];
        reader.read_exact(&mut captured).expect("read the filler");
        assert!(captured.iter().all(|b| *b == b'x'));
        let mut buffered = BufReader::new(reader);
        let mut line = String::new();
        buffered.read_line(&mut line).expect("read the notice");
        let _ = line_tx.send(line);
        let mut rest = String::new();
        buffered
            .read_to_string(&mut rest)
            .expect("read to the daemon's end");
        let _ = rest_tx.send(rest);
    });
    assert_eq!(
        line_rx.recv_timeout(PROGRESS).expect("the notice"),
        format!("{LINE}\n")
    );
    let exit = ended(
        &mut daemon,
        &sandbox.socket(),
        "the end behind a full stderr",
    );
    assert_eq!(exit.code(), Some(LOST_LOCK));
    assert_eq!(
        rest_rx.recv_timeout(PROGRESS).expect("the daemon's end"),
        "",
        "nothing follows the one notice"
    );
    assert!(
        !sandbox.socket().exists(),
        "the stopped owner left its socket"
    );
}

#[test]
fn a_notice_pending_behind_a_full_stderr_is_read_once_on_one_worker() {
    notice_behind_a_full_stderr_once_read(1);
}

#[test]
fn a_notice_pending_behind_a_full_stderr_is_read_once_on_two_workers() {
    notice_behind_a_full_stderr_once_read(2);
}

/// With logging on, keep the saturated pipe unread until socket removal
/// confirms shutdown after loss. Drain it to read one notice followed by
/// one diagnostic.
#[test]
fn a_notice_behind_a_full_stderr_with_tracing_on_is_read_once_after_the_loss() {
    use std::io::Read;
    use std::sync::mpsc;

    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (mut daemon, reader, filled) = behind_a_full_stderr(&sandbox, 1, true);
    remove_owned_lock(&sandbox);
    stopping_after_the_loss(&sandbox);

    let (rest_tx, rest_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = reader;
        let mut captured = vec![0; filled];
        reader.read_exact(&mut captured).expect("read the filler");
        let mut rest = String::new();
        reader
            .read_to_string(&mut rest)
            .expect("read to the daemon's end");
        let _ = rest_tx.send(rest);
    });
    let exit = ended(
        &mut daemon,
        &sandbox.socket(),
        "the end behind a full, traced stderr",
    );
    assert_eq!(exit.code(), Some(LOST_LOCK));
    let rest = rest_rx.recv_timeout(PROGRESS).expect("the daemon's end");
    assert_eq!(
        rest.lines().filter(|line| *line == LINE).count(),
        1,
        "one notice: {rest}"
    );
    let traced: Vec<usize> = rest
        .lines()
        .enumerate()
        .filter(|(_, line)| line.contains("ownership_lost:"))
        .map(|(at, _)| at)
        .collect();
    assert_eq!(traced.len(), 1, "one error line: {rest}");
    let notice = rest
        .lines()
        .position(|line| line == LINE)
        .expect("the notice");
    assert!(
        traced[0] > notice,
        "the error line follows the notice: {rest}"
    );
    assert!(rest.contains(TRACED), "{rest}");
}

/// A notice that nobody reads is lost with the process, on one runtime worker
/// or two: the end waits for it only until its bound and is not held by it,
/// and the pipe holds the filler only.
fn notice_nobody_reads_is_lost_with_the_daemon(workers: usize) {
    use std::io::Read;
    use std::sync::mpsc;

    let sandbox = Sandbox::new();
    sandbox.init_project();
    let (mut daemon, reader, filled) = behind_a_full_stderr(&sandbox, workers, false);
    remove_owned_lock(&sandbox);

    let exit = ended(
        &mut daemon,
        &sandbox.socket(),
        "the end behind a full, unread stderr",
    );
    assert_eq!(exit.code(), Some(LOST_LOCK));
    assert!(
        !sandbox.socket().exists(),
        "the stopped owner left its socket"
    );
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = reader;
        let mut captured = Vec::new();
        reader.read_to_end(&mut captured).expect("read to the end");
        let _ = tx.send(captured);
    });
    assert_eq!(
        rx.recv_timeout(PROGRESS).expect("the pipe's end"),
        vec![b'x'; filled]
    );
}

#[test]
fn an_unread_notice_is_lost_with_the_daemon_on_one_worker() {
    notice_nobody_reads_is_lost_with_the_daemon(1);
}

#[test]
fn an_unread_notice_is_lost_with_the_daemon_on_two_workers() {
    notice_nobody_reads_is_lost_with_the_daemon(2);
}

// A registered status request can be cancelled by the ownership-loss sweep.
// Sequential probes permit that exact response once, then require Lost/OFF.
fn ownership_loss_probe(tolerated_cancellation: &mut bool, output: std::process::Output) -> bool {
    if !*tolerated_cancellation
        && output.status.code() == Some(1)
        && output.stdout.is_empty()
        && output.stderr == "  ✕ request cancelled before execution\n".as_bytes()
    {
        *tolerated_cancellation = true;
        eprintln!(
            "{:?}: tolerated transition-time cancellation: {output:?}",
            std::thread::current().name()
        );
        return false;
    }
    assert!(
        output.status.success(),
        "unexpected ownership-loss probe: {output:?}"
    );
    assert!(
        output.stderr.is_empty(),
        "unexpected status stderr: {output:?}"
    );
    let status: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("invalid ownership-loss status JSON");
    let dispatch_on = status["dispatch"]["dispatch_on"]
        .as_bool()
        .expect("missing or invalid dispatch_on");
    match status["ownership"].as_str() {
        Some("lost") => {
            assert!(!dispatch_on, "lost ownership with dispatch on: {status:?}");
            true
        }
        Some("held") => {
            assert!(
                !*tolerated_cancellation,
                "expected lost after transition-time cancellation: {status:?}"
            );
            false
        }
        _ => panic!("unexpected ownership-loss status: {status:?}"),
    }
}

mod ownership_loss_poll_tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::process::{ExitStatus, Output};

    fn reply(code: i32, stdout: &[u8], stderr: &[u8]) -> Output {
        Output {
            status: ExitStatus::from_raw(code << 8),
            stdout: stdout.to_vec(),
            stderr: stderr.to_vec(),
        }
    }

    fn status(ownership: &str, dispatch_on: bool) -> Output {
        reply(
            0,
            serde_json::json!({
                "ownership": ownership,
                "dispatch": {"dispatch_on": dispatch_on},
            })
            .to_string()
            .as_bytes(),
            b"",
        )
    }

    fn refusal() -> Output {
        reply(
            1,
            b"",
            "  ✕ request cancelled before execution\n".as_bytes(),
        )
    }

    fn decisions(replies: Vec<Output>) -> (Vec<bool>, bool) {
        let mut tolerated = false;
        let decisions = replies
            .into_iter()
            .map(|reply| ownership_loss_probe(&mut tolerated, reply))
            .collect();
        (decisions, tolerated)
    }

    #[test]
    fn held_then_lost_off_completes_without_tolerance() {
        assert_eq!(
            decisions(vec![status("held", true), status("lost", false)]),
            (vec![false, true], false)
        );
    }

    #[test]
    fn repeated_held_then_lost_off_completes_without_tolerance() {
        assert_eq!(
            decisions(vec![
                status("held", true),
                status("held", true),
                status("lost", false)
            ]),
            (vec![false, false, true], false)
        );
    }

    #[test]
    fn refusal_then_lost_off_completes() {
        assert_eq!(
            decisions(vec![refusal(), status("lost", false)]),
            (vec![false, true], true)
        );
    }

    #[test]
    fn held_then_refusal_then_lost_off_completes() {
        assert_eq!(
            decisions(vec![status("held", true), refusal(), status("lost", false)]),
            (vec![false, false, true], true)
        );
    }

    #[test]
    #[should_panic(expected = "unexpected ownership-loss probe:")]
    fn refusal_then_refusal_fails_immediately() {
        decisions(vec![refusal(), refusal()]);
    }

    #[test]
    #[should_panic(expected = "expected lost after transition-time cancellation:")]
    fn refusal_then_held_fails_immediately() {
        decisions(vec![refusal(), status("held", true)]);
    }

    #[test]
    #[should_panic(expected = "unexpected ownership-loss probe:")]
    fn refusal_then_unrelated_error_fails_immediately() {
        decisions(vec![refusal(), reply(7, b"", b"daemon unavailable\n")]);
    }

    #[test]
    fn wrong_exit_stdout_stderr_and_signals_fail_before_or_after_refusal() {
        let mut signal = refusal();
        signal.status = ExitStatus::from_raw(15);
        let mut stdout = refusal();
        stdout.stdout = b"unexpected".to_vec();
        let mut exit = refusal();
        exit.status = ExitStatus::from_raw(7 << 8);
        let mut success = refusal();
        success.status = ExitStatus::from_raw(0);
        let mut whitespace = refusal();
        whitespace.stderr.insert(0, b' ');
        let mut newline = refusal();
        newline.stderr.pop();
        let mut trailing = refusal();
        trailing.stderr.extend_from_slice(b"extra\n");
        let mut success_stderr = status("lost", false);
        success_stderr.stderr = b"unexpected\n".to_vec();
        let invalid = [
            ("signal", signal),
            ("stdout", stdout),
            ("exit", exit),
            ("success cancellation", success),
            ("whitespace", whitespace),
            ("newline", newline),
            ("trailing bytes", trailing),
            ("other stderr", reply(1, b"", b"another error\n")),
            ("success stderr", success_stderr),
        ];
        for (name, output) in invalid {
            for after_refusal in [false, true] {
                let mut tolerated = false;
                if after_refusal {
                    ownership_loss_probe(&mut tolerated, refusal());
                }
                assert!(
                    catch_unwind(AssertUnwindSafe(|| ownership_loss_probe(
                        &mut tolerated,
                        output.clone()
                    )))
                    .is_err(),
                    "accepted {name}, after_refusal={after_refusal}: {output:?}"
                );
            }
        }
    }

    #[test]
    fn malformed_or_invalid_status_and_lost_on_fail_before_or_after_refusal() {
        let mut invalid = vec![status("lost", true), status("unknown", false)];
        for json in [
            "",
            "{",
            "{}",
            "[]",
            r#"{"ownership":"held"}"#,
            r#"{"ownership":"lost","dispatch":{"dispatch_on":"false"}}"#,
        ] {
            invalid.push(reply(0, json.as_bytes(), b""));
        }
        for output in invalid {
            for after_refusal in [false, true] {
                let mut tolerated = false;
                if after_refusal {
                    ownership_loss_probe(&mut tolerated, refusal());
                }
                assert!(
                    catch_unwind(AssertUnwindSafe(|| ownership_loss_probe(
                        &mut tolerated,
                        output.clone()
                    )))
                    .is_err(),
                    "accepted invalid status, after_refusal={after_refusal}: {output:?}"
                );
            }
        }
    }
}
