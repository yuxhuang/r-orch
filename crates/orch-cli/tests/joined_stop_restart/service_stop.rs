//! What a service that runs the daemon relies on when it stops it (R139): the
//! installed `daemon stop` ends with a definite answer, the stop ends the
//! agent's whole process group, and the data lock is not free before the stop
//! record has its name. A service manager's own kill time has to be longer
//! than [`STOP_LIMIT`]; orch ships no service unit and states no such value.
//!
//! The `stop_command_wait_*`, `lock_witness_*` and `stand_in_*` tests judge
//! the checks alone and start no daemon. Every other test runs in hosted CI
//! only.

use super::teardown::OwnedGroup;
use super::*;
use nix::sys::signal::{kill, killpg};
use orch_core::process::DEFAULT_KILL_GRACE;
use orch_proto::handshake::STOP_COMPLETION_TIMEOUT;

/// What `daemon stop` prints when the daemon answers that its stop failed. A
/// client whose own wait ran out, or that lost the daemon, prints another line.
const STOP_FAILED: &str = "daemon shutdown cleanup failed; recovery evidence was retained";
/// How long a process group that was killed may take to close its files.
const GONE: Duration = Duration::from_secs(1);
/// Long enough for a witness that does not wait to have reported, and for a
/// script that TERM ends to have ended.
const SETTLE: Duration = Duration::from_millis(200);

// ── the first moment the data lock is free ────────────────────────────────

/// A process that waits in the kernel for the lock of `lock` and, once it is
/// given it, says whether `record` then exists. The wait starts while the lock
/// is held by another, so its answer is about the first release: nothing is
/// sampled. A release that is taken back before the waiter runs can be missed.
const WITNESS: &str = r#"
import fcntl, os, sys
fd = os.open(sys.argv[1], os.O_RDONLY)
try:
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    print("waiting", flush=True)
else:
    print("nobody held the lock", flush=True)
    sys.exit(1)
fcntl.flock(fd, fcntl.LOCK_EX)
print("published" if os.path.isfile(sys.argv[2]) else "unpublished", flush=True)
"#;

struct LockWitness {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl LockWitness {
    /// A witness of `lock`, which somebody must hold now.
    fn start(home: &Path, lock: &Path, record: &Path) -> LockWitness {
        let mut command = Command::new("/usr/bin/python3");
        command
            .env_clear()
            .env("HOME", home)
            .env("TMPDIR", home)
            .process_group(0)
            .args(["-I", "-c", WITNESS])
            .arg(lock)
            .arg(record)
            .stdin(Stdio::null())
            .stdout(Stdio::piped());
        let mut child = command.spawn().expect("start the lock witness");
        let stdout = child.stdout.take().expect("the witness's output");
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let witness = LockWitness { child, lines };
        assert_eq!(witness.next(CALL).as_deref(), Some("waiting"));
        witness
    }

    /// The witness's next line, or nothing where none came within `within`.
    fn next(&self, within: Duration) -> Option<String> {
        self.lines.recv_timeout(within).ok()
    }
}

impl Drop for LockWitness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A held lock file and the record's path, in a folder of their own.
fn held_lock() -> (tempfile::TempDir, PathBuf, Flock<fs::File>) {
    let dir = native::scratch("witness-");
    let path = dir.path().join("orch.lock");
    let file = fs::File::create(&path).expect("create the lock file");
    let lock = Flock::lock(file, FlockArg::LockExclusiveNonblock)
        .map_err(|(_, error)| error)
        .expect("take the lock");
    (dir, path, lock)
}

#[test]
fn lock_witness_stays_silent_while_the_lock_is_held() {
    let (dir, path, _lock) = held_lock();
    let witness = LockWitness::start(dir.path(), &path, &dir.path().join(RECORD));
    assert_eq!(witness.next(SETTLE), None);
}

#[test]
fn lock_witness_reports_a_release_after_the_record_as_published() {
    let (dir, path, lock) = held_lock();
    let record = dir.path().join(RECORD);
    let witness = LockWitness::start(dir.path(), &path, &record);
    fs::write(&record, "synthetic").expect("publish the record");
    drop(lock);
    assert_eq!(witness.next(CALL).as_deref(), Some("published"));
}

#[test]
fn lock_witness_reports_a_release_before_the_record_as_unpublished() {
    let (dir, path, lock) = held_lock();
    let record = dir.path().join(RECORD);
    let witness = LockWitness::start(dir.path(), &path, &record);
    drop(lock);
    let first = witness.next(CALL);
    // Published too late: the witness has already answered.
    fs::write(&record, "synthetic").expect("publish the record");
    assert_eq!(first.as_deref(), Some("unpublished"));
}

const RECORD: &str = "events-at-stop";

// ── the agent that ignores TERM ───────────────────────────────────────────

/// The fake agent in a group of its own, told to ignore TERM or not, once it
/// has printed and holds its lock.
fn stand_in_agent(ignore_term: bool) -> (tempfile::TempDir, OwnedGroup, AgentGroup) {
    let dir = native::scratch("agent-");
    let script = dir.path().join("agent.sh");
    fs::write(&script, AGENT).expect("write the fake agent");
    if ignore_term {
        fs::write(dir.path().join(IGNORE_TERM), "").expect("ask it to ignore TERM");
    }
    let mut command = quiet("/bin/sh", dir.path());
    command.arg(&script).arg(dir.path());
    let leader = OwnedGroup::start(command);
    let printed = dir.path().join("printed-1");
    wait_for(CALL, "the stand-in to print", || {
        printed.exists().then_some(())
    });
    let pid = u32::try_from(leader.pid().as_raw()).expect("a pid");
    let group = AgentGroup::of(dir.path(), pid);
    (dir, leader, group)
}

#[test]
fn stand_in_told_to_ignore_term_outlives_a_term_to_its_group() {
    let (_dir, leader, group) = stand_in_agent(true);
    // The leader is not reaped, so the group's number is still ours.
    killpg(leader.pid(), Signal::SIGTERM).expect("TERM the group");
    std::thread::sleep(SETTLE);
    assert_eq!((leader.running(), group.running()), (true, true));
}

#[test]
fn stand_in_not_told_to_ignore_term_is_ended_by_a_term_to_its_group() {
    let (_dir, leader, group) = stand_in_agent(false);
    killpg(leader.pid(), Signal::SIGTERM).expect("TERM the group");
    wait_for(CALL, "the whole group to end", || {
        (!group.running()).then_some(())
    });
    assert!(!leader.running());
}

#[test]
fn stand_in_group_check_still_sees_the_child_of_a_dead_leader() {
    let (_dir, leader, group) = stand_in_agent(true);
    kill(leader.pid(), Signal::SIGKILL).expect("kill the leader alone");
    wait_for(CALL, "the leader to end", || {
        (!leader.running()).then_some(())
    });
    std::thread::sleep(SETTLE);
    let seen = group.running();
    group.end_and_wait();
    assert!(seen, "a child that outlived its leader was not seen to run");
}

// ── the installed stop path's wait ────────────────────────────────────────

#[test]
fn stop_command_wait_outlasts_the_whole_stop() {
    assert!(
        STOP_COMPLETION_TIMEOUT > STOP_LIMIT,
        "`daemon stop` gives up after {STOP_COMPLETION_TIMEOUT:?}, a stop may take {STOP_LIMIT:?}"
    );
}

// ── hosted only ───────────────────────────────────────────────────────────

#[test]
fn a_stop_command_that_loses_output_gets_the_daemons_failure_inside_the_stop_bound() {
    let mut scene = Scene::start();
    let lock = WriteLock::take(&scene);
    scene.cue(2);
    scene.wait_printed(2);
    std::thread::sleep(PIPE_SETTLE);

    let sandbox = &scene.sandbox;
    let daemon = &mut scene.daemon;
    let asked = Instant::now();
    let (stop, status) = std::thread::scope(|scope| {
        let command = scope.spawn(|| sandbox.run(&["daemon", "stop"]));
        let status = exit_of_stop(daemon, asked);
        (command.join().expect("the stop command"), status)
    });

    let said = text(&stop.stderr);
    assert_eq!(
        (
            status.success(),
            stop.status.success(),
            said.contains(STOP_FAILED),
            names_lost_run(&scene.daemon.stderr(), &scene.run),
        ),
        (false, false, true, true),
        "daemon stop said {said}; daemon said {}",
        scene.daemon.stderr()
    );
    lock.release();
    let (rows, gaps) = scene.restart_and_read("successor");
    check_numbers(&scene.first_rows, &rows, &gaps).expect("after the release and the restart");
}

#[test]
fn the_data_lock_is_first_free_only_once_the_stop_record_is_published() {
    let mut scene = Scene::start();
    let lock = WriteLock::take(&scene);
    scene.cue(2);
    scene.wait_printed(2);
    std::thread::sleep(PIPE_SETTLE);
    let data = native::data_dir(&scene.sandbox.root());
    let witness = LockWitness::start(
        scene.sandbox.short_dir(),
        &data.join("orch.lock"),
        &scene.stop_record(),
    );

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    exit_of_stop(&mut scene.daemon, asked);

    assert_eq!(witness.next(CALL).as_deref(), Some("published"));
    lock.release();
    let (rows, gaps) = scene.restart_and_read("successor");
    check_numbers(&scene.first_rows, &rows, &gaps).expect("after the release and the restart");
}

#[test]
fn a_stop_ends_an_agent_and_its_child_that_ignore_term_inside_the_stop_bound() {
    let mut scene = Scene::start_with(|sandbox, _| {
        fs::write(sandbox.short_dir().join(IGNORE_TERM), "").expect("ask it to ignore TERM");
    });
    assert!(scene.agent.running(), "the agent ended before the stop");

    let asked = Instant::now();
    scene.daemon.signal(Signal::SIGTERM);
    exit_of_stop(&mut scene.daemon, asked);
    let took = asked.elapsed();

    wait_for(GONE, "the agent's group to be gone", || {
        (!scene.agent.running()).then_some(())
    });
    assert!(
        took >= DEFAULT_KILL_GRACE,
        "setup miss: the agent did not use its grace, the stop took {took:?}"
    );
    scene.assert_restart_covers_every_number();
}
