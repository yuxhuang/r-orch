//! Who may signal a process group, and when. A group is named by its leader's
//! pid, and that number is the leader's only until the leader is reaped. So a
//! gate helper's group is killed before its leader is reaped, and a daemon's
//! group is left alone once the daemon has been.
//!
//! The controls here start shell scripts of their own and no daemon. A script
//! holds `alive.lock` for as long as it or a child of it lives. None is
//! signalled by number from a test: a survivor is asked to end by a file.

use super::*;
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid};

// ── the owned group of a gate helper ──────────────────────────────────────

/// Whether `pid` still runs. It looks without reaping, so the number stays the
/// child's. A child that cannot be waited for does not run.
fn runs_unreaped(pid: Pid) -> bool {
    let flags = WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT;
    matches!(waitid(Id::Pid(pid), flags), Ok(WaitStatus::StillAlive))
}

/// A helper in a process group of its own, with all that it starts. The group
/// is killed however the test ends its hold: after the helper's own exit, at
/// the deadline, or when a failed assertion drops the value.
pub struct OwnedGroup {
    leader: Child,
    /// The leader has been reaped, so its number is no longer ours.
    released: bool,
}

impl OwnedGroup {
    pub fn start(mut command: Command) -> OwnedGroup {
        let leader = command
            .process_group(0)
            .spawn()
            .expect("start a helper in its own group");
        OwnedGroup {
            leader,
            released: false,
        }
    }

    pub fn pid(&self) -> Pid {
        Pid::from_raw(self.leader.id().cast_signed())
    }

    pub fn running(&self) -> bool {
        !self.released && runs_unreaped(self.pid())
    }

    /// Wait for the leader to exit by itself, then end the group. Nothing where
    /// it was still running after `within` and had to be ended.
    pub fn finish(mut self, within: Duration) -> Option<ExitStatus> {
        let deadline = Instant::now() + within;
        while self.running() {
            if Instant::now() >= deadline {
                return None;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        self.end()
    }

    /// Kill the group while its unreaped leader keeps the number ours, then
    /// reap the leader.
    fn end(&mut self) -> Option<ExitStatus> {
        if self.released {
            return None;
        }
        self.released = true;
        let _ = nix::sys::signal::killpg(self.pid(), Signal::SIGKILL);
        // Reaches a leader that the group signal missed.
        let _ = self.leader.kill();
        self.leader.wait().ok()
    }
}

impl Drop for OwnedGroup {
    fn drop(&mut self) {
        self.end();
    }
}

// ── the stand-ins ─────────────────────────────────────────────────────────

/// A compiler that starts a child and then never ends. With `fail` in its
/// folder it fails instead, and leaves the child behind.
const COMPILER: &str = r#"#!/bin/sh
dir=$1
exec 9>"$dir/alive.lock"
/usr/bin/flock -n 9 || exit 2
/bin/sleep 30 &
: > "$dir/started"
[ ! -e "$dir/fail" ] || exit 1
wait
"#;

/// A daemon's stand-in with one more member of its group, which answers `ping`
/// with `pong` and ends at `end-group`. With `stay` in its folder the leader
/// waits for that member; without, it exits.
const LEAVES_A_MEMBER: &str = r#"#!/bin/sh
dir=$1
(
    exec 9>"$dir/alive.lock"
    /usr/bin/flock -n 9 || exit 1
    : > "$dir/started"
    turns=0
    while [ ! -e "$dir/end-group" ] && [ "$turns" -lt 600 ]; do
        [ ! -e "$dir/ping" ] || : > "$dir/pong"
        turns=$((turns + 1))
        /bin/sleep 0.05
    done
) &
[ ! -e "$dir/stay" ] || wait
exit 0
"#;

/// A folder of its own with `script` in it and the flags it is to find. The
/// command names no process group: what holds it has to give it one.
fn stand_in(script: &str, flags: &[&str]) -> (tempfile::TempDir, Command) {
    let dir = native::scratch("teardown-");
    let path = dir.path().join("stand-in.sh");
    fs::write(&path, script).expect("write the stand-in");
    for flag in flags {
        fs::write(dir.path().join(flag), "").expect("write a flag");
    }
    let mut command = Command::new("/bin/sh");
    command
        .env_clear()
        .current_dir(dir.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .arg(&path)
        .arg(dir.path());
    (dir, command)
}

/// The members that hold `dir`'s lock. Dropping it asks them to end.
fn members(dir: &Path) -> AgentGroup {
    AgentGroup {
        dir: dir.to_owned(),
    }
}

fn wait_started(dir: &Path) {
    let started = dir.join("started");
    wait_for(READY, "the stand-in to start its child", || {
        started.exists().then_some(())
    });
}

/// Whether no process holds `dir`'s lock any more. The kill that frees it is
/// not waited for by its sender, so this gives it a moment.
fn lock_came_free(dir: &Path) -> bool {
    let members = members(dir);
    let deadline = Instant::now() + Duration::from_secs(5);
    while members.running() {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    true
}

// ── the gate helpers ──────────────────────────────────────────────────────

#[test]
fn a_stalled_compiler_is_ended_with_all_it_started_at_the_deadline() {
    let (dir, compiler) = stand_in(COMPILER, &[]);
    let within = Duration::from_secs(3);
    let built = ordered_stop::compile_gate(compiler, dir.path(), within);
    assert!(
        dir.path().join("started").exists(),
        "the stand-in had started no child by the deadline"
    );
    assert_eq!(
        (built, lock_came_free(dir.path())),
        (Err(format!("the compiler did not end in {within:?}")), true)
    );
}

#[test]
fn a_failed_compiler_leaves_nothing_it_started_behind() {
    let (dir, compiler) = stand_in(COMPILER, &["fail"]);
    let built = ordered_stop::compile_gate(compiler, dir.path(), CALL);
    assert!(
        dir.path().join("started").exists(),
        "the stand-in started no child"
    );
    let failed = built.is_err_and(|why| why.contains("exit status: 1"));
    assert_eq!((failed, lock_came_free(dir.path())), (true, true));
}

#[test]
fn a_gate_helper_dropped_while_it_runs_takes_its_group_along() {
    let (dir, command) = stand_in(COMPILER, &[]);
    let helper = OwnedGroup::start(command);
    wait_started(dir.path());
    assert!(members(dir.path()).running(), "the helper holds no lock");

    drop(helper);

    assert!(lock_came_free(dir.path()), "a member outlived the drop");
}

// ── the daemon's teardown ─────────────────────────────────────────────────

/// A stand-in held as the daemon is, once its other member runs.
fn held_as_a_daemon(flags: &[&str]) -> (tempfile::TempDir, DaemonChild) {
    let (dir, mut command) = stand_in(LEAVES_A_MEMBER, flags);
    // A group of its own, as `Sandbox::orch` gives the daemon.
    let child = command
        .stdout(Stdio::piped())
        .process_group(0)
        .spawn()
        .expect("start the stand-in");
    let daemon = DaemonChild::adopt(child, dir.path().join("stand-in.err"));
    wait_started(dir.path());
    (dir, daemon)
}

/// Whether the other member is alive now that the daemon's handle is gone. It
/// is asked after the fact, and a killed process cannot answer.
fn member_survives(dir: &Path) -> bool {
    let members = members(dir);
    fs::write(dir.join("ping"), "").expect("ask the member");
    wait_for(READY, "the member to answer or to be gone", || {
        if dir.join("pong").exists() {
            Some(true)
        } else {
            (!members.running()).then_some(false)
        }
    })
}

#[test]
fn a_crashed_and_reaped_daemons_group_is_not_signalled_at_teardown() {
    let (dir, mut daemon) = held_as_a_daemon(&["stay"]);
    assert_eq!(daemon.crash().signal(), Some(Signal::SIGKILL as i32));

    drop(daemon);

    assert!(
        member_survives(dir.path()),
        "a released number was signalled"
    );
}

#[test]
fn a_stopped_and_reaped_daemons_group_is_not_signalled_at_teardown() {
    let (dir, mut daemon) = held_as_a_daemon(&[]);
    assert_eq!(daemon.wait_exit(READY).code(), Some(0));

    drop(daemon);

    assert!(
        member_survives(dir.path()),
        "a released number was signalled"
    );
}

/// The member keeps the stdout pipe open, so the exit is seen by looking at the
/// child and not by the end of its output.
#[test]
fn a_daemon_reaped_while_awaiting_readiness_is_not_signalled_at_teardown() {
    let (dir, mut daemon) = held_as_a_daemon(&[]);
    let outcome = daemon.outcome(READY);
    assert!(
        matches!(outcome, Outcome::Exited(status) if status.success()),
        "{outcome:?}"
    );

    drop(daemon);

    assert!(
        member_survives(dir.path()),
        "a released number was signalled"
    );
}

#[test]
fn a_failing_case_ends_the_whole_group_of_a_daemon_that_still_runs() {
    let (dir, mut daemon) = held_as_a_daemon(&["stay"]);

    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        daemon.wait_exit(Duration::ZERO);
    }));

    assert!(unwound.is_err(), "the stand-in had ended by itself");
    assert!(!member_survives(dir.path()), "the group outlived the case");
}

#[test]
fn an_exited_and_unreaped_daemons_group_is_ended_at_teardown() {
    let (dir, daemon) = held_as_a_daemon(&[]);
    let pid = Pid::from_raw(daemon.pid.cast_signed());
    wait_for(READY, "the stand-in to exit", || {
        (!runs_unreaped(pid)).then_some(())
    });

    drop(daemon);

    assert!(
        !member_survives(dir.path()),
        "the group of an unreaped daemon was left"
    );
}
