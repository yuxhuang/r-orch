//! The shared test-daemon helper (`tests/common/daemon.rs`) keeps its promises:
//! isolated short socket, readiness, clean stop, and a teardown that catches a
//! leaked process. If these fail, every fixture built on the helper is suspect.

#[path = "common/daemon.rs"]
mod daemon;

use std::ffi::OsString;
use std::io::Write;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::process::CommandExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use daemon::{Ancestry, Proc, Survivors, TestDaemon, ancestry, find_survivors, process_table};
#[cfg(target_os = "linux")]
use daemon::{Leader, leader_of, observe, reap};
#[cfg(target_os = "linux")]
use std::io::{self, BufRead, BufReader, Read};

/// An initialised project plus private HOME, both under one tempdir.
struct Fixture {
    dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Fixture {
        let dir = tempfile::Builder::new()
            .prefix("orch-fixture-daemon-")
            .tempdir()
            .expect("tempdir");
        std::fs::create_dir_all(dir.path().join("home")).expect("home");
        std::fs::create_dir_all(dir.path().join("p")).expect("project");
        let output = Command::new(env!("CARGO_BIN_EXE_orch"))
            .env_clear()
            .current_dir(dir.path().join("p"))
            .env("HOME", dir.path().join("home"))
            .env("PATH", "/usr/bin:/bin")
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                dir.path().join("home/global.yml"),
            )
            .args(["init", "--name", "fx", "--adapter", "shell"])
            .output()
            .expect("run orch init");
        assert!(
            output.status.success(),
            "init: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Fixture { dir }
    }

    fn root(&self) -> PathBuf {
        self.dir.path().join("p")
    }

    fn home(&self) -> PathBuf {
        self.dir.path().join("home")
    }

    fn start(&self) -> TestDaemon {
        TestDaemon::start(&self.root(), &self.home())
    }
}

fn alive(pid: u32) -> bool {
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap()),
        None,
    )
    .is_ok()
}

#[test]
fn the_socket_is_a_short_private_path_under_tmp() {
    let fx = Fixture::new();
    let daemon = fx.start();
    assert_short_private_socket(&daemon);
}

fn assert_short_private_socket(daemon: &TestDaemon) {
    assert!(
        daemon.socket().as_os_str().len() <= 100,
        "{} is {} bytes",
        daemon.socket().to_string_lossy(),
        daemon.socket().as_os_str().len()
    );
    let tmp = std::path::absolute(std::env::temp_dir()).unwrap();
    let expected_parent = if tmp.join("otd-000000/s").as_os_str().len() <= 100 {
        tmp.as_path()
    } else {
        std::path::Path::new("/tmp")
    };
    let socket_dir = daemon.socket().parent().unwrap();
    assert_eq!(socket_dir.parent(), Some(expected_parent));
    assert!(
        socket_dir
            .file_name()
            .unwrap()
            .as_encoded_bytes()
            .starts_with(b"otd-"),
        "{}",
        daemon.socket().to_string_lossy()
    );
    let mode = std::os::unix::fs::PermissionsExt::mode(
        &std::fs::metadata(daemon.socket_dir())
            .unwrap()
            .permissions(),
    );
    assert_eq!(mode & 0o777, 0o700, "socket dir must be private");
}

#[test]
fn a_non_utf8_tmpdir_can_use_all_100_socket_bytes() {
    const FIXTURE_DIR: &str = "FIXTURE_DAEMON_BOUNDARY_PROJECT";
    if let Some(fixture_dir) = std::env::var_os(FIXTURE_DIR) {
        let fixture_dir = PathBuf::from(fixture_dir);
        let daemon = TestDaemon::start(&fixture_dir.join("p"), &fixture_dir.join("home"));
        assert_eq!(daemon.socket().as_os_str().len(), 100);
        assert!(daemon.socket().to_string_lossy().len() > 100);
        assert_short_private_socket(&daemon);
        return;
    }

    let fx = Fixture::new();
    let tmp = std::path::absolute(std::env::temp_dir()).unwrap();
    let root = if tmp.as_os_str().len() <= 60 {
        tmp.as_path()
    } else {
        std::path::Path::new("/tmp")
    };
    let scratch = tempfile::tempdir_in(root).unwrap();
    let name_len = 100 - scratch.path().join("otd-000000/s").as_os_str().len() - 1;
    let mut name = vec![b'a'; name_len];
    name[0] = 0xff;
    let raw_tmpdir = scratch.path().join(OsString::from_vec(name));
    std::fs::create_dir(&raw_tmpdir).unwrap();

    // Override TMPDIR only in the child test process.
    let output = Command::new(std::env::current_exe().unwrap())
        .env_clear()
        .env(FIXTURE_DIR, fx.dir.path())
        .env("TMPDIR", &raw_tmpdir)
        .args(["--exact", "a_non_utf8_tmpdir_can_use_all_100_socket_bytes"])
        .output()
        .expect("run socket boundary case");
    assert!(
        output.status.success(),
        "socket boundary case failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "child must run the boundary case"
    );
}

#[test]
fn a_started_daemon_answers_status_on_its_own_socket() {
    let fx = Fixture::new();
    let daemon = fx.start();
    let out = daemon.control(&["daemon", "status", "--json"]);
    assert!(
        out.status.success(),
        "status failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&out.stdout).expect("status json");
    assert_eq!(value["pid"].as_u64(), Some(u64::from(daemon.pid())));
}

#[test]
fn a_client_with_the_applied_env_reaches_the_daemon_and_one_without_it_does_not() {
    let fx = Fixture::new();
    let daemon = fx.start();
    let mut with = Command::new(env!("CARGO_BIN_EXE_orch"));
    with.current_dir(fx.root())
        .env("HOME", fx.home())
        .env("PATH", "/usr/bin:/bin")
        .args(["daemon", "status"]);
    daemon.apply(&mut with);
    assert!(with.output().unwrap().status.success());

    let mut without = Command::new(env!("CARGO_BIN_EXE_orch"));
    without
        .current_dir(fx.root())
        .env("HOME", fx.home())
        .env("PATH", "/usr/bin:/bin")
        .env("ORCH_SOCKET", "/tmp/otd-nonexistent/s")
        .args(["daemon", "status"]);
    assert!(
        !without.output().unwrap().status.success(),
        "a wrong socket must not reach the test daemon"
    );
}

#[test]
fn shutdown_stops_the_daemon_and_leaves_no_process_behind() {
    let fx = Fixture::new();
    let daemon = fx.start();
    let pid = daemon.pid();
    let group = i32::try_from(pid).unwrap();
    daemon.shutdown();
    assert!(!alive(pid), "daemon pid {pid} still alive");
    assert!(
        !process_table().iter().any(|p| p.pgid == group),
        "a process is still in the daemon's group {group}"
    );
}

#[test]
fn dropping_without_shutdown_still_stops_the_daemon() {
    let fx = Fixture::new();
    let pid = {
        let daemon = fx.start();
        daemon.pid()
    };
    assert!(!alive(pid), "daemon pid {pid} outlived its guard");
}

#[test]
fn teardown_of_an_already_crashed_daemon_is_clean() {
    let fx = Fixture::new();
    let daemon = fx.start();
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(i32::try_from(daemon.pid()).unwrap()),
        nix::sys::signal::Signal::SIGKILL,
    )
    .unwrap();
    daemon.shutdown();
}

/// A long-lived process that left both the daemon's group and this test's
/// process tree, as an escaped descendant has: a shell starts it and exits.
/// It holds this test's pipes and ends when its stdin closes, so it is never
/// signalled by number.
#[cfg(target_os = "linux")]
struct Orphan {
    pid: i32,
    shell: std::process::Child,
    stdin: Option<std::process::ChildStdin>,
    /// Its stdout, see [`read_outcomes`]; `None` only until the reader starts.
    lines: Option<Receiver<io::Result<Option<String>>>>,
}

/// The lines of `output`, then `Ok(None)` at its end of file, or else the error
/// that cut it short.
#[cfg(target_os = "linux")]
fn read_outcomes(output: impl Read + Send + 'static) -> Receiver<io::Result<Option<String>>> {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            let failed = line.is_err();
            if tx.send(line.map(Some)).is_err() || failed {
                return;
            }
        }
        let _ = tx.send(Ok(None));
    });
    rx
}

#[cfg(target_os = "linux")]
impl Orphan {
    const WAIT: Duration = Duration::from_secs(30);

    /// `program` must echo or answer the line [`Orphan::answers`] writes.
    fn spawn(program: &str, args: &[&str], cwd: &Path, home: &Path) -> Self {
        // A background job gets `/dev/null` as stdin unless redirected.
        let script = r#"exec 3<&0; "$@" <&3 3<&- 2>/dev/null & echo $!"#;
        let shell = Command::new("/bin/sh")
            .env_clear()
            .env("HOME", home)
            .env("PATH", "/usr/bin:/bin")
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", home.join("global.yml"))
            .current_dir(cwd)
            .args(["-c", script, "sh", program])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .expect("spawn the launching shell");
        let deadline = Instant::now() + Self::WAIT;
        // The guard is in place before anything else can fail.
        let mut orphan = Orphan {
            pid: 0,
            shell,
            stdin: None,
            lines: None,
        };
        // Taken now: `wait` closes a stdin the child still owns.
        orphan.stdin = orphan.shell.stdin.take();
        let stdout = orphan.shell.stdout.take().expect("piped stdout");
        orphan.lines = Some(read_outcomes(stdout));
        let pid = orphan
            .line(deadline)
            .expect("a readable stdout")
            .expect("the orphan's pid");
        orphan.pid = pid.trim().parse().expect("a pid");
        let status = loop {
            if let Some(status) = orphan.shell.try_wait().expect("poll the shell") {
                break status;
            }
            assert!(Instant::now() < deadline, "the launching shell did not end");
            std::thread::sleep(Duration::from_millis(20));
        };
        assert!(status.success(), "the launching shell failed: {status}");
        // An answer also proves the job is past its `exec`.
        assert!(orphan.answers(deadline), "{program} did not start");
        orphan
    }

    /// The next line of its stdout; `Ok(None)` at end of file.
    fn line(&self, deadline: Instant) -> io::Result<Option<String>> {
        self.lines
            .as_ref()
            .expect("stdout is being read")
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("a line, end of file or a read error within the deadline")
    }

    /// Whether it is still there to answer one request.
    fn answers(&mut self, deadline: Instant) -> bool {
        let stdin = self.stdin.as_mut().expect("stdin is open");
        writeln!(stdin, r#"{{"jsonrpc":"2.0","id":1,"method":"ping"}}"#).is_ok()
            && matches!(self.line(deadline), Ok(Some(_)))
    }

    /// Close its stdin and see it go.
    fn end(mut self) {
        self.stdin = None;
        let last = self.line(Instant::now() + Self::WAIT);
        assert!(matches!(last, Ok(None)), "no end of file: {last:?}");
    }
}

#[cfg(target_os = "linux")]
impl Drop for Orphan {
    fn drop(&mut self) {
        self.stdin = None;
        let _ = self.shell.kill();
        let _ = self.shell.wait();
    }
}

/// A client of the fixture: this test's own child, in its own group.
#[cfg(target_os = "linux")]
struct Client(std::process::Child);

#[cfg(target_os = "linux")]
impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn teardown_reports_an_escaped_child_and_leaves_test_owned_front_ends_alone() {
    let fx = Fixture::new();
    let other = Fixture::new();
    let daemon = fx.start();
    let orch = env!("CARGO_BIN_EXE_orch");
    let mut escaped = Orphan::spawn(orch, &["mcp"], &fx.root(), &fx.home());
    // The same binary in somebody else's folder, and another binary in ours.
    let mut foreign_cwd = Orphan::spawn(orch, &["mcp"], &other.root(), &other.home());
    let mut foreign_binary = Orphan::spawn("/bin/cat", &[], &fx.root(), &fx.home());
    // The same binary in our folder, but still this test's child.
    let mut client = Client(
        Command::new(orch)
            .env_clear()
            .env("HOME", fx.home())
            .env("PATH", "/usr/bin:/bin")
            .env("ORCHESTRY_GLOBAL_CONFIG_PATH", fx.home().join("global.yml"))
            .current_dir(fx.root())
            .arg("mcp")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .expect("spawn a client"),
    );

    let report = catch_unwind(AssertUnwindSafe(|| daemon.shutdown()))
        .expect_err("a survivor must fail the teardown");

    let report = report.downcast_ref::<String>().expect("a panic message");
    let only_the_escaped = format!("(pids [{}], ", escaped.pid);
    assert!(report.contains(&only_the_escaped), "{report}");
    let left_running = format!("escaped and left running: [{}]", escaped.pid);
    assert!(report.contains(&left_running), "{report}");
    assert!(
        escaped.answers(Instant::now() + Orphan::WAIT),
        "the teardown must not signal it"
    );
    assert!(
        foreign_cwd.answers(Instant::now() + Orphan::WAIT),
        "the same binary elsewhere is not the daemon's"
    );
    assert!(
        foreign_binary.answers(Instant::now() + Orphan::WAIT),
        "another binary in our folder is not the daemon's"
    );
    assert!(
        client.0.try_wait().expect("poll the client").is_none(),
        "the test's own client is not the daemon's"
    );
    escaped.end();
    foreign_cwd.end();
    foreign_binary.end();
}

#[cfg(target_os = "linux")]
#[test]
fn a_read_error_is_not_taken_for_end_of_file() {
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("broken"))
        }
    }
    let ended = read_outcomes(io::empty()).recv().expect("an outcome");
    assert!(matches!(ended, Ok(None)), "{ended:?}");
    let failed = read_outcomes(Broken).recv().expect("an outcome");
    assert!(failed.is_err(), "{failed:?}");
}

#[cfg(target_os = "linux")]
#[test]
fn watching_a_child_leaves_it_unreaped_until_it_is_waited_for() {
    // Guarded: a failing assertion must not leave the child behind.
    let mut child = Client(
        Command::new("/bin/true")
            .env_clear()
            .spawn()
            .expect("spawn"),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    while observe(&mut child.0) == Leader::Running {
        assert!(Instant::now() < deadline, "the child did not end");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(observe(&mut child.0), Leader::Exited, "watching reaped it");
    assert!(child.0.wait().expect("reap").success());
    assert_eq!(observe(&mut child.0), Leader::Lost);
}

#[cfg(target_os = "linux")]
#[test]
fn only_a_missing_child_is_taken_for_lost() {
    use nix::errno::Errno;
    assert_eq!(leader_of(Err(Errno::ECHILD)), Leader::Lost);
    assert_eq!(
        leader_of(Err(Errno::EINVAL)),
        Leader::Unknown(Errno::EINVAL)
    );
}

#[cfg(target_os = "linux")]
#[test]
fn reaping_a_child_that_stays_gives_up() {
    let mut child = Client(
        Command::new("/bin/sleep")
            .arg("600")
            .env_clear()
            .spawn()
            .expect("spawn"),
    );
    assert_eq!(reap(&mut child.0, Duration::from_millis(100)), None);
    assert_eq!(observe(&mut child.0), Leader::Running);
}

/// The test process, the daemon's group, and the process that may have escaped.
const TEST: i32 = 10;
const LEADER: i32 = 20;
const STRAY: i32 = 30;

fn table(rows: &[(i32, i32, i32)]) -> Vec<Proc> {
    rows.iter()
        .map(|&(pid, ppid, pgid)| Proc { pid, ppid, pgid })
        .collect()
}

#[test]
fn ancestry_is_unknown_when_the_parent_chain_is_incomplete() {
    let complete = table(&[
        (1, 0, 1),
        (TEST, 1, TEST),
        (11, TEST, 11),
        (12, 11, 12),
        (STRAY, 1, STRAY),
    ]);
    assert_eq!(ancestry(&complete, 12, TEST), Ancestry::Descends);
    assert_eq!(ancestry(&complete, STRAY, TEST), Ancestry::Unrelated);
    assert_eq!(ancestry(&complete, 99, TEST), Ancestry::Unknown);
    let missing_parent = table(&[(1, 0, 1), (12, 11, 12)]);
    assert_eq!(ancestry(&missing_parent, 12, TEST), Ancestry::Unknown);
    let cycle = table(&[(11, 12, 11), (12, 11, 12)]);
    assert_eq!(ancestry(&cycle, 12, TEST), Ancestry::Unknown);
}

#[test]
fn survivors_skip_the_tests_own_processes_and_unknown_ancestry() {
    let rows = table(&[
        (1, 0, 1),
        (TEST, 1, TEST),
        // The unreaped leader is not a survivor; another member is.
        (LEADER, TEST, LEADER),
        (21, 1, LEADER),
        (11, TEST, 11),
        (STRAY, 99, STRAY),
    ]);
    let found = find_survivors(
        || rows.clone(),
        LEADER,
        TEST,
        |pid| pid == 11 || pid == STRAY,
        Duration::from_millis(100),
    );
    assert_eq!(
        found,
        Survivors {
            group: vec![21],
            escaped: vec![]
        }
    );
}

#[test]
fn survivors_read_again_until_the_ancestry_is_complete() {
    let mut reads = 0;
    let found = find_survivors(
        || {
            reads += 1;
            let parent = if reads == 1 { 99 } else { 1 };
            table(&[(1, 0, 1), (STRAY, parent, STRAY)])
        },
        LEADER,
        TEST,
        |pid| pid == STRAY,
        Duration::from_secs(1),
    );
    assert_eq!(
        found,
        Survivors {
            group: vec![],
            escaped: vec![STRAY]
        }
    );
}
