//! The shared test-daemon helper (`tests/common/daemon.rs`) keeps its promises:
//! isolated short socket, readiness, clean stop, and a teardown that catches a
//! leaked process. If these fail, every fixture built on the helper is suspect.

#[path = "common/daemon.rs"]
mod daemon;

use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt;
use std::os::unix::process::CommandExt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use daemon::{TestDaemon, process_table};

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
    let marker = daemon.socket_dir().to_string_lossy().into_owned();
    daemon.shutdown();
    assert!(!alive(pid), "daemon pid {pid} still alive");
    assert!(
        !process_table().iter().any(|p| p.command.contains(&marker)),
        "a process still names {marker}"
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

#[test]
fn teardown_fails_loudly_when_a_process_naming_the_socket_dir_survives() {
    let fx = Fixture::new();
    let daemon = fx.start();
    let marker = daemon.socket_dir().to_string_lossy().into_owned();
    // A leak: its own process group, so only the command-line check can see it.
    let mut leak = Command::new("/bin/sh")
        .args(["-c", &format!("sleep 300; : {marker}")])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .expect("spawn leak");
    let leaked = catch_unwind(AssertUnwindSafe(|| daemon.shutdown()));
    // SIGKILL takes effect asynchronously. Give teardown's kill a bounded
    // window before cleaning up ourselves, so a broken teardown still fails
    // without blocking on the live survivor.
    let deadline = Instant::now() + Duration::from_secs(5);
    let killed_by_teardown = loop {
        if leak.try_wait().expect("poll leak").is_some() {
            break true;
        }
        if Instant::now() >= deadline {
            break false;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let _ = leak.kill();
    let _ = leak.wait();
    assert!(leaked.is_err(), "a survivor must fail the teardown");
    assert!(killed_by_teardown, "the teardown must kill what it reports");
}
