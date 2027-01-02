// Process-local discovery for pointed fixtures, including explicit sockets.
use std::fs::{self, File};
use std::io::{Read, Seek};
use std::os::fd::AsFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

macro_rules! isolated_project_case {
    ($case:ident, $child:ident, $permissive_umask:literal) => {
        #[test]
        fn $case() {
            isolated_project::run(module_path!(), stringify!($child), $permissive_umask);
        }
    };
}

pub(crate) use isolated_project_case;

pub(crate) fn run(module: &str, child_test: &str, permissive_umask: bool) {
    let case = match module.split_once("::") {
        Some((_, module)) => format!("{module}::{child_test}"),
        None => child_test.to_owned(),
    };
    let scratch = tempfile::Builder::new()
        .prefix("ip-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("create the private fixture root");
    let root = scratch.path().canonicalize().expect("resolve fixture root");
    let directory = File::open(&root).expect("open the owned fixture root");
    let mut report = tempfile::tempfile_in(&root).expect("capture fixture output");
    let binary = std::env::current_exe().expect("locate this test binary");
    let mut command = if permissive_umask {
        let mut shell = Command::new("/bin/sh");
        // Preserve the socket reply-loss fixture's permissive umask.
        shell
            .args(["-c", "umask 000 && exec \"$@\"", "sh"])
            .arg(binary);
        shell
    } else {
        Command::new(binary)
    };
    let mut child = command
        .args([&case, "--exact", "--ignored", "--nocapture"])
        .env_clear()
        .env("HOME", &root)
        .env("TMPDIR", &root)
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_DIR", root.join("data"))
        .current_dir(&root)
        .stdin(directory)
        .stdout(report.try_clone().expect("share fixture stdout"))
        .stderr(report.try_clone().expect("share fixture stderr"))
        .spawn()
        .expect("start the isolated fixture");

    let deadline = Instant::now() + Duration::from_secs(60);
    let (status, forced_exit) = loop {
        match child.try_wait() {
            Ok(Some(status)) => break (status, None),
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            result => {
                let reason = match result {
                    Ok(None) => "fixture exceeded 60 s".into(),
                    Err(error) => format!("polling fixture failed: {error}"),
                    Ok(Some(_)) => unreachable!("exited fixture handled above"),
                };
                if let Err(error) = child.kill() {
                    let status = child
                        .try_wait()
                        .expect("check fixture after failed kill")
                        .unwrap_or_else(|| panic!("cannot stop fixture {case}: {error}"));
                    break (status, Some(reason));
                }
                break (
                    child.wait().expect("reap the isolated fixture"),
                    Some(reason),
                );
            }
        }
    };

    report.rewind().expect("rewind the fixture report");
    let mut output = Vec::new();
    report
        .read_to_end(&mut output)
        .expect("read the fixture report");
    let output = String::from_utf8_lossy(&output);
    assert!(
        forced_exit.is_none()
            && status.success()
            && output
                .lines()
                .any(|line| line.starts_with("test result: ok. 1 passed;")),
        "{case} (child status {status}, forced exit: {forced_exit:?}):\n{output}",
    );
}

/// Require the parent's directory descriptor before creating discovery space.
/// The ignored child entry has no authority from inherited paths or markers.
pub(crate) fn create_discovery_run() -> PathBuf {
    let directory = File::from(
        std::io::stdin()
            .as_fd()
            .try_clone_to_owned()
            .expect("clone the fixture root descriptor"),
    );
    let authorized = directory.metadata().expect("stat the fixture descriptor");
    assert!(
        authorized.is_dir(),
        "the child requires a directory on stdin"
    );
    let root = std::env::current_dir().expect("resolve fixture cwd");
    let cwd = fs::metadata(&root).expect("stat fixture cwd");
    assert_eq!((authorized.dev(), authorized.ino()), (cwd.dev(), cwd.ino()));
    assert_eq!(cwd.uid(), nix::unistd::geteuid().as_raw());
    assert_eq!(cwd.mode() & 0o777, 0o700);

    let data = root.join("data");
    let run = data.join("run");
    assert_eq!(
        std::env::var_os("ORCH_DATA_DIR").as_deref(),
        Some(data.as_os_str())
    );
    for dir in [&data, &run] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(dir)
            .expect("create fresh private discovery space");
    }
    run
}
