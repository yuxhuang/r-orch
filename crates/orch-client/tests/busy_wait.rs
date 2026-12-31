//! Board-2 resilience R1: `Client::connect` waits up to `BUSY_WAIT` for a
//! daemon that answers busy at the handshake, and redials nothing else. A
//! fake daemon on a real Unix socket scripts each accepted connection.
use orch_client::{BUSY_WAIT, Client, ClientConfig, ClientError};
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::handshake::{
    Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, Reject, RejectCode,
    SessionMode, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use std::fs;
use std::io::{Read, Seek};
use std::os::fd::AsFd;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::net::UnixListener;

// A normal harness case always creates the root and launches one ignored
// entry. The directory descriptor on stdin authorizes the child's cwd;
// inherited variables alone cannot authorize discovery or writes.
fn run_isolated_case(case: &str) {
    let scratch = tempfile::Builder::new()
        .prefix("bw-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("create the private child root");
    let root = scratch
        .path()
        .canonicalize()
        .expect("resolve the child root");
    fs::write(root.join("case"), case).expect("select the fixture case");
    let directory = fs::File::open(&root).expect("open the owned child root");
    let mut report = tempfile::tempfile_in(&root).expect("capture child output");
    let stderr = report
        .try_clone()
        .expect("share the child report descriptor");
    let stdout = report
        .try_clone()
        .expect("share the child report descriptor");
    let mut child = Command::new(std::env::current_exe().expect("locate this test binary"))
        .args([
            "isolated_client_case",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env_clear()
        .env("HOME", &root)
        .env("TMPDIR", &root)
        .env("ORCH_DATA_DIR", root.join("data"))
        .current_dir(&root)
        .stdin(directory)
        .stdout(stdout)
        .stderr(stderr)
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
                    Ok(Some(_)) => unreachable!("exited child handled above"),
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

    // An unselected child test can also exit zero.
    report.rewind().expect("rewind the child report");
    let mut output = Vec::new();
    report
        .read_to_end(&mut output)
        .expect("read the child report");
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

fn isolated_root() -> PathBuf {
    let stdin = std::io::stdin();
    let directory = fs::File::from(
        stdin
            .as_fd()
            .try_clone_to_owned()
            .expect("clone the root descriptor"),
    );
    let authorized = directory.metadata().expect("stat the root descriptor");
    assert!(
        authorized.is_dir(),
        "the child requires a directory on stdin"
    );
    let root = std::env::current_dir().expect("resolve the child's cwd");
    let cwd = fs::metadata(&root).expect("stat the child's cwd");
    assert_eq!((authorized.dev(), authorized.ino()), (cwd.dev(), cwd.ino()));
    assert_eq!(cwd.uid(), nix::unistd::geteuid().as_raw());
    assert_eq!(cwd.mode() & 0o777, 0o700);

    // Discovery receives an absolute path. The descriptor, rather than its
    // environment spelling, supplies the path's authority.
    let data = root.join("data");
    assert!(std::env::var_os("ORCH_DATA_DIR").as_deref() == Some(data.as_os_str()));
    fs::DirBuilder::new()
        .mode(0o700)
        .create(data)
        .expect("create fresh private discovery space");
    root
}

macro_rules! isolated_cases {
    ($($case:ident => $run:ident),+ $(,)?) => {
        $(
            #[test]
            fn $case() {
                run_isolated_case(stringify!($case));
            }
        )+

        #[tokio::test]
        #[ignore = "child entry, selected by the isolated fixture parent"]
        async fn isolated_client_case() {
            let root = isolated_root();
            let case = fs::read_to_string(root.join("case")).expect("read the fixture case");
            match case.as_str() {
                $(stringify!($case) => $run(&root).await,)+
                _ => panic!("unknown isolated fixture case"),
            }
        }
    };
}

isolated_cases!(
    busy_k_times_then_welcome_connects_after_k_retries => run_busy_k_times_then_welcome_connects_after_k_retries,
    busy_forever_is_daemon_busy_after_the_whole_budget => run_busy_forever_is_daemon_busy_after_the_whole_budget,
    dropped_before_reply_forever_is_daemon_busy_after_the_whole_budget => run_dropped_before_reply_forever_is_daemon_busy_after_the_whole_budget,
    a_stop_intent_never_retries => run_a_stop_intent_never_retries,
    definite_answers_are_never_retried => run_definite_answers_are_never_retried,
    a_hung_daemon_times_out_once_within_the_handshake_deadline => run_a_hung_daemon_times_out_once_within_the_handshake_deadline,
    an_absent_daemon_still_fails_at_once => run_an_absent_daemon_still_fails_at_once,
    an_unsafe_socket_mode_is_permission_denied_at_once => run_an_unsafe_socket_mode_is_permission_denied_at_once,
);

#[test]
fn the_budget_is_the_admission_deadline() {
    assert_eq!(BUSY_WAIT, orch_proto::frame::limits::ADMISSION_TIMEOUT);
    assert_eq!(BUSY_WAIT, Duration::from_secs(10));
}

/// What the fake daemon does with one accepted connection.
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// Reject the hello with `busy` (session cap or handshake capacity full).
    Busy,
    /// Drop the connection at once, before reading anything (the daemon's
    /// overflow budget is also full, SE-6).
    Close,
    /// Read the hello, then drop the connection without a reply.
    CloseAfterHello,
    Welcome,
    /// A welcome from a daemon of another protocol.
    Skew,
    /// A definite reject that is not capacity.
    HandshakeFailed,
    /// Accept and never answer.
    Silent,
}

struct FakeDaemon {
    socket: PathBuf,
    accepted: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl FakeDaemon {
    /// Connection `n` gets `script(n)` (0-based).
    fn start(root: &Path, script: impl Fn(usize) -> Answer + Send + 'static) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("cb-")
            .tempdir_in(root)
            .expect("create a fresh project root");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(dir.path().join(".orchestry"))
            .expect("the scripted fixture operation succeeds");
        fs::write(dir.path().join(".orch-project"), "proj_busy_wait_fixture\n")
            .expect("write the invented project pointer");
        let socket = dir.path().join("s");
        let listener = UnixListener::bind(&socket).expect("bind the fixture socket");
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))
            .expect("the scripted fixture operation succeeds");
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&accepted);
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener
                    .accept()
                    .await
                    .expect("the scripted fixture operation succeeds");
                let answer = script(count.fetch_add(1, Ordering::SeqCst));
                tokio::spawn(async move {
                    if matches!(answer, Answer::Close) {
                        return;
                    }
                    let (read, mut write) = stream.into_split();
                    let mut read = FrameReader::new(BufReader::new(read));
                    let Ok(Some(hello)) = read.read::<HelloFrame>(MAX_HANDSHAKE_BYTES).await else {
                        return;
                    };
                    let reply = match answer {
                        Answer::Close => unreachable!(),
                        Answer::CloseAfterHello => return,
                        Answer::Silent => {
                            tokio::time::sleep(Duration::from_secs(3600)).await;
                            return;
                        }
                        Answer::Busy => reject(RejectCode::Busy),
                        Answer::HandshakeFailed => reject(RejectCode::HandshakeFailed),
                        Answer::Welcome => {
                            HandshakeReply::welcome(welcome(&hello, orch_proto::LOCAL_PROTOCOL))
                        }
                        Answer::Skew => HandshakeReply::welcome(Welcome {
                            compatible: false,
                            ..welcome(&hello, orch_proto::LOCAL_PROTOCOL + 1)
                        }),
                    };
                    let _ = write_frame(&mut write, &reply, MAX_HANDSHAKE_BYTES).await;
                });
            }
        });
        Self {
            socket,
            accepted,
            server,
            _dir: dir,
        }
    }

    fn root(&self) -> &Path {
        self.socket
            .parent()
            .expect("the scripted fixture operation succeeds")
    }

    fn config(&self) -> ClientConfig {
        config(self.root(), Some(self.socket.clone()))
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

impl Drop for FakeDaemon {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn config(root: &Path, socket: Option<PathBuf>) -> ClientConfig {
    ClientConfig {
        cwd: root.into(),
        project_root: Some(root.into()),
        socket,
        test_socket_root: Some(root.into()),
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
        agent_context: false,
    }
}

fn reject(code: RejectCode) -> HandshakeReply {
    HandshakeReply::reject(Reject {
        code,
        message: BoundedString::new("handshake capacity is full")
            .expect("the scripted fixture operation succeeds"),
        sessions: Some(1),
        cap: Some(64),
        project_root: None,
    })
}

fn welcome(hello: &HelloFrame, protocol: u32) -> Welcome {
    Welcome {
        protocol,
        binary: BoundedString::new(orch_proto::BINARY_VERSION)
            .expect("the scripted fixture operation succeeds"),
        project_id: hello.hello.project_id,
        project_root: hello.hello.project_root.clone(),
        instance: Id::new("instance").expect("valid fixture instance"),
        pid: 42,
        compatible: true,
        stop_state: None,
    }
}

async fn timed_connect(config: &ClientConfig) -> (Result<Client, ClientError>, Duration) {
    let started = Instant::now();
    let result = Client::connect(config).await;
    (result, started.elapsed())
}

fn assert_busy(error: &ClientError) {
    assert_eq!(error.exit_code(), 7, "{error}");
    for agent_context in [false, true] {
        let text = error.render(agent_context);
        assert!(text.contains("daemon_busy"), "{text}");
        assert!(!text.contains("No orch daemon is running"), "{text}");
        assert!(!text.contains("not running"), "{text}");
        assert!(!text.contains("Start it"), "{text}");
    }
}

/// Every form of busy is redialled: a busy reject, and a connection the live
/// listener dropped before any reply, with or without reading the hello.
async fn run_busy_k_times_then_welcome_connects_after_k_retries(root: &Path) {
    for (k, busy) in [
        (1, Answer::Busy),
        (4, Answer::Busy),
        (3, Answer::Close),
        (3, Answer::CloseAfterHello),
    ] {
        let daemon = FakeDaemon::start(root, move |n| if n < k { busy } else { Answer::Welcome });
        let (result, elapsed) = timed_connect(&daemon.config()).await;
        let client = result.unwrap_or_else(|e| panic!("{busy:?} x{k}: {e}"));
        assert_eq!(client.welcome.pid, 42);
        assert_eq!(daemon.accepted(), k + 1, "{busy:?} x{k}");
        // Backoff 25 ms doubling (equal jitter): four retries sleep < 375 ms.
        assert!(
            elapsed < Duration::from_secs(2),
            "{busy:?} x{k}: {elapsed:?}"
        );
    }
}

async fn run_busy_forever_is_daemon_busy_after_the_whole_budget(root: &Path) {
    let daemon = FakeDaemon::start(root, |_| Answer::Busy);
    let (result, elapsed) = timed_connect(&daemon.config()).await;
    let error = result.err().expect("busy forever must fail");
    assert_busy(&error);
    assert!(
        error.render(false).contains("1/64 sessions"),
        "the daemon's own counts are kept: {error}"
    );
    assert!(elapsed >= BUSY_WAIT, "{elapsed:?}");
    assert!(elapsed < BUSY_WAIT + Duration::from_secs(1), "{elapsed:?}");
    // Capped at 500 ms, the backoff redials at least a dozen times in 10 s.
    assert!(daemon.accepted() >= 12, "{} attempts", daemon.accepted());
}

async fn run_dropped_before_reply_forever_is_daemon_busy_after_the_whole_budget(root: &Path) {
    let daemon = FakeDaemon::start(root, |_| Answer::Close);
    let (result, elapsed) = timed_connect(&daemon.config()).await;
    let error = result.err().expect("closing forever must fail");
    assert_busy(&error);
    assert!(elapsed >= BUSY_WAIT, "{elapsed:?}");
    assert!(elapsed < BUSY_WAIT + Duration::from_secs(1), "{elapsed:?}");
}

/// A stop may already have been acted on, so even a busy answer is final.
async fn run_a_stop_intent_never_retries(root: &Path) {
    for busy in [Answer::Busy, Answer::Close, Answer::CloseAfterHello] {
        let daemon = FakeDaemon::start(root, move |_| busy);
        let started = Instant::now();
        let error = orch_client::stop(&daemon.config())
            .await
            .expect_err("busy or closed Stop must fail");
        assert_eq!(error.exit_code(), 7, "{busy:?}: {error}");
        assert!(started.elapsed() < Duration::from_secs(1), "{busy:?}");
        // Give a redial, if there were one, time to reach the listener.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(daemon.accepted(), 1, "{busy:?}");
    }
}

async fn run_definite_answers_are_never_retried(root: &Path) {
    for (answer, detail) in [
        (Answer::Skew, "protocol"),
        (Answer::HandshakeFailed, "handshake failed"),
    ] {
        let daemon = FakeDaemon::start(root, move |_| answer);
        let (result, elapsed) = timed_connect(&daemon.config()).await;
        let error = result.err().expect("must fail");
        assert!(error.render(false).contains(detail), "{error}");
        assert!(elapsed < Duration::from_secs(1), "{answer:?}: {elapsed:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(daemon.accepted(), 1, "{answer:?}");
    }
}

async fn run_a_hung_daemon_times_out_once_within_the_handshake_deadline(root: &Path) {
    let daemon = FakeDaemon::start(root, |_| Answer::Silent);
    let (result, elapsed) = timed_connect(&daemon.config()).await;
    let error = result.err().expect("a silent daemon must fail");
    assert!(error.render(false).contains("(timed out)"), "{error}");
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(daemon.accepted(), 1);
}

async fn run_an_absent_daemon_still_fails_at_once(root: &Path) {
    let dir = tempfile::Builder::new()
        .prefix("cb-")
        .tempdir_in(root)
        .expect("create a fresh project root");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("the scripted fixture operation succeeds");
    fs::write(dir.path().join(".orch-project"), "proj_busy_wait_fixture\n")
        .expect("write the invented project pointer");
    let missing = dir.path().join("s");
    let (result, elapsed) = timed_connect(&config(dir.path(), Some(missing.clone()))).await;
    let error = result.err().expect("no socket must fail");
    assert!(error.render(false).contains("(no socket)"), "{error}");
    assert!(elapsed < Duration::from_millis(200), "{elapsed:?}");

    // A stale socket file left by a dead daemon: connection refused.
    drop(UnixListener::bind(&missing).expect("the scripted fixture operation succeeds"));
    fs::set_permissions(&missing, fs::Permissions::from_mode(0o600))
        .expect("the scripted fixture operation succeeds");
    let (result, elapsed) = timed_connect(&config(dir.path(), Some(missing))).await;
    let error = result.err().expect("refused must fail");
    assert!(
        error.render(false).contains("(connection refused)"),
        "{error}"
    );
    assert!(elapsed < Duration::from_millis(200), "{elapsed:?}");
}

async fn run_an_unsafe_socket_mode_is_permission_denied_at_once(root: &Path) {
    let daemon = FakeDaemon::start(root, |_| Answer::Welcome);
    fs::set_permissions(&daemon.socket, fs::Permissions::from_mode(0o666))
        .expect("the scripted fixture operation succeeds");
    let (result, elapsed) = timed_connect(&daemon.config()).await;
    let error = result.err().expect("unsafe mode must fail");
    assert!(
        error.render(false).contains("(permission denied)"),
        "{error}"
    );
    assert!(elapsed < Duration::from_millis(200), "{elapsed:?}");
    assert_eq!(daemon.accepted(), 0);
}
