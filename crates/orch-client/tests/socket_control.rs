use orch_client::ClientConfig;
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::discovery::{DISCOVERY_FILE, DISCOVERY_SCHEMA, DaemonRecord};
use orch_proto::error::{ConnectFailure, NoDaemonDetail};
use orch_proto::handshake::{
    Caller, CallerKind, HandshakeReply, HelloFrame, Intent, MAX_HANDSHAKE_BYTES, ProjectId, Reject,
    RejectCode, SessionMode, StopState, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::path::WirePath;
use std::fs;
use std::io::{Read, Seek, Write};
use std::os::fd::AsFd;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

// A normal harness case always creates the root and launches one ignored
// entry. The directory descriptor on stdin authorizes the child's cwd;
// inherited variables alone cannot authorize discovery or writes.
fn run_isolated_case(case: &str) {
    let scratch = tempfile::Builder::new()
        .prefix("sc-")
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
        .env("ORCH_DATA_HOME", root.join("data"))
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
    assert!(std::env::var_os("ORCH_DATA_HOME").as_deref() == Some(data.as_os_str()));
    assert!(std::env::var_os("ORCH_DATA_DIR").is_none());
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .expect("create fresh private discovery space");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(data.join("projects"))
        .expect("create the private mapping directory");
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
    frozen_stop_completes_across_binary_and_protocol_skew => run_frozen_stop_completes_across_binary_and_protocol_skew,
    stop_completes_through_the_released_guard_while_the_owner_pid_is_a_live_foreign_process => run_stop_completes_through_the_released_guard_while_the_owner_pid_is_a_live_foreign_process,
    stop_caller_attaching_after_admission_can_receive_only_completion => run_stop_caller_attaching_after_admission_can_receive_only_completion,
    stop_acceptance_without_cleanup_completion_is_failure => run_stop_acceptance_without_cleanup_completion_is_failure,
    failed_cleanup_reject_preserves_failure_instead_of_claiming_success => run_failed_cleanup_reject_preserves_failure_instead_of_claiming_success,
    settlement_first_preserves_cleanup_failure_without_acceptance => run_settlement_first_preserves_cleanup_failure_without_acceptance,
    invalid_first_stop_replies_leave_outcome_unknown => run_invalid_first_stop_replies_leave_outcome_unknown,
    a_stop_without_a_reply_before_the_handshake_deadline_is_unknown => run_a_stop_without_a_reply_before_the_handshake_deadline_is_unknown,
    stop_failure_renders_bounded_escaped_cleanup_lines => run_stop_failure_renders_bounded_escaped_cleanup_lines,
    stop_against_1_0_preserves_both_terminal_outcomes_and_handshake_rejections => run_stop_against_1_0_preserves_both_terminal_outcomes_and_handshake_rejections,
    a_completed_welcome_cannot_open_an_ordinary_session => run_a_completed_welcome_cannot_open_an_ordinary_session,
    accepted_stop_deadline_has_its_own_diagnosis => run_accepted_stop_deadline_has_its_own_diagnosis,
    completed_reply_with_owner_guard_still_held_times_out => run_completed_reply_with_owner_guard_still_held_times_out,
    a_terminal_first_reply_still_waits_for_owner_release => run_a_terminal_first_reply_still_waits_for_owner_release,
);

fn fixture(root: &Path) -> (tempfile::TempDir, UnixListener, ClientConfig) {
    let dir = tempfile::Builder::new()
        .prefix("cs-")
        .tempdir_in(root)
        .expect("create a fresh project root");
    let id = format!(
        "proj_{}",
        dir.path()
            .file_name()
            .expect("project directory")
            .to_string_lossy()
    );
    let data = dir.path().join("data");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&data)
        .expect("create fresh project data");
    use sha2::{Digest, Sha256};
    let mapping = root
        .join("data/projects")
        .join(format!("{:x}", Sha256::digest(id.as_bytes())));
    let mut entry = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(mapping)
        .expect("create the private project mapping");
    writeln!(entry, "{}", data.display()).expect("write the private project mapping");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("the scripted fixture operation succeeds");
    fs::write(dir.path().join(".orch-project"), format!("{id}\n"))
        .expect("write the invented project pointer");
    let socket = dir.path().join("s");
    let listener = UnixListener::bind(&socket).expect("bind the fixture socket");
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))
        .expect("the scripted fixture operation succeeds");
    let config = ClientConfig {
        cwd: dir.path().into(),
        project_root: Some(dir.path().into()),
        socket: Some(socket),
        test_socket_root: Some(dir.path().into()),
        agent_context: false,
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    };
    (dir, listener, config)
}
/// The 1.0 owner guard as the real daemon leaves it once drained: an owned,
/// 0600, unlocked regular file. While it is held, the free data-directory lock
/// of a pointed project does not certify release.
fn release_owner_guard(dir: &std::path::Path) {
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.join(".orchestry/.daemon-owner.lock"))
        .expect("the scripted fixture operation succeeds");
}

/// The data directory as the daemon of `cfg`'s project leaves it once drained:
/// a free `orch.lock`, and the record of the daemon that the scripted welcomes
/// describe.
fn released_data_directory(data: &Path, cfg: &ClientConfig, pid: u32) {
    let root = cfg.cwd.canonicalize().expect("resolve the project root");
    let state = fs::metadata(root.join(".orchestry")).expect("stat the state directory");
    fs::DirBuilder::new()
        .mode(0o700)
        .create(data.join("run"))
        .expect("create the private run directory");
    let private = |path: PathBuf, bytes: &[u8]| {
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .and_then(|mut file| file.write_all(bytes))
            .expect("write a private file");
    };
    private(data.join("orch.lock"), b"");
    let wire = |path: &Path| WirePath::new(path).expect("an invented path");
    let record = DaemonRecord {
        schema: DISCOVERY_SCHEMA,
        project_root: wire(&root),
        project_id: ProjectId {
            dev: state.dev(),
            ino: state.ino(),
        },
        socket: wire(cfg.socket.as_deref().expect("the fixture socket")),
        pid,
        binary: BoundedString::new("future").expect("a short version"),
        protocol: orch_proto::LOCAL_PROTOCOL + 1,
        executable: wire(&root.join("inert-image")),
        started_at: Id::new("2026-01-01T00:00:00Z").expect("an invented time"),
        instance: Id::new("instance").expect("an invented id"),
    };
    private(
        data.join("run").join(DISCOVERY_FILE),
        &serde_json::to_vec(&record).expect("encode the record"),
    );
}

/// A successful stop must see the client close its half so drain can finish.
fn completed_stop_server(
    listener: UnixListener,
    pid: u32,
    states: &'static [StopState],
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .expect("the scripted fixture operation succeeds");
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("decode the fixture Hello")
            .expect("receive the fixture Hello");
        assert_eq!(hello.hello.intent, Intent::Stop);
        for &state in states {
            write_frame(
                &mut writer,
                &HandshakeReply::welcome(welcome(&hello, state, pid)),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("the scripted fixture operation succeeds");
        }
        assert!(
            reader
                .read_line(MAX_HANDSHAKE_BYTES)
                .await
                .expect("the scripted fixture operation succeeds")
                .is_none()
        );
    })
}

fn welcome(hello: &HelloFrame, state: StopState, pid: u32) -> Welcome {
    Welcome {
        protocol: orch_proto::LOCAL_PROTOCOL + 1,
        binary: BoundedString::new("future").expect("bounded version"),
        project_root: hello.hello.project_root.clone(),
        project_id: hello.hello.project_id,
        instance: Id::new("instance").expect("valid fixture instance"),
        pid,
        compatible: false,
        stop_state: Some(state),
    }
}

// Decided by the locks: the PID is alive (this process), so only the free data
// lock, with the 0600 guard unheld, can report release.
async fn run_frozen_stop_completes_across_binary_and_protocol_skew(root: &Path) {
    let (dir, listener, cfg) = fixture(root);
    release_owner_guard(dir.path());
    released_data_directory(&dir.path().join("data"), &cfg, std::process::id());
    let server = completed_stop_server(
        listener,
        std::process::id(),
        &[StopState::Accepted, StopState::Completed],
    );
    assert!(
        orch_client::stop(&cfg)
            .await
            .expect("the scripted fixture operation succeeds")
            .clean
    );
    server.await.expect("the scripted server completes");
}

// The GitHub ubuntu runner condition: the daemon's PID is a live process of
// another user (kill(pid, 0) is EPERM, never ESRCH). PID 1 is alive on every
// Unix host, container included. Release must come from the locks alone.
async fn run_stop_completes_through_the_released_guard_while_the_owner_pid_is_a_live_foreign_process(
    root: &Path,
) {
    let (dir, listener, cfg) = fixture(root);
    release_owner_guard(dir.path());
    released_data_directory(&dir.path().join("data"), &cfg, 1);
    let server = completed_stop_server(listener, 1, &[StopState::Accepted, StopState::Completed]);
    assert!(
        orch_client::stop(&cfg)
            .await
            .expect("the scripted fixture operation succeeds")
            .clean
    );
    server.await.expect("the scripted server completes");
}

async fn run_stop_caller_attaching_after_admission_can_receive_only_completion(root: &Path) {
    let (dir, listener, cfg) = fixture(root);
    release_owner_guard(dir.path());
    released_data_directory(&dir.path().join("data"), &cfg, std::process::id());
    let server = completed_stop_server(listener, std::process::id(), &[StopState::Completed]);
    assert!(
        orch_client::stop(&cfg)
            .await
            .expect("terminal Stop reply")
            .clean
    );
    server.await.expect("terminal fixture finished");
}

async fn run_stop_acceptance_without_cleanup_completion_is_failure(root: &Path) {
    let (_dir, listener, cfg) = fixture(root);
    let server = tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .expect("the scripted fixture operation succeeds");
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("decode the fixture Hello")
            .expect("receive the fixture Hello");
        write_frame(
            &mut writer,
            &HandshakeReply::welcome(welcome(&hello, StopState::Accepted, std::process::id())),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("the scripted fixture operation succeeds");
    });
    let error = orch_client::stop(&cfg)
        .await
        .expect_err("incomplete Stop must fail");
    assert_eq!(error.exit_code(), 7);
    let text = error.render(false);
    assert!(text.contains("daemon accepted stop"), "{text}");
    assert!(text.contains("inspect state before retrying"), "{text}");
    assert!(!text.contains("Start it with"), "{text}");
    server.await.expect("the scripted server completes");
}

async fn run_failed_cleanup_reject_preserves_failure_instead_of_claiming_success(root: &Path) {
    assert_failed_cleanup_reject(root, true).await;
}

async fn run_settlement_first_preserves_cleanup_failure_without_acceptance(root: &Path) {
    assert_failed_cleanup_reject(root, false).await;
}

async fn assert_failed_cleanup_reject(root: &Path, send_accepted: bool) {
    let (_dir, listener, cfg) = fixture(root);
    let server = tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .expect("the scripted fixture operation succeeds");
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("decode the fixture Hello")
            .expect("receive the fixture Hello");
        assert_eq!(hello.hello.intent, Intent::Stop);
        if send_accepted {
            write_frame(
                &mut writer,
                &HandshakeReply::welcome(welcome(&hello, StopState::Accepted, std::process::id())),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write the scripted acknowledgement");
        }
        let reject = orch_proto::handshake::Reject {
            code: orch_proto::handshake::RejectCode::StopFailed,
            message: BoundedString::new("secret-cleanup-text")
                .expect("the scripted fixture operation succeeds"),
            sessions: None,
            cap: None,
            project_root: None,
        };
        write_frame(
            &mut writer,
            &HandshakeReply::reject(reject),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("the scripted fixture operation succeeds");
    });
    let error = orch_client::stop(&cfg)
        .await
        .expect_err("incomplete Stop must fail");
    assert_eq!(error.exit_code(), 1);
    assert!(error.to_string().contains("cleanup failed"));
    assert!(!error.to_string().contains("secret-cleanup-text"));
    server.await.expect("the scripted server completes");
}

async fn run_invalid_first_stop_replies_leave_outcome_unknown(root: &Path) {
    for case in [
        "eof",
        "malformed",
        "unterminated",
        "missing instance",
        "empty instance",
        "wrong project",
        "wrong pid",
        "missing stop state",
        "unknown stop state",
        "ambiguous reject",
    ] {
        let (dir, listener, cfg) = fixture(root);
        release_owner_guard(dir.path());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept the Stop client");
            let (reader, mut writer) = stream.into_split();
            let mut reader = FrameReader::new(BufReader::new(reader));
            let hello: HelloFrame = reader
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("decode hello")
                .expect("receive hello");
            let mut frame = serde_json::json!({
                "welcome": welcome(&hello, StopState::Completed, std::process::id()),
            });
            let terminal = &mut frame["welcome"];
            match case {
                "eof" => return,
                "malformed" => {
                    writer.write_all(b"{bad}\n").await.expect("write bad JSON");
                    return;
                }
                "unterminated" => {}
                "missing instance" => {
                    terminal
                        .as_object_mut()
                        .expect("welcome object")
                        .remove("instance");
                }
                "empty instance" => terminal["instance"] = "".into(),
                "wrong project" => {
                    terminal["project_id"]["ino"] = (hello.hello.project_id.ino ^ 1).into()
                }
                "wrong pid" => terminal["pid"] = (std::process::id() ^ 1).into(),
                "missing stop state" => {
                    terminal
                        .as_object_mut()
                        .expect("welcome object")
                        .remove("stop_state");
                }
                "unknown stop state" => terminal["stop_state"] = "unrecognized".into(),
                "ambiguous reject" => {
                    frame["reject"] =
                        serde_json::json!({"code": "stop_failed", "message": "fixture"});
                }
                _ => unreachable!("all fixture cases listed"),
            }
            let mut bytes = serde_json::to_vec(&frame).expect("encode fixture");
            if case != "unterminated" {
                bytes.push(b'\n');
            }
            writer.write_all(&bytes).await.expect("write fixture");
        });
        let error = orch_client::stop(&cfg).await.expect_err(case);
        assert!(
            matches!(
                error,
                orch_client::ClientError::Connection(ConnectFailure::NoDaemon {
                    detail: NoDaemonDetail::RequestOutcomeUnknown,
                    ..
                }),
            ),
            "{case}: {error}"
        );
        server.await.expect("invalid reply fixture finished");
    }
}

async fn run_a_stop_without_a_reply_before_the_handshake_deadline_is_unknown(root: &Path) {
    let (_dir, listener, cfg) = fixture(root);
    let (seen, observed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept the Stop client");
        let mut reader = FrameReader::new(BufReader::new(stream));
        let _: HelloFrame = reader
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("decode hello")
            .expect("receive hello");
        seen.send(()).expect("notify the test");
        assert!(
            reader
                .read_line(MAX_HANDSHAKE_BYTES)
                .await
                .expect("observe client close")
                .is_none()
        );
    });
    let stopping = orch_client::stop(&cfg);
    tokio::pin!(stopping);
    tokio::select! {
        biased;
        result = &mut stopping => panic!("Stop returned before Hello was observed: {result:?}"),
        observed = tokio::time::timeout(Duration::from_secs(2), observed) => {
            observed.expect("reach Hello before the observation deadline").expect("server received Hello");
        }
    }
    tokio::time::pause();
    tokio::time::advance(orch_proto::handshake::HANDSHAKE_TIMEOUT).await;
    let error = stopping.await.expect_err("no reply");
    assert!(matches!(
        error,
        orch_client::ClientError::Connection(ConnectFailure::NoDaemon {
            detail: NoDaemonDetail::RequestOutcomeUnknown,
            ..
        }),
    ));
    server.await.expect("silent fixture finished");
}

async fn run_stop_failure_renders_bounded_escaped_cleanup_lines(root: &Path) {
    use orch_proto::error::{ErrorCode, Execution};

    const REPORT: &str = "daemon cleanup was incomplete; recovery evidence is kept";
    const FALLBACK: &str = "daemon shutdown cleanup failed; recovery evidence was retained";
    let budget = 1024 - FALLBACK.len() - "; missed: ".len();
    let boundary = "é".repeat(budget / 2) + &"x".repeat(budget % 2);
    let exact = format!("{FALLBACK}; missed: {boundary}");
    assert_eq!(exact.len(), 1024);

    for (accepted, message, expected) in [
        (
            true,
            format!("{REPORT}; failed: storage close; missed: transport, reads"),
            format!("{FALLBACK}; failed: storage close; missed: transport, reads"),
        ),
        (
            false,
            format!("{REPORT}; missed: transport\n\r\u{1b}[31m\u{85}"),
            format!(r"{FALLBACK}; missed: transport\u{{a}}\u{{d}}\u{{1b}}[31m\u{{85}}"),
        ),
        (false, format!("{REPORT}; missed: {boundary}"), exact),
        (
            true,
            format!("{REPORT}; failed: {}", "\u{1b}".repeat(200)),
            FALLBACK.into(),
        ),
        (true, REPORT.into(), FALLBACK.into()),
        (
            false,
            "unrecognized; failed: transport".into(),
            FALLBACK.into(),
        ),
        (false, format!("{REPORT}; missed: "), FALLBACK.into()),
    ] {
        let (_dir, listener, cfg) = fixture(root);
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept Stop");
            let (reader, mut writer) = stream.into_split();
            let hello: HelloFrame = FrameReader::new(BufReader::new(reader))
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("decode hello")
                .expect("receive hello");
            assert_eq!(hello.hello.intent, Intent::Stop);
            if accepted {
                let reply = welcome(&hello, StopState::Accepted, std::process::id());
                write_frame(
                    &mut writer,
                    &HandshakeReply::welcome(reply),
                    MAX_HANDSHAKE_BYTES,
                )
                .await
                .expect("write accepted");
            }
            let reply = HandshakeReply::reject(Reject {
                code: RejectCode::StopFailed,
                message: BoundedString::new(message).expect("bounded wire report"),
                sessions: None,
                cap: None,
                project_root: None,
            });
            write_frame(&mut writer, &reply, MAX_HANDSHAKE_BYTES)
                .await
                .expect("write stop failure");
        });
        let error = orch_client::stop(&cfg).await.expect_err("stop failed");
        assert_eq!(error.exit_code(), 1);
        assert_eq!(error.render(false), format!("  ✕ {expected}"));
        let orch_client::ClientError::Remote(body) = error else {
            panic!("expected a remote stop failure");
        };
        assert_eq!(body.code, ErrorCode::General);
        assert_eq!(body.execution, Execution::Unknown);
        server.await.expect("stop fixture finished");
    }
}

// A pointed project receiving protocol-2, binary-1.0.0 replies.
async fn run_stop_against_1_0_preserves_both_terminal_outcomes_and_handshake_rejections(
    root: &Path,
) {
    for reject in [
        None,
        Some(RejectCode::StopFailed),
        Some(RejectCode::Busy),
        Some(RejectCode::WrongProject),
        Some(RejectCode::HandshakeFailed),
    ] {
        let (dir, listener, cfg) = fixture(root);
        release_owner_guard(dir.path());
        // Only the clean outcome reaches the release proof.
        if reject.is_none() {
            released_data_directory(&dir.path().join("data"), &cfg, std::process::id());
        }
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("accept Stop");
            let (reader, mut writer) = stream.into_split();
            let hello: HelloFrame = FrameReader::new(BufReader::new(reader))
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("decode hello")
                .expect("receive hello");
            assert_eq!(hello.hello.intent, Intent::Stop);
            let mut reply = welcome(&hello, StopState::Accepted, std::process::id());
            reply.protocol = 2;
            reply.binary = BoundedString::new("1.0.0").expect("legacy version");
            reply.compatible = hello.hello.protocol == 2 && hello.hello.binary.as_str() == "1.0.0";
            if matches!(reject, None | Some(RejectCode::StopFailed)) {
                write_frame(
                    &mut writer,
                    &HandshakeReply::welcome(reply.clone()),
                    MAX_HANDSHAKE_BYTES,
                )
                .await
                .expect("write the 1.0 acknowledgement");
            }
            let terminal = if let Some(code) = reject {
                HandshakeReply::reject(Reject {
                    code,
                    message: BoundedString::new("legacy fixture").expect("bounded text"),
                    sessions: (code == RejectCode::Busy).then_some(16),
                    cap: (code == RejectCode::Busy).then_some(16),
                    project_root: (code == RejectCode::WrongProject)
                        .then_some(hello.hello.project_root),
                })
            } else {
                reply.stop_state = Some(StopState::Completed);
                HandshakeReply::welcome(reply)
            };
            write_frame(&mut writer, &terminal, MAX_HANDSHAKE_BYTES)
                .await
                .expect("write the 1.0 reply");
        });
        let result = orch_client::stop(&cfg).await;
        use orch_client::ClientError::{Connection, Remote};
        match (reject, result) {
            (None, Ok(outcome)) => assert!(outcome.clean),
            (Some(RejectCode::StopFailed), Err(Remote(error))) => {
                assert_eq!(error.execution, orch_proto::error::Execution::Unknown);
            }
            (
                Some(RejectCode::Busy),
                Err(Connection(ConnectFailure::Busy {
                    sessions: 16,
                    cap: 16,
                    ..
                })),
            )
            | (
                Some(RejectCode::WrongProject),
                Err(Connection(ConnectFailure::WrongProject { .. })),
            )
            | (
                Some(RejectCode::HandshakeFailed),
                Err(Connection(ConnectFailure::NoDaemon {
                    detail: NoDaemonDetail::RequestOutcomeUnknown,
                    ..
                })),
            ) => {}
            other => panic!("unexpected 1.0 result: {other:?}"),
        }
        server.await.expect("1.0 fixture finished");
    }
}

async fn run_a_completed_welcome_cannot_open_an_ordinary_session(root: &Path) {
    let (_dir, listener, cfg) = fixture(root);
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept session client");
        let (reader, mut writer) = stream.into_split();
        let hello: HelloFrame = FrameReader::new(BufReader::new(reader))
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("decode hello")
            .expect("receive hello");
        assert_eq!(hello.hello.intent, Intent::Session);
        let mut reply = welcome(&hello, StopState::Completed, std::process::id());
        reply.protocol = hello.hello.protocol;
        reply.binary = hello.hello.binary.clone();
        reply.compatible = true;
        write_frame(
            &mut writer,
            &HandshakeReply::welcome(reply),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write the unexpected Stop welcome");
    });
    assert!(matches!(
        orch_client::Client::connect(&cfg).await,
        Err(orch_client::ClientError::Connection(
            ConnectFailure::NoDaemon {
                detail: NoDaemonDetail::HandshakeFailed,
                ..
            }
        )),
    ));
    server.await.expect("session fixture finished");
}

async fn run_accepted_stop_deadline_has_its_own_diagnosis(root: &Path) {
    let (_dir, listener, cfg) = fixture(root);
    let (accepted, observed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .expect("the scripted fixture operation succeeds");
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("decode the fixture Hello")
            .expect("receive the fixture Hello");
        write_frame(
            &mut writer,
            &HandshakeReply::welcome(welcome(&hello, StopState::Accepted, std::process::id())),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("the scripted fixture operation succeeds");
        accepted.send(()).expect("notify after sending acceptance");
        std::future::pending::<()>().await;
    });
    let stopping = tokio::spawn(async move { orch_client::stop(&cfg).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), observed)
        .await
        .expect("client must reach the scripted handshake before its deadline")
        .expect("the scripted fixture operation succeeds");
    // Let the client read acceptance before advancing only Tokio's clock.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    let error = stopping
        .await
        .expect("the scripted fixture operation succeeds")
        .expect_err("incomplete Stop must fail");
    assert_eq!(error.exit_code(), 7);
    let text = error.render(false);
    assert!(
        text.contains(&format!(
            "daemon accepted stop but PID {} is still running after 30 s",
            std::process::id()
        )),
        "{text}"
    );
    assert!(text.contains("inspect state before retrying"), "{text}");
    assert!(!text.contains("Start it with"), "{text}");
    server.abort();
    let _ = server.await;
}

async fn run_completed_reply_with_owner_guard_still_held_times_out(root: &Path) {
    assert_owner_guard_timeout(root, &[StopState::Accepted, StopState::Completed]).await;
}

async fn run_a_terminal_first_reply_still_waits_for_owner_release(root: &Path) {
    assert_owner_guard_timeout(root, &[StopState::Completed]).await;
}

async fn assert_owner_guard_timeout(root: &Path, states: &'static [StopState]) {
    use nix::fcntl::{Flock, FlockArg};

    // Each sequence gets identical setup in two fresh projects. Only flock
    // ownership differs. The matching free case requires the same live PID,
    // instance, socket, record and native lock to certify release.
    for held in [false, true] {
        let (dir, listener, cfg) = fixture(root);
        let pid = std::process::id();
        released_data_directory(&dir.path().join("data"), &cfg, pid);
        release_owner_guard(dir.path());
        let guard = held.then(|| {
            let file = fs::File::open(dir.path().join(".orchestry/.daemon-owner.lock"))
                .expect("open the fixture's legacy guard");
            Flock::lock(file, FlockArg::LockExclusiveNonblock)
                .expect("hold the fixture's legacy guard")
        });
        let mut server = completed_stop_server(listener, pid, states);
        let stopping = orch_client::stop(&cfg);
        tokio::pin!(stopping);
        if !held {
            assert!(
                stopping
                    .await
                    .expect("the free guard certifies release")
                    .clean
            );
            server.await.expect("observe free-control session close");
            continue;
        }

        let started = Instant::now();
        tokio::select! {
            biased;
            result = &mut stopping => panic!("Stop returned with the guard held: {result:?}"),
            closed = tokio::time::timeout(Duration::from_secs(2), &mut server) => {
                closed.expect("reach session close before the observation deadline")
                    .expect("observe held-control session close");
            }
        }
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "real deadline must remain far away"
        );
        tokio::time::pause();
        // In the current-thread runtime Tokio inhibits automatic clock
        // advancement while the blocking lock probe is queued or running.
        // Poll Stop first after the probe wakes it. Clock progress then
        // witnesses a completed probe that left Stop waiting for a retry.
        tokio::select! {
            biased;
            result = &mut stopping => panic!("Stop returned after probing a held guard: {result:?}"),
            () = tokio::time::sleep(Duration::from_millis(1)) => {}
        }
        let error = stopping
            .await
            .expect_err("the held legacy guard must prevent release");
        assert_eq!(error.exit_code(), 7);
        assert!(error.render(false).contains(&format!(
            "daemon accepted stop but PID {pid} is still running after 30 s",
        )));
        drop(guard);
    }
}
