use orch_client::ClientConfig;
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::error::{ConnectFailure, NoDaemonDetail};
use orch_proto::handshake::{
    Caller, CallerKind, HandshakeReply, HelloFrame, Intent, MAX_HANDSHAKE_BYTES, Reject,
    RejectCode, SessionMode, StopState, Welcome,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::os::unix::fs::PermissionsExt;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixListener;

fn fixture() -> (tempfile::TempDir, UnixListener, ClientConfig) {
    let dir = tempfile::Builder::new().prefix("cs-").tempdir().unwrap();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .unwrap();
    let socket = dir.path().join("s");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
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
/// The owner guard as the real daemon leaves it once drained: an owned, 0600,
/// unlocked regular file. `Project::owner_released` observes release through
/// it whatever the Welcome PID is on this host.
fn release_owner_guard(dir: &std::path::Path) {
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.join(".orchestry/.daemon-owner.lock"))
        .unwrap();
}

/// A successful stop must see the client close its half so drain can finish.
fn completed_stop_server(
    listener: UnixListener,
    pid: u32,
    states: &'static [StopState],
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader.read(MAX_HANDSHAKE_BYTES).await.unwrap().unwrap();
        assert_eq!(hello.hello.intent, Intent::Stop);
        for &state in states {
            write_frame(
                &mut writer,
                &HandshakeReply::welcome(welcome(&hello, state, pid)),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .unwrap();
        }
        assert!(
            reader
                .read_line(MAX_HANDSHAKE_BYTES)
                .await
                .unwrap()
                .is_none()
        );
    })
}

fn welcome(hello: &HelloFrame, state: StopState, pid: u32) -> Welcome {
    Welcome {
        protocol: orch_proto::LOCAL_PROTOCOL + 1,
        binary: BoundedString::new("future").unwrap(),
        project_root: hello.hello.project_root.clone(),
        project_id: hello.hello.project_id,
        instance: Id::new("instance").unwrap(),
        pid,
        compatible: false,
        stop_state: Some(state),
    }
}

// Decided by the owner guard: the PID is alive (this process), so only the
// unlocked 0600 guard can report release.
#[tokio::test]
async fn frozen_stop_completes_across_binary_and_protocol_skew() {
    let (dir, listener, cfg) = fixture();
    release_owner_guard(dir.path());
    let server = completed_stop_server(
        listener,
        std::process::id(),
        &[StopState::Accepted, StopState::Completed],
    );
    assert!(orch_client::stop(&cfg).await.unwrap().clean);
    server.await.unwrap();
}

// The GitHub ubuntu runner condition: the daemon's PID is a live process of
// another user (kill(pid, 0) is EPERM, never ESRCH). PID 1 is alive on every
// Unix host, container included. Release must come from the guard alone.
#[tokio::test]
async fn stop_completes_through_the_released_guard_while_the_owner_pid_is_a_live_foreign_process() {
    let (dir, listener, cfg) = fixture();
    release_owner_guard(dir.path());
    let server = completed_stop_server(listener, 1, &[StopState::Accepted, StopState::Completed]);
    assert!(orch_client::stop(&cfg).await.unwrap().clean);
    server.await.unwrap();
}

#[tokio::test]
async fn stop_caller_attaching_after_admission_can_receive_only_completion() {
    let (dir, listener, cfg) = fixture();
    release_owner_guard(dir.path());
    let server = completed_stop_server(listener, std::process::id(), &[StopState::Completed]);
    assert!(
        orch_client::stop(&cfg)
            .await
            .expect("terminal Stop reply")
            .clean
    );
    server.await.expect("terminal fixture finished");
}

#[tokio::test]
async fn stop_acceptance_without_cleanup_completion_is_failure() {
    let (_dir, listener, cfg) = fixture();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader.read(MAX_HANDSHAKE_BYTES).await.unwrap().unwrap();
        write_frame(
            &mut writer,
            &HandshakeReply::welcome(welcome(&hello, StopState::Accepted, std::process::id())),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .unwrap();
    });
    let error = orch_client::stop(&cfg).await.unwrap_err();
    assert_eq!(error.exit_code(), 7);
    let text = error.render(false);
    assert!(text.contains("daemon accepted stop"), "{text}");
    assert!(text.contains("inspect state before retrying"), "{text}");
    assert!(!text.contains("Start it with"), "{text}");
    server.await.unwrap();
}

#[tokio::test]
async fn failed_cleanup_reject_preserves_failure_instead_of_claiming_success() {
    assert_failed_cleanup_reject(true).await;
}

#[tokio::test]
async fn settlement_first_preserves_cleanup_failure_without_acceptance() {
    assert_failed_cleanup_reject(false).await;
}

async fn assert_failed_cleanup_reject(send_accepted: bool) {
    let (_dir, listener, cfg) = fixture();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader.read(MAX_HANDSHAKE_BYTES).await.unwrap().unwrap();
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
            message: BoundedString::new("secret-cleanup-text").unwrap(),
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
        .unwrap();
    });
    let error = orch_client::stop(&cfg).await.unwrap_err();
    assert_eq!(error.exit_code(), 1);
    assert!(error.to_string().contains("cleanup failed"));
    assert!(!error.to_string().contains("secret-cleanup-text"));
    server.await.unwrap();
}

#[tokio::test]
async fn invalid_first_stop_replies_leave_outcome_unknown() {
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
        let (dir, listener, cfg) = fixture();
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

#[tokio::test]
async fn a_stop_without_a_reply_before_the_handshake_deadline_is_unknown() {
    let (_dir, listener, cfg) = fixture();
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
    let stopping = tokio::spawn(async move { orch_client::stop(&cfg).await });
    observed.await.expect("server received hello");
    tokio::time::pause();
    tokio::time::advance(orch_proto::handshake::HANDSHAKE_TIMEOUT).await;
    let error = stopping
        .await
        .expect("Stop task finished")
        .expect_err("no reply");
    assert!(matches!(
        error,
        orch_client::ClientError::Connection(ConnectFailure::NoDaemon {
            detail: NoDaemonDetail::RequestOutcomeUnknown,
            ..
        }),
    ));
    server.await.expect("silent fixture finished");
}

#[tokio::test]
async fn stop_failure_renders_bounded_escaped_cleanup_lines() {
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
        let (_dir, listener, cfg) = fixture();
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

#[tokio::test]
async fn stop_against_1_0_preserves_both_terminal_outcomes_and_handshake_rejections() {
    for reject in [
        None,
        Some(RejectCode::StopFailed),
        Some(RejectCode::Busy),
        Some(RejectCode::WrongProject),
        Some(RejectCode::HandshakeFailed),
    ] {
        let (dir, listener, cfg) = fixture();
        release_owner_guard(dir.path());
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

#[tokio::test]
async fn a_completed_welcome_cannot_open_an_ordinary_session() {
    let (_dir, listener, cfg) = fixture();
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

#[tokio::test]
async fn accepted_stop_deadline_has_its_own_diagnosis() {
    let (_dir, listener, cfg) = fixture();
    let (accepted, observed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader.read(MAX_HANDSHAKE_BYTES).await.unwrap().unwrap();
        write_frame(
            &mut writer,
            &HandshakeReply::welcome(welcome(&hello, StopState::Accepted, std::process::id())),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .unwrap();
        accepted.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    let stopping = tokio::spawn(async move { orch_client::stop(&cfg).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), observed)
        .await
        .expect("client must reach the scripted handshake before its deadline")
        .unwrap();
    // Let the client read acceptance before advancing only Tokio's clock.
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    let error = stopping.await.unwrap().unwrap_err();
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

#[tokio::test]
async fn completed_reply_with_owner_guard_still_held_times_out() {
    assert_owner_guard_timeout(&[StopState::Accepted, StopState::Completed]).await;
}

#[tokio::test]
async fn a_terminal_first_reply_still_waits_for_owner_release() {
    assert_owner_guard_timeout(&[StopState::Completed]).await;
}

async fn assert_owner_guard_timeout(states: &'static [StopState]) {
    use nix::fcntl::{Flock, FlockArg};
    use std::os::unix::fs::OpenOptionsExt;
    let (dir, listener, cfg) = fixture();
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(dir.path().join(".orchestry/.daemon-owner.lock"))
        .unwrap();
    let _guard = Flock::lock(file, FlockArg::LockExclusiveNonblock).unwrap();
    let (closed, observed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (reader, mut writer) = stream.into_split();
        let mut reader = FrameReader::new(BufReader::new(reader));
        let hello: HelloFrame = reader.read(MAX_HANDSHAKE_BYTES).await.unwrap().unwrap();
        for &state in states {
            let reply = welcome(&hello, state, std::process::id());
            write_frame(
                &mut writer,
                &HandshakeReply::welcome(reply),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .unwrap();
        }
        // Stop must close its session before checking release, so drain can finish.
        assert!(
            reader
                .read_line(MAX_HANDSHAKE_BYTES)
                .await
                .unwrap()
                .is_none()
        );
        closed.send(()).unwrap();
    });
    let stopping = tokio::spawn(async move { orch_client::stop(&cfg).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), observed)
        .await
        .expect("client must reach the scripted handshake before its deadline")
        .unwrap();
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    let error = stopping.await.unwrap().unwrap_err();
    assert_eq!(error.exit_code(), 7);
    assert!(error.render(false).contains(&format!(
        "daemon accepted stop but PID {} is still running after 30 s",
        std::process::id()
    )));
    server.await.unwrap();
}
