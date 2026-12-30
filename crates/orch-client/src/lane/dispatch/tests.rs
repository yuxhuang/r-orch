use super::*;
use crate::lane::tests::{caller, hello_protocol, invented, ok, serve};
use orch_domain::OrchestratorEvent;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use serde_json::{Value, json};
use tokio::task::JoinHandle;

/// A SQLite dispatch session on an in-memory peer that answers the requests in
/// order. An empty reply leaves its request unanswered. The handle returns the
/// hello and every request the peer read.
async fn open(
    replies: Vec<String>,
) -> (tempfile::TempDir, DispatchSession, JoinHandle<Vec<Vec<u8>>>) {
    let (dir, config) = invented(true);
    let (client, peer) = tokio::io::duplex(64 * 1024);
    let peer = tokio::spawn(serve(peer, None, replies, Duration::ZERO));
    let lane = DispatchSession::from_stream(
        Project::pointed_by(&config),
        client,
        caller(),
        SessionMode::Normal,
    )
    .await
    .expect("a session");
    (dir, lane, peer)
}

fn refusal(execution: Execution) -> ErrorBody {
    ErrorBody::new(ErrorCode::Conflict, "invented refusal", execution)
}

fn err(body: &ErrorBody) -> String {
    format!(
        "\"err\":{}",
        serde_json::to_string(body).expect("an error body")
    )
}

async fn switch_off(lane: &mut DispatchSession) -> Result<DispatchState, ClientError> {
    lane.dispatch_set(args::DispatchSetArgs {
        dispatch: args::DispatchSwitch::Off,
    })
    .await
}

/// The session is retired: nothing more is written and the peer saw the hello
/// and one request.
async fn assert_retired(lane: DispatchSession, peer: JoinHandle<Vec<Vec<u8>>>) {
    assert_retired_after(lane, peer, 2).await;
}

async fn assert_retired_after(
    mut lane: DispatchSession,
    peer: JoinHandle<Vec<Vec<u8>>>,
    lines: usize,
) {
    let error = switch_off(&mut lane).await.expect_err("a retired session");
    assert_eq!(error.exit_code(), 7);
    assert!(matches!(error, ClientError::Connection(_)));
    assert!(lane.dispatch_tick(args::DispatchTickArgs {}).await.is_err());
    assert_eq!(lane.last_commit_seq(), None);
    drop(lane);
    assert_eq!(peer.await.expect("the peer finishes").len(), lines);
}

/// The original refusal arrives before or after the cancel acknowledgement.
#[tokio::test]
async fn sqlite_observed_refusal_keeps_the_session_only_when_not_executed() {
    let ack = "\"ok\":null,\"commit_seq\":7";
    for execution in [
        Execution::Unknown,
        Execution::Completed,
        Execution::NotExecuted,
    ] {
        for original_first in [true, false] {
            let sent = refusal(execution);
            let mut replies = if original_first {
                vec![err(&sent), ack.to_owned()]
            } else {
                vec![String::new(), format!("{ack}}}\n{{\"id\":1,{}", err(&sent))]
            };
            replies.push(ok(&json!({"launched": []})));
            let (_dir, mut lane, peer) = open(replies).await;
            let result = lane
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect("write the tick")
                .observe(std::future::ready(()), |_| {})
                .await;
            assert!(matches!(result, Err(CancelError::OriginalRemote(body)) if *body == sent));
            if execution == Execution::NotExecuted {
                lane.dispatch_tick(args::DispatchTickArgs {})
                    .await
                    .expect("the same session")
                    .finish()
                    .await
                    .expect("read the terminal barrier");
                drop(lane);
                assert_eq!(peer.await.expect("the peer finishes").len(), 4);
            } else {
                assert_retired_after(lane, peer, 3).await;
            }
        }
    }
}

#[tokio::test]
async fn sqlite_observed_unknown_refusal_without_a_signal_retires_the_session() {
    let sent = refusal(Execution::Unknown);
    let (_dir, mut lane, peer) = open(vec![err(&sent)]).await;
    let result = lane
        .dispatch_tick(args::DispatchTickArgs {})
        .await
        .expect("write the tick")
        .observe(std::future::pending(), |_| {})
        .await;
    assert!(matches!(result, Err(CancelError::OriginalRemote(body)) if *body == sent));
    assert_retired(lane, peer).await;
}

#[tokio::test]
async fn sqlite_switch_refusal_not_proven_unexecuted_retires_the_session() {
    for execution in [Execution::Unknown, Execution::Completed] {
        let sent = refusal(execution);
        let (_dir, mut lane, peer) = open(vec![err(&sent)]).await;
        let error = switch_off(&mut lane).await.expect_err("refused");
        assert!(matches!(error, ClientError::Remote(body) if body == sent));
        assert_retired(lane, peer).await;
    }
}

#[tokio::test]
async fn sqlite_stream_refusal_not_proven_unexecuted_retires_the_session() {
    for execution in [Execution::Unknown, Execution::Completed] {
        let sent = refusal(execution);
        let (_dir, mut lane, peer) = open(vec![err(&sent)]).await;
        let error = lane
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("write the tick")
            .finish()
            .await
            .expect_err("refused");
        assert!(matches!(error, ClientError::Remote(body) if body == sent));
        assert_retired(lane, peer).await;
    }
}

#[tokio::test]
async fn sqlite_stream_refusal_proven_unexecuted_keeps_the_session() {
    let sent = refusal(Execution::NotExecuted);
    let (_dir, mut lane, peer) =
        open(vec![err(&sent), ok(&json!({"launched": ["tsk_invented"]}))]).await;
    let error = lane
        .dispatch_tick(args::DispatchTickArgs {})
        .await
        .expect("write the tick")
        .finish()
        .await
        .expect_err("refused");
    assert!(matches!(error, ClientError::Remote(body) if body == sent));
    let tick = lane
        .dispatch_tick(args::DispatchTickArgs {})
        .await
        .expect("the same session")
        .finish()
        .await
        .expect("read the terminal barrier");
    assert_eq!(tick.launched, ["tsk_invented"]);
    drop(lane);
    assert_eq!(peer.await.expect("the peer finishes").len(), 3);
}

#[tokio::test]
async fn sqlite_run_task_reads_its_events_and_the_whole_task() {
    let event = OrchestratorEvent::TaskAssigned {
        task_id: "tsk_invented".into(),
        agent_id: "agt_invented".into(),
    };
    let task = json!({
        "id": "tsk_invented", "title": "invented", "description": "invented",
        "status": "done", "priority": 2, "assignee": "agt_invented",
        "labels": ["invented"], "depends_on": ["tsk_earlier"],
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 1, "max_attempts": 3, "workspace_mode": "shared",
        "workspace": "invented", "scope": ["src/**"], "feedback": "invented",
        "goalId": "goal_invented", "attachments": ["invented.txt"],
        "proof": {"branch": "invented", "files_changed": ["src/lib.rs"]},
        "review_criteria": ["test_pass"],
        "review_results": [{"criterion": "test_pass", "passed": true, "output": "ok"}]
    });
    let part = json!({"n": 0, "kind": "event", "data": event});
    let terminal = ok(&json!({"tasks": [task], "exit_code": 0}));
    let (_dir, mut lane, peer) =
        open(vec![format!("\"part\":{part}}}\n{{\"id\":1,{terminal}")]).await;
    let task_id = orch_proto::bounded::Id::new("tsk_invented").expect("an invented id");
    let mut call = lane
        .dispatch_run_task(args::DispatchRunTaskArgs { task_id })
        .await
        .expect("write the run");
    match call.next().await.expect("an event") {
        Progress::Event(read) => assert_eq!(*read, event),
        Progress::Done(_) => panic!("the event comes first"),
    }
    let Progress::Done(run) = call.next().await.expect("the result") else {
        panic!("one event only");
    };
    let expected: Task = serde_json::from_value(task).expect("a task");
    assert_eq!(run.tasks, [expected]);
    assert_eq!(run.exit_code, 0);
    drop(call);
    assert_eq!(lane.last_commit_seq(), Some(7));
    drop(lane);
    assert_eq!(peer.await.expect("the peer finishes").len(), 2);
}

#[tokio::test(start_paused = true)]
async fn sqlite_switch_without_a_reply_times_out_and_retires_the_session() {
    let (_dir, mut lane, peer) = open(vec![String::new()]).await;
    let started = tokio::time::Instant::now();
    let error = switch_off(&mut lane).await.expect_err("no reply");
    assert_eq!(error.exit_code(), 7);
    assert_eq!(started.elapsed(), handshake::STOP_COMPLETION_TIMEOUT);
    assert_retired(lane, peer).await;
}

#[tokio::test(start_paused = true)]
async fn sqlite_stream_read_dropped_midway_retires_the_session() {
    let (_dir, mut lane, peer) = open(vec![String::new()]).await;
    let mut call = lane
        .dispatch_tick(args::DispatchTickArgs {})
        .await
        .expect("write the tick");
    assert!(
        tokio::time::timeout(Duration::from_secs(1), call.next())
            .await
            .is_err()
    );
    drop(call);
    assert_retired(lane, peer).await;
}

#[tokio::test(start_paused = true)]
async fn sqlite_busy_retry_and_its_handshake_end_with_the_budget() {
    let (_dir, config) = invented(true);
    let attempts = std::cell::Cell::new(0);
    let (client, peer) = tokio::io::duplex(4096);
    // Reads until the client gives up and never answers the hello.
    let peer = tokio::spawn(async move {
        let mut read = ndjson::FrameReader::new(tokio::io::BufReader::new(peer));
        let mut lines = 0;
        while let Ok(Some(_)) = read.read_line(handshake::MAX_HANDSHAKE_BYTES).await {
            lines += 1;
        }
        lines
    });
    let mut client = Some(client);
    let started = tokio::time::Instant::now();
    let result = DispatchSession::connect_with_transport(caller(), SessionMode::Normal, || {
        attempts.set(attempts.get() + 1);
        let first = attempts.get() == 1;
        let stream = if first { None } else { client.take() };
        let project = Project::pointed_by(&config);
        async move {
            match stream {
                Some(stream) => Ok((project, stream)),
                None => {
                    // Leaves less of the budget than one handshake may take.
                    tokio::time::sleep(BUSY_WAIT - Duration::from_secs(1)).await;
                    Err(NoDaemon::Busy {
                        project_root: "invented".into(),
                        pid: None,
                        sessions: 3,
                        cap: 3,
                    }
                    .into())
                }
            }
        }
    })
    .await;
    assert!(matches!(
        result,
        Err(ClientError::Connection(NoDaemon::Busy { sessions: 3, .. }))
    ));
    assert_eq!(started.elapsed(), BUSY_WAIT);
    assert_eq!(attempts.get(), 2);
    assert_eq!(peer.await.expect("the peer finishes"), 1, "the hello only");
}

async fn check_switch(pointed: bool) {
    let (_dir, config) = invented(pointed);
    let project = if pointed {
        Project::pointed_by(&config)
    } else {
        config.project().expect("the invented file project")
    };
    let refusal = ErrorBody::new(
        ErrorCode::Conflict,
        "invented refusal",
        Execution::NotExecuted,
    );
    let (client, peer) = tokio::io::duplex(4096);
    let replies = vec![
        format!(
            "\"err\":{}",
            serde_json::to_string(&refusal).expect("a refusal frame")
        ),
        ok(&json!({"dispatch_on": true, "batch_active": false})),
        ok(&json!({"dispatch_on": false, "batch_active": true})),
    ];
    let peer = tokio::spawn(serve(peer, None, replies, Duration::ZERO));
    let mut lane = DispatchConnection::from_stream(project, client, caller(), SessionMode::Normal)
        .await
        .expect("open the selected lane");
    let error = lane
        .dispatch(args::DispatchSwitch::Off)
        .await
        .expect_err("the switch is refused");
    assert!(matches!(error, ClientError::Remote(body) if body == refusal));
    let on = lane
        .dispatch(args::DispatchSwitch::On)
        .await
        .expect("same session confirms on");
    assert!(on.dispatch_on);
    assert!(!on.batch_active);
    let state = lane
        .dispatch(args::DispatchSwitch::Off)
        .await
        .expect("same session confirms off");
    assert!(!state.dispatch_on);
    assert!(state.batch_active);
    drop(lane);

    let received = peer.await.expect("the peer finishes");
    let protocol = if pointed {
        orch_proto::v3::PROTOCOL
    } else {
        orch_proto::LOCAL_PROTOCOL
    };
    assert_eq!(hello_protocol(&received), protocol);
    assert_eq!(received.len(), 4);
    for (index, (line, mode)) in received[1..].iter().zip(["off", "on", "off"]).enumerate() {
        let frame: Value = serde_json::from_slice(line).expect("a request");
        assert_eq!(
            frame,
            json!({"id": index + 1, "req": {"op": "dispatch.set", "args": {"dispatch": mode}}})
        );
    }
}

#[tokio::test]
async fn file_switch_is_confirmed_on_the_same_lane_after_a_refusal() {
    check_switch(false).await;
}

#[tokio::test]
async fn sqlite_switch_is_confirmed_on_the_same_lane_after_a_refusal() {
    check_switch(true).await;
}

#[tokio::test]
async fn sqlite_tick_and_task_read_their_terminal_replies() {
    let (_dir, config) = invented(true);
    let (client, peer) = tokio::io::duplex(4096);
    let replies = vec![
        ok(&json!({"launched": []})),
        ok(&json!({"tasks": [], "exit_code": 1})),
    ];
    let peer = tokio::spawn(serve(peer, None, replies, Duration::ZERO));
    let mut lane = DispatchSession::from_stream(
        Project::pointed_by(&config),
        client,
        caller(),
        SessionMode::Normal,
    )
    .await
    .expect("a session");
    let tick = lane
        .dispatch_tick(args::DispatchTickArgs {})
        .await
        .expect("write the tick")
        .observe(std::future::pending(), |_| {})
        .await
        .expect("read the terminal barrier");
    assert!(tick.launched.is_empty());
    let task_id = orch_proto::bounded::Id::new("tsk_invented").expect("an invented id");
    let run = lane
        .dispatch_run_task(args::DispatchRunTaskArgs { task_id })
        .await
        .expect("write the run")
        .finish()
        .await
        .expect("read the run result");
    assert!(run.tasks.is_empty());
    assert_eq!(run.exit_code, 1);
    assert_eq!(lane.last_commit_seq(), Some(7));
    drop(lane);

    let received = peer.await.expect("the peer finishes");
    assert_eq!(received.len(), 3);
    let tick: Value = serde_json::from_slice(&received[1]).expect("a tick request");
    assert_eq!(
        tick,
        json!({"id": 1, "req": {"op": "dispatch.tick", "args": {}}})
    );
    let run: Value = serde_json::from_slice(&received[2]).expect("a run request");
    assert_eq!(
        run,
        json!({"id": 2, "req": {"op": "dispatch.run_task", "args": {"task_id": "tsk_invented"}}})
    );
}

#[tokio::test]
async fn sqlite_malformed_switch_reply_poisons_without_resending() {
    let (_dir, config) = invented(true);
    let (client, peer) = tokio::io::duplex(4096);
    let replies = vec![ok(&json!({"dispatch_on": false}))];
    let peer = tokio::spawn(serve(peer, None, replies, Duration::ZERO));
    let mut lane = DispatchSession::from_stream(
        Project::pointed_by(&config),
        client,
        caller(),
        SessionMode::Normal,
    )
    .await
    .expect("a session");
    for _ in 0..2 {
        let error = lane
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::Off,
            })
            .await
            .expect_err("the outcome is unknown");
        assert_eq!(error.exit_code(), 7);
        assert!(matches!(error, ClientError::Connection(_)));
        assert_eq!(lane.last_commit_seq(), None);
    }
    drop(lane);
    assert_eq!(peer.await.expect("the peer finishes").len(), 2);
}

#[tokio::test(start_paused = true)]
async fn sqlite_observation_keeps_only_strictly_decoded_results_after_lost_cancel() {
    use orch_proto::frame::MAX_FRAME_BYTES;
    use orch_proto::handshake::{HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES};
    use orch_proto::ndjson::FrameReader;
    use tokio::io::{AsyncWriteExt as _, BufReader};

    for valid in [true, false] {
        let (_dir, config) = invented(true);
        let (client, peer) = tokio::io::duplex(4096);
        let peer = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(peer);
            let mut read = FrameReader::new(BufReader::new(read));
            let hello: HelloFrame = read
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("read hello")
                .expect("hello present");
            ndjson::write_frame(
                &mut write,
                &HandshakeReply::welcome(Welcome {
                    protocol: orch_proto::v3::PROTOCOL,
                    binary: hello.hello.binary,
                    project_id: hello.hello.project_id,
                    project_root: hello.hello.project_root,
                    instance: orch_proto::bounded::Id::new("fixture-instance").expect("valid id"),
                    pid: 42,
                    compatible: true,
                    stop_state: None,
                }),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write welcome");
            let original: Value = read
                .read(MAX_FRAME_BYTES)
                .await
                .expect("read request")
                .expect("request present");
            assert_eq!(original["req"]["op"], "dispatch.tick");
            let cancel: Value = read
                .read(MAX_FRAME_BYTES)
                .await
                .expect("read cancel")
                .expect("cancel present");
            assert_eq!(
                cancel,
                json!({"id":2,"req":{"op":"request.cancel","args":{"id":1}}})
            );

            let payload = if valid {
                json!({"launched":[]})
            } else {
                json!({"launched":[], "extra":true})
            };
            ndjson::write_frame(
                &mut write,
                &json!({"id":1,"ok":payload,"commit_seq":51}),
                MAX_FRAME_BYTES,
            )
            .await
            .expect("write terminal");
            write
                .shutdown()
                .await
                .expect("close without cancel acknowledgement");
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for EOF")
                    .is_none()
            );
        });
        let mut lane = DispatchSession::from_stream(
            Project::pointed_by(&config),
            client,
            caller(),
            SessionMode::Normal,
        )
        .await
        .expect("open session");
        let result = lane
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("a fake tick")
            .observe(std::future::ready(()), |_| {})
            .await;
        if valid {
            assert!(
                matches!(result, Err(CancelError::Client { original: OriginalOutcome::Ok(tick), .. })
                if tick.launched.is_empty())
            );
            assert_eq!(lane.last_commit_seq(), Some(51));
        } else {
            assert!(matches!(
                result,
                Err(CancelError::Client {
                    original: OriginalOutcome::Unknown,
                    ..
                })
            ));
            assert_eq!(lane.last_commit_seq(), None);
        }
        assert!(lane.dispatch_tick(args::DispatchTickArgs {}).await.is_err());
        drop(lane);
        peer.await.expect("the peer saw only original and cancel");
    }
}

type PeerRead =
    ndjson::FrameReader<tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>;
type PeerWrite = tokio::io::WriteHalf<tokio::io::DuplexStream>;

async fn serve_dispatch<F, Fut>(peer: tokio::io::DuplexStream, script: F)
where
    F: FnOnce(PeerRead, PeerWrite) -> Fut,
    Fut: Future<Output = ()>,
{
    use orch_proto::handshake::{HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES};
    let (read, mut write) = tokio::io::split(peer);
    let mut read = ndjson::FrameReader::new(tokio::io::BufReader::new(read));
    let hello: HelloFrame = read
        .read(MAX_HANDSHAKE_BYTES)
        .await
        .expect("read hello")
        .expect("hello");
    ndjson::write_frame(
        &mut write,
        &HandshakeReply::welcome(Welcome {
            protocol: orch_proto::v3::PROTOCOL,
            binary: hello.hello.binary,
            project_id: hello.hello.project_id,
            project_root: hello.hello.project_root,
            instance: orch_proto::bounded::Id::new("fixture-instance").expect("valid id"),
            pid: 42,
            compatible: true,
            stop_state: None,
        }),
        MAX_HANDSHAKE_BYTES,
    )
    .await
    .expect("write welcome");
    script(read, write).await;
}

#[tokio::test(start_paused = true)]
async fn typed_observation_delivers_populated_results_and_reuses_both_terminal_orders() {
    use orch_proto::frame::MAX_FRAME_BYTES;
    for cancel_first in [false, true] {
        let (_dir, config) = invented(true);
        let (client, peer) = tokio::io::duplex(4096);
        let (signal, signalled) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(serve_dispatch(
            peer,
            move |mut read, mut write| async move {
                let request: Value = read
                    .read(MAX_FRAME_BYTES)
                    .await
                    .expect("read tick")
                    .expect("tick");
                assert_eq!(
                    request,
                    json!({"id":1,"req":{"op":"dispatch.tick","args":{}}})
                );
                ndjson::write_frame(&mut write, &json!({"id":1,"part":{
                "n":1,"kind":"event","data":{"type":"task:assigned","taskId":"tsk_invented","agentId":"agt_invented"}
            }}), MAX_FRAME_BYTES).await.expect("write populated part");
                let cancel: Value = read
                    .read(MAX_FRAME_BYTES)
                    .await
                    .expect("read cancel")
                    .expect("cancel");
                assert_eq!(
                    cancel,
                    json!({"id":2,"req":{"op":"request.cancel","args":{"id":1}}})
                );
                let original = json!({"id":1,"ok":{"launched":["tsk_invented"]},"commit_seq":51});
                let cancel = json!({"id":2,"ok":null,"commit_seq":52});
                let replies = if cancel_first {
                    [cancel, original]
                } else {
                    [original, cancel]
                };
                for reply in replies {
                    ndjson::write_frame(&mut write, &reply, MAX_FRAME_BYTES)
                        .await
                        .expect("write terminal");
                }
                let next: Value = read
                    .read(MAX_FRAME_BYTES)
                    .await
                    .expect("read run")
                    .expect("run");
                assert_eq!(
                    next,
                    json!({"id":3,"req":{"op":"dispatch.run_task","args":{"task_id":"tsk_invented"}}})
                );
                ndjson::write_frame(&mut write, &json!({"id":3,"ok":{"tasks":[{
                "id":"tsk_invented","title":"Fixture","description":"Fixture","status":"done",
                "priority":1,"created_at":"2026-01-01T00:00:00Z","updated_at":"2026-01-01T00:00:00Z",
                "attempts":1,"max_attempts":2
            }],"exit_code":0},"commit_seq":53}), MAX_FRAME_BYTES).await.expect("write populated result");
                assert!(
                    read.read_line(MAX_FRAME_BYTES)
                        .await
                        .expect("await EOF")
                        .is_none()
                );
            },
        ));
        let mut lane = DispatchSession::from_stream(
            Project::pointed_by(&config),
            client,
            caller(),
            SessionMode::Normal,
        )
        .await
        .expect("open session");
        let mut events = Vec::new();
        let mut signal = Some(signal);
        let tick = lane
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("start tick")
            .observe(
                async {
                    signalled.await.expect("event signals cancellation");
                },
                |event| {
                    events.push(event);
                    signal
                        .take()
                        .expect("one delivered event")
                        .send(())
                        .expect("observer receives signal");
                },
            )
            .await
            .expect("both terminals drained");
        assert_eq!(tick.launched, ["tsk_invented"]);
        assert!(
            matches!(&*events[0], orch_domain::OrchestratorEvent::TaskAssigned { task_id, agent_id }
            if task_id == "tsk_invented" && agent_id == "agt_invented")
        );
        assert_eq!(lane.last_commit_seq(), Some(51));
        let run = lane
            .dispatch_run_task(args::DispatchRunTaskArgs {
                task_id: orch_proto::bounded::Id::new("tsk_invented").expect("valid task id"),
            })
            .await
            .expect("reuse lane")
            .finish()
            .await
            .expect("decode populated tasks");
        assert_eq!(run.tasks.len(), 1);
        assert_eq!(run.tasks[0].id, "tsk_invented");
        assert_eq!(run.exit_code, 0);
        assert_eq!(lane.last_commit_seq(), Some(53));
        drop(lane);
        peer.await.expect("requests sent once");
    }
}

#[tokio::test(start_paused = true)]
async fn abandoned_typed_observation_recovers_known_and_unknown_once_and_never_resends() {
    use orch_proto::frame::MAX_FRAME_BYTES;
    use std::task::Poll;
    for known in [false, true] {
        let (_dir, config) = invented(true);
        let (client, peer) = tokio::io::duplex(4096);
        let (ready, take_outcome) = tokio::sync::oneshot::channel();
        let peer = tokio::spawn(serve_dispatch(
            peer,
            move |mut read, mut write| async move {
                let original: Value = read
                    .read(MAX_FRAME_BYTES)
                    .await
                    .expect("read tick")
                    .expect("tick");
                assert_eq!(original["id"], 1);
                let cancel: Value = read
                    .read(MAX_FRAME_BYTES)
                    .await
                    .expect("read cancel")
                    .expect("cancel");
                assert_eq!(
                    cancel,
                    json!({"id":2,"req":{"op":"request.cancel","args":{"id":1}}})
                );
                if known {
                    ndjson::write_frame(
                        &mut write,
                        &json!({
                            "id":1,"ok":{"launched":["tsk_invented"]},"commit_seq":59
                        }),
                        MAX_FRAME_BYTES,
                    )
                    .await
                    .expect("write terminal");
                }
                ready.send(()).expect("caller waits for cut point");
                assert!(
                    read.read_line(MAX_FRAME_BYTES)
                        .await
                        .expect("await EOF")
                        .is_none()
                );
            },
        ));
        let mut lane = DispatchSession::from_stream(
            Project::pointed_by(&config),
            client,
            caller(),
            SessionMode::Normal,
        )
        .await
        .expect("open session");
        let mut call = lane
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("start tick");
        {
            let mut observation = std::pin::pin!(call.observe(std::future::ready(()), |_| {}));
            tokio::select! {
                _ = &mut observation => panic!("cancel is still awaiting its terminal"),
                ready = take_outcome => ready.expect("peer reached cut point"),
            }
            std::future::poll_fn(|cx| {
                assert!(observation.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        let original = call.take_abandoned_outcome().expect("recover once");
        if known {
            assert!(
                matches!(original, OriginalOutcome::Ok(tick) if tick.launched == ["tsk_invented"])
            );
        } else {
            assert!(matches!(original, OriginalOutcome::Unknown));
        }
        assert!(call.take_abandoned_outcome().is_none());
        drop(call);
        assert_eq!(lane.last_commit_seq(), known.then_some(59));
        assert!(lane.dispatch_tick(args::DispatchTickArgs {}).await.is_err());
        drop(lane);
        peer.await.expect("no resend");
    }
}

#[tokio::test]
async fn malformed_batch_terminal_is_unknown_and_prevents_another_submission() {
    let (_dir, config) = invented(true);
    let (client, peer) = tokio::io::duplex(4096);
    let replies = vec![ok(&json!({"all_done": null}))];
    let peer = tokio::spawn(serve(peer, None, replies, Duration::ZERO));
    let mut lane = DispatchSession::from_stream(
        Project::pointed_by(&config),
        client,
        caller(),
        SessionMode::Normal,
    )
    .await
    .expect("a session");
    let error = lane
        .dispatch_until_terminal()
        .await
        .expect("send batch once")
        .finish()
        .await
        .expect_err("a batch terminal must be a string");
    assert!(matches!(error, ClientError::Connection(_)));
    assert!(matches!(
        lane.dispatch_run_all().await,
        Err(ClientError::Connection(_))
    ));
    assert_eq!(lane.last_commit_seq(), None);
    drop(lane);
    assert_eq!(peer.await.expect("peer finishes").len(), 2);
}
