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
        Project::discover(&config.cwd, config.project_root.as_deref())
            .expect("the invented file project")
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

mod diagnostic {
    use super::super::*;
    use crate::protocol3::ordinary::{EXCLUDED_OPS, ExclusionReason};
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use orch_domain::{OrchestratorEvent, TaskStatus};
    use orch_proto::bounded::{BoundedString, Id};
    use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail};
    use orch_proto::frame::{
        Event, EventBody, EventFrame, MAX_FRAME_BYTES, Part, PartFrame, PartKind, RequestId,
        ResyncReason,
    };
    use orch_proto::handshake::{
        Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, SessionMode, Welcome,
    };
    use orch_proto::ndjson::{FrameReader, write_frame};
    use orch_proto::ops::{CATALOGUE, OpClass, Request, args};
    use orch_proto::v3::PROTOCOL;
    use orch_proto::v3::key::{KeyRule, key_rule, may_resend};
    use orch_proto::v3::page::sorts_of;
    use orch_proto::v3::request::RequestFrame3;
    use orch_proto::v3::response::{ErrFrame3, OkFrame3};
    use orch_proto::v3::revision::accepts_expected_revision;
    use serde::Serialize;
    use serde_json::{Value, json};
    use std::collections::BTreeSet;
    use std::future::Future;
    use std::num::NonZeroU64;
    use std::os::unix::fs::DirBuilderExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::{AsyncWriteExt as _, BufReader, DuplexStream, ReadHalf, WriteHalf};
    use tokio::task::JoinHandle;

    // The inherited wire matrix includes raw log-follow and a heterogeneous
    // operation table. Keep those fixtures on the reviewed stream engine.
    #[derive(Debug, PartialEq)]
    enum StreamResult {
        Tick(TickResult),
        Run(RunOutcome),
        Batch(BatchResult),
        Follow,
    }

    fn batch(frame: &OkFrame3) -> Result<BatchResult, InvalidReply> {
        serde_json::from_str::<StringEnum<BatchResult>>(check_unreplayed(frame)?)
            .map(|StringEnum(result)| result)
            .map_err(|_| InvalidReply)
    }

    fn log_terminal(frame: &OkFrame3) -> Result<(), InvalidReply> {
        serde_json::from_str(check_unreplayed(frame)?).map_err(|_| InvalidReply)
    }

    impl DispatchSession {
        fn is_poisoned(&self) -> bool {
            self.state.poisoned || self.session.is_failed()
        }

        async fn start_request(
            &mut self,
            request: Request,
        ) -> Result<DispatchCall<'_, StreamResult>, ClientError> {
            let decode: fn(&OkFrame3) -> Result<StreamResult, InvalidReply> = match request {
                Request::DispatchTick(_) => {
                    |frame| decode_tick_result(frame).map(StreamResult::Tick)
                }
                Request::DispatchRunTask(_) | Request::DispatchRunAll(_) => {
                    |frame| decode_run_outcome(frame).map(StreamResult::Run)
                }
                Request::DispatchUntilTerminal(_) => |frame| batch(frame).map(StreamResult::Batch),
                Request::LogsFollow(_) => {
                    |frame| log_terminal(frame).map(|()| StreamResult::Follow)
                }
                _ => {
                    return Err(ClientError::InvalidArguments(
                        "not a dispatch stream".into(),
                    ));
                }
            };
            self.begin_stream(request, decode).await
        }

        async fn follow_logs(
            &mut self,
            args: args::LogsFollowArgs,
        ) -> Result<DispatchCall<'_, ()>, ClientError> {
            self.begin_stream(Request::LogsFollow(args), log_terminal)
                .await
        }
    }

    impl<T> DispatchCall<'_, T> {
        async fn cancel(mut self) -> Result<T, CancelError<T>> {
            self.observe(std::future::ready(()), |_| {}).await
        }
    }

    type ServerRead = FrameReader<BufReader<ReadHalf<DuplexStream>>>;
    type ServerWrite = WriteHalf<DuplexStream>;

    fn id(text: &str) -> Id {
        Id::new(text).expect("an invented id")
    }

    /// An invented temporary project with private `.orchestry` directory and no
    /// real daemon, socket, or environment state.
    fn invented_project() -> (tempfile::TempDir, Project) {
        let dir = tempfile::tempdir().expect("create private temp dir");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(dir.path().join(".orchestry"))
            .expect("create private .orchestry dir");
        let project = Project::discover(dir.path(), None).expect("discover temp project");
        (dir, project)
    }

    fn caller() -> Caller {
        Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        }
    }

    fn welcome_v3(hello: &HelloFrame, protocol: u32) -> Welcome {
        Welcome {
            protocol,
            binary: BoundedString::new(orch_proto::BINARY_VERSION).expect("binary version fits"),
            project_id: hello.hello.project_id,
            project_root: hello.hello.project_root.clone(),
            instance: id("fixture-s1d-instance"),
            pid: 42,
            compatible: true,
            stop_state: None,
        }
    }

    async fn open_session<F, Fut>(script: F) -> (tempfile::TempDir, DispatchSession, JoinHandle<()>)
    where
        F: FnOnce(ServerRead, ServerWrite) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (dir, project) = invented_project();
        let (client, server) = tokio::io::duplex(256 * 1024);
        let peer = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(server);
            let mut read = FrameReader::new(BufReader::new(read));
            let hello: HelloFrame = read
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("read hello")
                .expect("hello frame present");
            assert_eq!(hello.hello.protocol, PROTOCOL);
            assert_eq!(hello.hello.binary.as_str(), orch_proto::BINARY_VERSION);
            write_frame(
                &mut write,
                &HandshakeReply::welcome(welcome_v3(&hello, PROTOCOL)),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write welcome");
            script(read, write).await;
        });
        let session = DispatchSession::from_stream(project, client, caller(), SessionMode::Normal)
            .await
            .expect("open v3 dispatch session");
        (dir, session, peer)
    }

    async fn recv_v3(read: &mut ServerRead) -> RequestFrame3 {
        let line = read
            .read_line(MAX_FRAME_BYTES)
            .await
            .expect("read request line")
            .expect("request frame present");
        RequestFrame3::decode(&line).expect("decode v3 request frame")
    }

    async fn expect_eof(read: &mut ServerRead, context: &str) {
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("wait for eof")
                .is_none(),
            "{context}: no further request frame may be written"
        );
    }

    async fn send<T: Serialize>(write: &mut ServerWrite, frame: &T) {
        write_frame(write, frame, MAX_FRAME_BYTES)
            .await
            .expect("write frame");
    }

    async fn send_raw(write: &mut ServerWrite, line: &str) {
        write
            .write_all(line.as_bytes())
            .await
            .expect("write raw line");
        write.write_all(b"\n").await.expect("write lf");
        write.flush().await.expect("flush raw line");
    }

    fn ok_applied<T: Serialize>(req_id: RequestId, value: &T, commit_seq: u64) -> OkFrame3 {
        OkFrame3::applied(
            req_id,
            serde_json::value::to_raw_value(value).expect("serialize ok body"),
            commit_seq,
        )
    }

    fn err_frame(req_id: RequestId, body: ErrorBody) -> ErrFrame3 {
        ErrFrame3 {
            id: req_id,
            err: body,
        }
    }

    fn part<T: Serialize>(req_id: RequestId, n: u64, kind: PartKind, data: &T) -> PartFrame {
        PartFrame {
            id: req_id,
            part: Part {
                n,
                kind,
                data: serde_json::value::to_raw_value(data).expect("serialize part data"),
            },
        }
    }

    fn unsolicited_push(seq: u64) -> EventFrame {
        EventFrame {
            ev: Event {
                subscription: 1,
                instance: id("fixture-s1d-instance"),
                seq,
                body: EventBody::Resync {
                    reason: ResyncReason::Lagged,
                },
            },
        }
    }

    fn started_event(task_id: &str, run_id: &str) -> OrchestratorEvent {
        OrchestratorEvent::AgentStarted {
            task_id: task_id.into(),
            agent_id: "agt_fixture".into(),
            run_id: run_id.into(),
        }
    }

    fn completed_event(run_id: &str, success: bool) -> OrchestratorEvent {
        OrchestratorEvent::AgentCompleted {
            agent_id: "agt_fixture".into(),
            run_id: run_id.into(),
            success,
        }
    }

    fn invented_task(task_id: &str, status: TaskStatus) -> Task {
        Task {
            id: task_id.into(),
            title: "invented".into(),
            description: "invented".into(),
            status,
            priority: 2,
            assignee: None,
            depends_on: Vec::new(),
            labels: Vec::new(),
            created_at: "2026-01-01T00:00:00.000Z".into(),
            updated_at: "2026-01-01T00:00:00.000Z".into(),
            attempts: 1,
            max_attempts: 3,
            workspace_mode: None,
            workspace: None,
            proof: None,
            review_criteria: None,
            review_results: None,
            scope: None,
            feedback: None,
            goal_id: None,
            attachments: None,
        }
    }

    fn assert_unknown(error: &ClientError) {
        assert!(
            matches!(
                error,
                ClientError::Connection(NoDaemon::NoDaemon {
                    detail: NoDaemonDetail::RequestOutcomeUnknown,
                    ..
                })
            ),
            "expected RequestOutcomeUnknown, got {error:?}"
        );
        assert_eq!(error.exit_code(), 7);
    }

    async fn assert_session_poisoned(session: &mut DispatchSession) {
        assert!(session.is_poisoned(), "session must be marked poisoned");
        let err = session
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::Off,
            })
            .await
            .expect_err("poisoned session must fail dispatch_set");
        assert_unknown(&err);
        let err = session
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .err()
            .expect("poisoned session must fail dispatch_tick");
        assert_unknown(&err);
    }

    fn assert_unkeyed_plain_frame(frame: &RequestFrame3, expected_name: &str) {
        assert_eq!(frame.req.name(), expected_name);
        assert_eq!(frame.key, None, "{expected_name} must not carry a key");
        assert_eq!(
            frame.expected_revision, None,
            "{expected_name} must not carry expected_revision"
        );
        assert_eq!(frame.page, None, "{expected_name} must not carry page args");
    }

    // ── 1. Static classification & #1668 protocol invariants ───────────────────

    #[test]
    fn static_classification_matches_catalogue_and_ordinary_exclusions() {
        assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
        assert_eq!(PROTOCOL, 3);
        let dispatch_ops = [
            ("dispatch.set", OpClass::Control),
            ("dispatch.tick", OpClass::Control),
            ("dispatch.run_task", OpClass::Control),
            ("dispatch.run_all", OpClass::Control),
            ("dispatch.until_terminal", OpClass::Control),
            ("logs.follow", OpClass::Read),
            ("request.cancel", OpClass::Control),
        ];
        assert_eq!(dispatch_ops.len(), 7);
        let dispatch_set: BTreeSet<&str> = dispatch_ops.iter().map(|(op, _)| *op).collect();
        assert_eq!(dispatch_set.len(), dispatch_ops.len(), "no duplicate ops");

        let ordinary_d: BTreeSet<&str> = EXCLUDED_OPS
            .iter()
            .filter(|(_, reason)| {
                matches!(
                    reason,
                    ExclusionReason::DispatchOrEvents | ExclusionReason::CancelControl
                )
            })
            .map(|(op, _)| *op)
            .collect();
        assert_eq!(
            dispatch_set, ordinary_d,
            "slice D must partition the exact DispatchOrEvents + CancelControl exclusions"
        );

        for (op, expected_class) in dispatch_ops {
            let (_, class) = CATALOGUE
                .iter()
                .find(|(name, _)| *name == op)
                .expect("slice-D op exists in CATALOGUE");
            assert_eq!(*class, expected_class, "{op}");
            assert_eq!(
                key_rule(op, *class),
                KeyRule::Ignored,
                "{op} never takes a request key"
            );
            assert!(!may_resend(op, *class), "{op} is never auto-resent");
            assert!(
                !accepts_expected_revision(op),
                "{op} does not accept expected_revision"
            );
            assert!(sorts_of(op).is_none(), "{op} is not a paged list");
        }
    }

    // ── 2. dispatch.set: wire shape, strict decode, refusal certainty, timeout ─

    #[tokio::test]
    async fn dispatch_set_sends_unkeyed_control_decodes_strictly_and_preserves_refusal_certainty() {
        let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
            // 1: dispatch ON -> valid DispatchState
            let req1 = recv_v3(&mut read).await;
            assert_eq!(req1.id.0.get(), 1);
            assert_unkeyed_plain_frame(&req1, "dispatch.set");
            assert!(matches!(
                req1.req,
                Request::DispatchSet(args::DispatchSetArgs {
                    dispatch: args::DispatchSwitch::On
                })
            ));
            send(
                &mut write,
                &ok_applied(
                    req1.id,
                    &DispatchState {
                        dispatch_on: true,
                        batch_active: false,
                    },
                    11,
                ),
            )
            .await;

            // 2: #1668 unavailable refusal -> NotExecuted, lane stays usable
            let req2 = recv_v3(&mut read).await;
            assert_eq!(req2.id.0.get(), 2);
            assert_unkeyed_plain_frame(&req2, "dispatch.set");
            send(
                &mut write,
                &err_frame(
                    req2.id,
                    ErrorBody::new(
                        ErrorCode::General,
                        "dispatch.set is not available: this daemon cannot switch dispatch",
                        Execution::NotExecuted,
                    ),
                ),
            )
            .await;

            // 3: refusal with Execution::Unknown -> preserved verbatim, lane retires
            let req3 = recv_v3(&mut read).await;
            assert_eq!(req3.id.0.get(), 3);
            let mut unknown_body = ErrorBody::new(
                ErrorCode::Conflict,
                "dispatch persistence status unknown",
                Execution::Unknown,
            );
            unknown_body.hint =
                Some(BoundedString::new("inspect daemon status").expect("hint fits"));
            send(&mut write, &err_frame(req3.id, unknown_body)).await;

            expect_eof(&mut read, "the retired control lane sends no follow-up").await;
        })
        .await;

        let follow_up = |mut read: ServerRead, mut write: ServerWrite| async move {
            let req4 = recv_v3(&mut read).await;
            assert_eq!(req4.id.0.get(), 1);
            assert_unkeyed_plain_frame(&req4, "dispatch.set");
            send(
                &mut write,
                &ok_applied(
                    req4.id,
                    &DispatchState {
                        dispatch_on: false,
                        batch_active: true,
                    },
                    14,
                ),
            )
            .await;
        };

        assert_eq!(session.welcome().protocol, PROTOCOL);
        assert_eq!(session.last_commit_seq(), None);
        assert!(!session.is_poisoned());

        let state = session
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::On,
            })
            .await
            .expect("valid dispatch.set");
        assert_eq!(
            state,
            DispatchState {
                dispatch_on: true,
                batch_active: false,
            }
        );
        assert_eq!(session.last_commit_seq(), Some(11));

        let err = session
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::Off,
            })
            .await
            .expect_err("unavailable refusal");
        match &err {
            ClientError::Remote(body) => {
                assert_eq!(body.code, ErrorCode::General);
                assert_eq!(body.execution, Execution::NotExecuted);
                assert!(body.message.contains("cannot switch dispatch"));
            }
            other => panic!("expected Remote refusal, got {other:?}"),
        }
        assert!(!session.is_poisoned());

        let err = session
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::Off,
            })
            .await
            .expect_err("unknown certainty refusal");
        match &err {
            ClientError::Remote(body) => {
                assert_eq!(body.code, ErrorCode::Conflict);
                assert_eq!(body.execution, Execution::Unknown);
                assert_eq!(
                    body.hint.as_ref().map(BoundedString::as_str),
                    Some("inspect daemon status")
                );
            }
            other => panic!("expected Remote refusal, got {other:?}"),
        }
        assert_session_poisoned(&mut session).await;
        drop(session);
        peer.await.expect("retired control peer sees EOF");
        let (_fresh_dir, mut session, peer) = open_session(follow_up).await;
        let state = session
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::Off,
            })
            .await
            .expect("fresh session accepts the independent follow-up");
        assert_eq!(
            state,
            DispatchState {
                dispatch_on: false,
                batch_active: true,
            }
        );
        assert_eq!(session.last_commit_seq(), Some(14));
        peer.await.expect("peer finishes cleanly");
    }

    #[tokio::test]
    async fn dispatch_set_rejects_malformed_replayed_or_streamed_replies_and_poisons_session() {
        let cases: &[(&str, &[&str])] = &[
            (
                "positional array",
                &[r#"{"id":1,"ok":[true,false],"commit_seq":5}"#],
            ),
            (
                "unknown field",
                &[
                    r#"{"id":1,"ok":{"dispatch_on":true,"batch_active":false,"extra":1},"commit_seq":5}"#,
                ],
            ),
            (
                "duplicate key",
                &[
                    r#"{"id":1,"ok":{"dispatch_on":true,"dispatch_on":false,"batch_active":false},"commit_seq":5}"#,
                ],
            ),
            (
                "replayed flag on control",
                &[
                    r#"{"id":1,"ok":{"dispatch_on":true,"batch_active":false},"commit_seq":5,"replayed":true}"#,
                ],
            ),
            (
                "truncated replay on control",
                &[r#"{"id":1,"ok":null,"commit_seq":5,"replayed":true,"result_truncated":true}"#],
            ),
            (
                "orphaned streamed summary",
                &[
                    r#"{"id":1,"ok":{"streamed":true,"encoding":"json_utf8","bytes":2,"sha256":"0000000000000000000000000000000000000000000000000000000000000000"},"commit_seq":5}"#,
                ],
            ),
            (
                "unexpected event part before ok",
                &[
                    r#"{"id":1,"part":{"n":0,"kind":"event","data":{"type":"agent:started","agentId":"agt_1","taskId":"tsk_1","runId":"run_1"}}}"#,
                    r#"{"id":1,"ok":{"dispatch_on":true,"batch_active":false},"commit_seq":5}"#,
                ],
            ),
        ];

        for &(label, raw_lines) in cases {
            let lines: Vec<String> = raw_lines.iter().map(|s| (*s).to_owned()).collect();
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                for line in lines {
                    if write.write_all(line.as_bytes()).await.is_err() {
                        return;
                    }
                    if write.write_all(b"\n").await.is_err() {
                        return;
                    }
                }
                let _ = write.flush().await;
                expect_eof(&mut read, label).await;
            })
            .await;

            let err = session
                .dispatch_set(args::DispatchSetArgs {
                    dispatch: args::DispatchSwitch::On,
                })
                .await
                .expect_err(label);
            assert_unknown(&err);
            assert_eq!(session.last_commit_seq(), None, "{label}");
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9g: non-null or replayed cancel ack -> protocol violation, poisons session
        for (label, bad_ack) in [
            ("non-null cancel ack", r#"{"id":2,"ok":{},"commit_seq":46}"#),
            (
                "replayed cancel ack",
                r#"{"id":2,"ok":null,"commit_seq":46,"replayed":true}"#,
            ),
        ] {
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                let _cancel = recv_v3(&mut read).await;
                send_raw(&mut write, bad_ack).await;
                expect_eof(&mut read, label).await;
            })
            .await;

            let err = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect(label)
                .cancel()
                .await
                .expect_err(label);
            assert_eq!(err.exit_code(), 7, "{label}");
            match err {
                CancelError::Client { error, original } => {
                    assert_unknown(&error);
                    assert!(original.is_unknown());
                }
                other => panic!("{label}: expected Client error, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dispatch_set_timeout_poisons_session_at_stop_completion_deadline() {
        let (_dir, mut session, peer) = open_session(|mut read, _write| async move {
            let req = recv_v3(&mut read).await;
            assert_unkeyed_plain_frame(&req, "dispatch.set");
            expect_eof(&mut read, "stalled dispatch.set").await;
        })
        .await;

        let started = tokio::time::Instant::now();
        let err = session
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::On,
            })
            .await
            .expect_err("stalled dispatch.set must time out");
        assert_unknown(&err);
        assert!(
            started.elapsed() >= handshake::STOP_COMPLETION_TIMEOUT,
            "timeout must reach STOP_COMPLETION_TIMEOUT"
        );
        assert_eq!(session.last_commit_seq(), None);
        assert_session_poisoned(&mut session).await;
        drop(session);
        peer.await.expect("peer finishes cleanly");
    }

    // ── 3. All streaming ops: ordering, gaps, pushes, typed termination ────────

    #[tokio::test]
    async fn all_streaming_operations_order_events_allow_gaps_and_decode_terminal_results() {
        let task_ok = invented_task("tsk_1", TaskStatus::Done);
        let task_fail = invented_task("tsk_2", TaskStatus::Failed);
        let task_ok_peer = task_ok.clone();
        let task_fail_peer = task_fail.clone();

        let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
            // 1: dispatch.tick with n=0, unsolicited push, n=2 (dropped oversized n=1), Log n=3
            let req1 = recv_v3(&mut read).await;
            assert_eq!(req1.id.0.get(), 1);
            assert_unkeyed_plain_frame(&req1, "dispatch.tick");
            send(
                &mut write,
                &part(
                    req1.id,
                    0,
                    PartKind::Event,
                    &started_event("tsk_1", "run_1"),
                ),
            )
            .await;
            send(&mut write, &unsolicited_push(1)).await;
            send(
                &mut write,
                &part(req1.id, 2, PartKind::Event, &completed_event("run_1", true)),
            )
            .await;
            send(&mut write, &part(req1.id, 3, PartKind::Log, &"ignored")).await;
            send(
                &mut write,
                &ok_applied(
                    req1.id,
                    &TickResult {
                        launched: vec!["tsk_1".into()],
                    },
                    21,
                ),
            )
            .await;

            // 2: dispatch.run_task
            let req2 = recv_v3(&mut read).await;
            assert_eq!(req2.id.0.get(), 2);
            assert_unkeyed_plain_frame(&req2, "dispatch.run_task");
            assert!(matches!(
                &req2.req,
                Request::DispatchRunTask(a) if a.task_id.as_str() == "tsk_1"
            ));
            send(
                &mut write,
                &part(
                    req2.id,
                    0,
                    PartKind::Event,
                    &started_event("tsk_1", "run_2"),
                ),
            )
            .await;
            send(
                &mut write,
                &ok_applied(
                    req2.id,
                    &RunOutcome {
                        tasks: vec![task_ok_peer.clone()],
                        exit_code: 0,
                    },
                    22,
                ),
            )
            .await;

            // 3: dispatch.run_all
            let req3 = recv_v3(&mut read).await;
            assert_eq!(req3.id.0.get(), 3);
            assert_unkeyed_plain_frame(&req3, "dispatch.run_all");
            send(
                &mut write,
                &ok_applied(
                    req3.id,
                    &RunOutcome {
                        tasks: vec![task_ok_peer, task_fail_peer],
                        exit_code: 1,
                    },
                    23,
                ),
            )
            .await;

            // 4-6: dispatch.until_terminal across all three BatchResult variants
            for (expected_id, variant, seq) in [
                (4u64, BatchResult::AllDone, 24u64),
                (5u64, BatchResult::HasFailed, 25u64),
                (6u64, BatchResult::Interrupted, 26u64),
            ] {
                let req = recv_v3(&mut read).await;
                assert_eq!(req.id.0.get(), expected_id);
                assert_unkeyed_plain_frame(&req, "dispatch.until_terminal");
                send(&mut write, &ok_applied(req.id, &variant, seq)).await;
            }

            // 7: logs.follow with filters, events starting at n=4 (gap before first), ok: null
            let req7 = recv_v3(&mut read).await;
            assert_eq!(req7.id.0.get(), 7);
            assert_unkeyed_plain_frame(&req7, "logs.follow");
            assert!(matches!(
                &req7.req,
                Request::LogsFollow(a)
                    if a.run_id.as_ref().map(|x| x.as_str()) == Some("run_7")
                        && a.task_id.as_ref().map(|x| x.as_str()) == Some("tsk_7")
                        && a.agent_id.as_ref().map(|x| x.as_str()) == Some("agt_7")
            ));
            send(
                &mut write,
                &part(
                    req7.id,
                    4,
                    PartKind::Event,
                    &started_event("tsk_7", "run_7"),
                ),
            )
            .await;
            send(
                &mut write,
                &part(req7.id, 9, PartKind::Event, &completed_event("run_7", true)),
            )
            .await;
            send(&mut write, &ok_applied(req7.id, &Value::Null, 27)).await;

            // 8-11: dynamic start_request across all four StreamResult variants
            let req8 = recv_v3(&mut read).await;
            assert_eq!(req8.id.0.get(), 8);
            assert_unkeyed_plain_frame(&req8, "dispatch.tick");
            send(
                &mut write,
                &ok_applied(
                    req8.id,
                    &TickResult {
                        launched: Vec::new(),
                    },
                    28,
                ),
            )
            .await;

            let req9 = recv_v3(&mut read).await;
            assert_eq!(req9.id.0.get(), 9);
            assert_unkeyed_plain_frame(&req9, "dispatch.run_all");
            send(
                &mut write,
                &ok_applied(
                    req9.id,
                    &RunOutcome {
                        tasks: Vec::new(),
                        exit_code: 0,
                    },
                    29,
                ),
            )
            .await;

            let req10 = recv_v3(&mut read).await;
            assert_eq!(req10.id.0.get(), 10);
            assert_unkeyed_plain_frame(&req10, "dispatch.until_terminal");
            send(&mut write, &ok_applied(req10.id, &BatchResult::AllDone, 30)).await;

            let req11 = recv_v3(&mut read).await;
            assert_eq!(req11.id.0.get(), 11);
            assert_unkeyed_plain_frame(&req11, "logs.follow");
            send(&mut write, &ok_applied(req11.id, &Value::Null, 31)).await;
        })
        .await;

        // 1: dispatch.tick via Call::next
        let mut tick_call = session
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("begin dispatch.tick");
        assert_eq!(tick_call.call.id().0.get(), 1);
        let mut seen = Vec::new();
        let tick_res = loop {
            match tick_call.next().await.expect("next tick progress") {
                Progress::Event(ev) => seen.push(*ev),
                Progress::Done(res) => break res,
            }
        };
        assert_eq!(
            seen,
            vec![
                started_event("tsk_1", "run_1"),
                completed_event("run_1", true),
            ]
        );
        assert_eq!(
            tick_res,
            TickResult {
                launched: vec!["tsk_1".into()],
            }
        );
        // Calling next() after Done returns InvalidArguments without poisoning.
        let after_done = tick_call
            .next()
            .await
            .expect_err("next after Done must fail");
        assert_eq!(after_done.exit_code(), 2);
        drop(tick_call);
        assert_eq!(session.last_commit_seq(), Some(21));
        assert!(!session.is_poisoned());

        // 2: dispatch.run_task via finish()
        let run_task_res = session
            .dispatch_run_task(args::DispatchRunTaskArgs {
                task_id: id("tsk_1"),
            })
            .await
            .expect("begin dispatch.run_task")
            .finish()
            .await
            .expect("finish dispatch.run_task");
        assert_eq!(
            run_task_res,
            RunOutcome {
                tasks: vec![task_ok.clone()],
                exit_code: 0,
            }
        );
        assert_eq!(session.last_commit_seq(), Some(22));

        // 3: dispatch.run_all
        let run_all_res = session
            .dispatch_run_all()
            .await
            .expect("begin dispatch.run_all")
            .finish()
            .await
            .expect("finish dispatch.run_all");
        assert_eq!(
            run_all_res,
            RunOutcome {
                tasks: vec![task_ok, task_fail],
                exit_code: 1,
            }
        );
        assert_eq!(session.last_commit_seq(), Some(23));

        // 4-6: dispatch.until_terminal
        for (expected, seq) in [
            (BatchResult::AllDone, 24u64),
            (BatchResult::HasFailed, 25u64),
            (BatchResult::Interrupted, 26u64),
        ] {
            let batch = session
                .dispatch_until_terminal()
                .await
                .expect("begin dispatch.until_terminal")
                .finish()
                .await
                .expect("finish dispatch.until_terminal");
            assert_eq!(batch, expected);
            assert_eq!(session.last_commit_seq(), Some(seq));
        }

        // 7: logs.follow
        let mut follow = session
            .follow_logs(args::LogsFollowArgs {
                run_id: Some(id("run_7")),
                task_id: Some(id("tsk_7")),
                agent_id: Some(id("agt_7")),
            })
            .await
            .expect("begin logs.follow");
        let mut log_events = Vec::new();
        while let Progress::Event(ev) = follow.next().await.expect("next follow event") {
            log_events.push(*ev);
        }
        assert_eq!(
            log_events,
            vec![
                started_event("tsk_7", "run_7"),
                completed_event("run_7", true),
            ]
        );
        drop(follow);
        assert_eq!(session.last_commit_seq(), Some(27));

        // 8-11: dynamic start_request across all four StreamResult variants
        let dynamic_tick = session
            .start_request(Request::DispatchTick(args::DispatchTickArgs {}))
            .await
            .expect("start_request dispatch.tick")
            .finish()
            .await
            .expect("finish dynamic tick");
        assert_eq!(
            dynamic_tick,
            StreamResult::Tick(TickResult {
                launched: Vec::new(),
            })
        );
        assert_eq!(session.last_commit_seq(), Some(28));

        let dynamic_run = session
            .start_request(Request::DispatchRunAll(args::DispatchRunAllArgs {}))
            .await
            .expect("start_request dispatch.run_all")
            .finish()
            .await
            .expect("finish dynamic run_all");
        assert_eq!(
            dynamic_run,
            StreamResult::Run(RunOutcome {
                tasks: Vec::new(),
                exit_code: 0,
            })
        );
        assert_eq!(session.last_commit_seq(), Some(29));

        let dynamic_batch = session
            .start_request(Request::DispatchUntilTerminal(
                args::DispatchUntilTerminalArgs {},
            ))
            .await
            .expect("start_request dispatch.until_terminal")
            .finish()
            .await
            .expect("finish dynamic until_terminal");
        assert_eq!(dynamic_batch, StreamResult::Batch(BatchResult::AllDone));
        assert_eq!(session.last_commit_seq(), Some(30));

        let dynamic_follow = session
            .start_request(Request::LogsFollow(args::LogsFollowArgs {
                run_id: None,
                task_id: None,
                agent_id: None,
            }))
            .await
            .expect("start_request logs.follow")
            .finish()
            .await
            .expect("finish dynamic follow");
        assert_eq!(dynamic_follow, StreamResult::Follow);
        assert_eq!(session.last_commit_seq(), Some(31));
        peer.await.expect("peer finishes cleanly");
    }

    // ── 4. Ordering violations and ResultChunk rejection ───────────────────────

    #[tokio::test]
    async fn event_ordering_violations_and_result_chunks_poison_session() {
        let ev = serde_json::to_string(&started_event("tsk_1", "run_1")).expect("encode event");
        let chunk = STANDARD.encode(br#"{"launched":[]}"#);

        let cases: Vec<(&str, Request, Vec<String>)> = vec![
            (
                "duplicate part n on dispatch.tick",
                Request::DispatchTick(args::DispatchTickArgs {}),
                vec![
                    format!(r#"{{"id":1,"part":{{"n":1,"kind":"event","data":{ev}}}}}"#),
                    format!(r#"{{"id":1,"part":{{"n":1,"kind":"event","data":{ev}}}}}"#),
                ],
            ),
            (
                "backwards part n on logs.follow",
                Request::LogsFollow(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                }),
                vec![
                    format!(r#"{{"id":1,"part":{{"n":3,"kind":"event","data":{ev}}}}}"#),
                    format!(r#"{{"id":1,"part":{{"n":2,"kind":"event","data":{ev}}}}}"#),
                ],
            ),
            (
                "u64::MAX repeat on dispatch.run_all",
                Request::DispatchRunAll(args::DispatchRunAllArgs {}),
                vec![
                    format!(
                        r#"{{"id":1,"part":{{"n":{},"kind":"event","data":{ev}}}}}"#,
                        u64::MAX
                    ),
                    format!(
                        r#"{{"id":1,"part":{{"n":{},"kind":"event","data":{ev}}}}}"#,
                        u64::MAX
                    ),
                ],
            ),
            (
                "result_chunk rejected on dispatch.tick (#1668 terminal-frame-only)",
                Request::DispatchTick(args::DispatchTickArgs {}),
                vec![format!(
                    r#"{{"id":1,"part":{{"n":0,"kind":"result_chunk","data":"{chunk}"}}}}"#
                )],
            ),
            (
                "result_chunk rejected on logs.follow",
                Request::LogsFollow(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                }),
                vec![format!(
                    r#"{{"id":1,"part":{{"n":0,"kind":"result_chunk","data":"{chunk}"}}}}"#
                )],
            ),
            (
                "non-object event payload",
                Request::DispatchTick(args::DispatchTickArgs {}),
                vec![r#"{"id":1,"part":{"n":0,"kind":"event","data":"not-an-object"}}"#.into()],
            ),
            (
                "misaddressed ok id",
                Request::DispatchTick(args::DispatchTickArgs {}),
                vec![r#"{"id":99,"ok":{"launched":[]},"commit_seq":7}"#.into()],
            ),
            (
                "eof before terminal",
                Request::DispatchUntilTerminal(args::DispatchUntilTerminalArgs {}),
                vec![format!(
                    r#"{{"id":1,"part":{{"n":0,"kind":"event","data":{ev}}}}}"#
                )],
            ),
        ];

        for (label, req, script_lines) in cases {
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                for line in script_lines {
                    if write.write_all(line.as_bytes()).await.is_err() {
                        return;
                    }
                    if write.write_all(b"\n").await.is_err() {
                        return;
                    }
                }
                let _ = write.flush().await;
                let _ = write.shutdown().await;
                expect_eof(&mut read, label).await;
            })
            .await;

            let err = session
                .start_request(req)
                .await
                .expect(label)
                .finish()
                .await
                .expect_err(label);
            assert_unknown(&err);
            assert_eq!(session.last_commit_seq(), None, "{label}");
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9g: non-null or replayed cancel ack -> protocol violation, poisons session
        for (label, bad_ack) in [
            ("non-null cancel ack", r#"{"id":2,"ok":{},"commit_seq":46}"#),
            (
                "replayed cancel ack",
                r#"{"id":2,"ok":null,"commit_seq":46,"replayed":true}"#,
            ),
        ] {
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                let _cancel = recv_v3(&mut read).await;
                send_raw(&mut write, bad_ack).await;
                expect_eof(&mut read, label).await;
            })
            .await;

            let err = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect(label)
                .cancel()
                .await
                .expect_err(label);
            assert_eq!(err.exit_code(), 7, "{label}");
            match err {
                CancelError::Client { error, original } => {
                    assert_unknown(&error);
                    assert!(original.is_unknown());
                }
                other => panic!("{label}: expected Client error, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }
    }

    // ── 5. Strict terminal body decoding across every slice-D operation ────────

    #[tokio::test]
    async fn strict_terminal_decode_rejects_malformed_shapes_and_poisons_session() {
        let valid_task =
            serde_json::to_string(&invented_task("tsk_1", TaskStatus::Done)).expect("encode task");
        let dup_task =
            valid_task.replacen("\"id\":\"tsk_1\"", "\"id\":\"tsk_1\",\"id\":\"tsk_2\"", 1);

        let cases: Vec<(&str, Request, String)> = vec![
            (
                "dispatch.tick positional array",
                Request::DispatchTick(args::DispatchTickArgs {}),
                r#"{"id":1,"ok":[["tsk_1"]],"commit_seq":9}"#.into(),
            ),
            (
                "dispatch.tick unknown field",
                Request::DispatchTick(args::DispatchTickArgs {}),
                r#"{"id":1,"ok":{"launched":[],"extra":1},"commit_seq":9}"#.into(),
            ),
            (
                "dispatch.tick duplicate key",
                Request::DispatchTick(args::DispatchTickArgs {}),
                r#"{"id":1,"ok":{"launched":[],"launched":["tsk_1"]},"commit_seq":9}"#.into(),
            ),
            (
                "dispatch.tick replayed flag",
                Request::DispatchTick(args::DispatchTickArgs {}),
                r#"{"id":1,"ok":{"launched":[]},"commit_seq":9,"replayed":true}"#.into(),
            ),
            (
                "dispatch.run_task positional RunOutcome",
                Request::DispatchRunTask(args::DispatchRunTaskArgs {
                    task_id: id("tsk_1"),
                }),
                r#"{"id":1,"ok":[[],0],"commit_seq":9}"#.into(),
            ),
            (
                "dispatch.run_task positional Task element inside tasks",
                Request::DispatchRunTask(args::DispatchRunTaskArgs {
                    task_id: id("tsk_1"),
                }),
                r#"{"id":1,"ok":{"tasks":[["tsk_1","t","d","done",2,null,[],[],"2026-01-01T00:00:00.000Z","2026-01-01T00:00:00.000Z",1,3,null,null,null,null,null,null,null,null,null]],"exit_code":0},"commit_seq":9}"#.into(),
            ),
            (
                "dispatch.run_task duplicate key inside nested Task",
                Request::DispatchRunTask(args::DispatchRunTaskArgs {
                    task_id: id("tsk_1"),
                }),
                format!(r#"{{"id":1,"ok":{{"tasks":[{dup_task}],"exit_code":0}},"commit_seq":9}}"#),
            ),
            (
                "dispatch.run_all unknown field",
                Request::DispatchRunAll(args::DispatchRunAllArgs {}),
                r#"{"id":1,"ok":{"tasks":[],"exit_code":0,"extra":true},"commit_seq":9}"#.into(),
            ),
            (
                "dispatch.until_terminal object-form unit enum",
                Request::DispatchUntilTerminal(args::DispatchUntilTerminalArgs {}),
                r#"{"id":1,"ok":{"all_done":null},"commit_seq":9}"#.into(),
            ),
            (
                "dispatch.until_terminal unknown variant",
                Request::DispatchUntilTerminal(args::DispatchUntilTerminalArgs {}),
                r#"{"id":1,"ok":"finished","commit_seq":9}"#.into(),
            ),
            (
                "logs.follow non-null body",
                Request::LogsFollow(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                }),
                r#"{"id":1,"ok":{},"commit_seq":9}"#.into(),
            ),
            (
                "logs.follow replayed flag",
                Request::LogsFollow(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                }),
                r#"{"id":1,"ok":null,"commit_seq":9,"replayed":true}"#.into(),
            ),
        ];

        for (label, req, reply) in cases {
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                send_raw(&mut write, &reply).await;
                expect_eof(&mut read, label).await;
            })
            .await;

            let err = session
                .start_request(req)
                .await
                .expect(label)
                .finish()
                .await
                .expect_err(label);
            assert_unknown(&err);
            assert_eq!(session.last_commit_seq(), None, "{label}");
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9g: non-null or replayed cancel ack -> protocol violation, poisons session
        for (label, bad_ack) in [
            ("non-null cancel ack", r#"{"id":2,"ok":{},"commit_seq":46}"#),
            (
                "replayed cancel ack",
                r#"{"id":2,"ok":null,"commit_seq":46,"replayed":true}"#,
            ),
        ] {
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                let _cancel = recv_v3(&mut read).await;
                send_raw(&mut write, bad_ack).await;
                expect_eof(&mut read, label).await;
            })
            .await;

            let err = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect(label)
                .cancel()
                .await
                .expect_err(label);
            assert_eq!(err.exit_code(), 7, "{label}");
            match err {
                CancelError::Client { error, original } => {
                    assert_unknown(&error);
                    assert!(original.is_unknown());
                }
                other => panic!("{label}: expected Client error, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }
    }

    // ── 6. #1668 error certainty preservation ──────────────────────────────────

    #[tokio::test]
    async fn daemon_refusals_preserve_execution_certainty_and_retire_only_when_required() {
        let mut busy_batch = ErrorBody::new(
            ErrorCode::Conflict,
            "another serve --once batch is active",
            Execution::NotExecuted,
        );
        busy_batch.exit_code = 4;

        let cases: Vec<(Request, ErrorBody, i32)> = vec![
            (
                Request::DispatchUntilTerminal(args::DispatchUntilTerminalArgs {}),
                busy_batch,
                4,
            ),
            (
                Request::DispatchRunTask(args::DispatchRunTaskArgs {
                    task_id: id("tsk_1"),
                }),
                ErrorBody::new(
                    ErrorCode::Conflict,
                    "observation interrupted; runs continue in the daemon",
                    Execution::Completed,
                ),
                1,
            ),
            (
                Request::DispatchRunAll(args::DispatchRunAllArgs {}),
                ErrorBody::new(
                    ErrorCode::General,
                    "dispatch result unavailable within the local transport frame limits",
                    Execution::Unknown,
                ),
                1,
            ),
            (
                Request::DispatchTick(args::DispatchTickArgs {}),
                ErrorBody::new(
                    ErrorCode::General,
                    "dispatch result unavailable within the local transport frame limits",
                    Execution::NotExecuted,
                ),
                1,
            ),
            (
                Request::DispatchRunTask(args::DispatchRunTaskArgs {
                    task_id: id("tsk_1"),
                }),
                ErrorBody::new(
                    ErrorCode::General,
                    "the launch lost its answer",
                    Execution::Unknown,
                ),
                1,
            ),
            (
                Request::DispatchUntilTerminal(args::DispatchUntilTerminalArgs {}),
                ErrorBody::new(
                    ErrorCode::NotPermitted,
                    "not permitted",
                    Execution::NotExecuted,
                ),
                2,
            ),
            (
                Request::LogsFollow(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                }),
                ErrorBody::new(
                    ErrorCode::General,
                    "logs.follow is not available: joined log observation and disconnect are not composed",
                    Execution::NotExecuted,
                ),
                1,
            ),
        ];

        for (req, expected_body, expected_exit) in cases {
            let name = req.name();
            let body = expected_body.clone();
            let reusable = body.execution == Execution::NotExecuted;
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let request = recv_v3(&mut read).await;
                assert_unkeyed_plain_frame(&request, name);
                send(&mut write, &err_frame(request.id, body)).await;
                if reusable {
                    send_follow_up_tick(&mut read, &mut write, 2).await;
                } else {
                    expect_eof(&mut read, "the retired stream lane sends no follow-up").await;
                }
            })
            .await;

            let err = session
                .start_request(req)
                .await
                .expect(name)
                .finish()
                .await
                .expect_err(name);
            assert_eq!(err.exit_code(), expected_exit, "{name}");
            match err {
                ClientError::Remote(actual) => assert_eq!(actual, expected_body, "{name}"),
                other => panic!("{name}: expected Remote refusal, got {other:?}"),
            }
            if reusable {
                assert!(!session.is_poisoned(), "{name}");
                assert_follow_up_tick(&mut session).await;
            } else {
                assert_session_poisoned(&mut session).await;
            }
            drop(session);
            peer.await.expect("peer finishes cleanly");

            if !reusable {
                let (_fresh_dir, mut fresh, fresh_peer) =
                    open_session(|mut read, mut write| async move {
                        send_follow_up_tick(&mut read, &mut write, 1).await;
                    })
                    .await;
                assert_follow_up_tick(&mut fresh).await;
                fresh_peer.await.expect("fresh peer finishes cleanly");
            }
        }
    }

    async fn send_follow_up_tick(read: &mut ServerRead, write: &mut ServerWrite, id: u64) {
        let req = recv_v3(read).await;
        assert_eq!(req.id.0.get(), id);
        assert_unkeyed_plain_frame(&req, "dispatch.tick");
        send(
            write,
            &ok_applied(
                req.id,
                &TickResult {
                    launched: Vec::new(),
                },
                99,
            ),
        )
        .await;
    }

    async fn assert_follow_up_tick(session: &mut DispatchSession) {
        let ok = session
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("follow-up tick")
            .finish()
            .await
            .expect("finish follow-up tick");
        assert_eq!(
            ok,
            TickResult {
                launched: Vec::new()
            }
        );
        assert_eq!(session.last_commit_seq(), Some(99));
    }

    // ── 7. Standalone request.cancel and wrong ops refused before wire write ───

    #[tokio::test]
    async fn standalone_request_cancel_and_wrong_ops_refused_without_consuming_id_or_poisoning() {
        let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
            let req = recv_v3(&mut read).await;
            assert_eq!(
                req.id.0.get(),
                1,
                "refused standalone requests must not consume request id 1"
            );
            assert_unkeyed_plain_frame(&req, "dispatch.tick");
            send(
                &mut write,
                &ok_applied(
                    req.id,
                    &TickResult {
                        launched: Vec::new(),
                    },
                    3,
                ),
            )
            .await;
        })
        .await;

        for bad in [
            Request::RequestCancel(args::RequestCancelArgs {
                id: RequestId(NonZeroU64::MIN),
            }),
            Request::DispatchSet(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::On,
            }),
            Request::TaskGet(args::TaskGetArgs { id: id("tsk_1") }),
        ] {
            let err = session
                .start_request(bad)
                .await
                .err()
                .expect("disallowed request must be refused");
            assert!(matches!(err, ClientError::InvalidArguments(_)), "{err:?}");
            assert_eq!(err.exit_code(), 2);
            assert!(!session.is_poisoned());
        }

        let call = session
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("healthy session still gets id 1");
        assert_eq!(call.call.id().0.get(), 1);
        let res = call.finish().await.expect("finish tick");
        assert_eq!(
            res,
            TickResult {
                launched: Vec::new(),
            }
        );
        peer.await.expect("peer finishes cleanly");
    }

    // ── 8. Call::cancel: both terminal orders, in-flight events, lane reuse ────

    #[tokio::test]
    async fn cancel_handles_both_orders_discards_inflight_events_and_retires_completed_session() {
        let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
            // Order A: cancel ack FIRST, then in-flight event, then original Ok (BatchResult::Interrupted)
            let req1 = recv_v3(&mut read).await;
            assert_eq!(req1.id.0.get(), 1);
            assert_unkeyed_plain_frame(&req1, "dispatch.until_terminal");
            let cancel1 = recv_v3(&mut read).await;
            assert_eq!(cancel1.id.0.get(), 2);
            assert_unkeyed_plain_frame(&cancel1, "request.cancel");
            assert!(matches!(
                cancel1.req,
                Request::RequestCancel(args::RequestCancelArgs { id }) if id == req1.id
            ));
            send(&mut write, &ok_applied(cancel1.id, &Value::Null, 30)).await;
            send(
                &mut write,
                &part(
                    req1.id,
                    0,
                    PartKind::Event,
                    &started_event("tsk_1", "run_1"),
                ),
            )
            .await;
            send(
                &mut write,
                &ok_applied(req1.id, &BatchResult::Interrupted, 31),
            )
            .await;

            // Order B: original Err (Execution::Completed) FIRST, then cancel ack SECOND
            let req2 = recv_v3(&mut read).await;
            assert_eq!(req2.id.0.get(), 3);
            assert_unkeyed_plain_frame(&req2, "dispatch.run_task");
            let cancel2 = recv_v3(&mut read).await;
            assert_eq!(cancel2.id.0.get(), 4);
            assert_unkeyed_plain_frame(&cancel2, "request.cancel");
            assert!(matches!(
                cancel2.req,
                Request::RequestCancel(args::RequestCancelArgs { id }) if id == req2.id
            ));
            send(
                &mut write,
                &err_frame(
                    req2.id,
                    ErrorBody::new(
                        ErrorCode::Conflict,
                        "observation interrupted; runs continue in the daemon",
                        Execution::Completed,
                    ),
                ),
            )
            .await;
            send(&mut write, &ok_applied(cancel2.id, &Value::Null, 32)).await;

            expect_eof(&mut read, "the completed original retires its stream").await;
        })
        .await;

        let follow_up = |mut read: ServerRead, mut write: ServerWrite| async move {
            // Order C: logs.follow cleanly cancelled -> Ok(()) on the fresh lane
            let req3 = recv_v3(&mut read).await;
            assert_eq!(req3.id.0.get(), 1);
            assert_unkeyed_plain_frame(&req3, "logs.follow");
            let cancel3 = recv_v3(&mut read).await;
            assert_eq!(cancel3.id.0.get(), 2);
            assert_unkeyed_plain_frame(&cancel3, "request.cancel");
            send(&mut write, &ok_applied(cancel3.id, &Value::Null, 33)).await;
            send(&mut write, &ok_applied(req3.id, &Value::Null, 34)).await;

            // Follow-up request proves session is still free and usable.
            let req4 = recv_v3(&mut read).await;
            assert_eq!(req4.id.0.get(), 3);
            send(
                &mut write,
                &ok_applied(
                    req4.id,
                    &TickResult {
                        launched: vec!["tsk_after".into()],
                    },
                    35,
                ),
            )
            .await;
        };

        // Order A
        let batch = session
            .dispatch_until_terminal()
            .await
            .expect("begin until_terminal")
            .observe(std::future::ready(()), |_| {
                panic!("post-cancel event must be discarded")
            })
            .await
            .expect("clean cancel returns Interrupted");
        assert_eq!(batch, BatchResult::Interrupted);
        assert_eq!(session.last_commit_seq(), Some(31));
        assert!(!session.is_poisoned());

        // Order B
        let err = session
            .dispatch_run_task(args::DispatchRunTaskArgs {
                task_id: id("tsk_1"),
            })
            .await
            .expect("begin run_task")
            .cancel()
            .await
            .expect_err("original interrupted refusal");
        assert_eq!(err.exit_code(), 1);
        match err {
            CancelError::OriginalRemote(body) => {
                assert_eq!(body.code, ErrorCode::Conflict);
                assert_eq!(body.execution, Execution::Completed);
                assert!(body.message.contains("observation interrupted"));
            }
            other => panic!("expected OriginalRemote, got {other:?}"),
        }
        assert_session_poisoned(&mut session).await;
        drop(session);
        peer.await.expect("retired observation peer sees EOF");

        let (_fresh_dir, mut session, peer) = open_session(follow_up).await;
        // Order C: logs.follow
        let () = session
            .follow_logs(args::LogsFollowArgs {
                run_id: None,
                task_id: None,
                agent_id: None,
            })
            .await
            .expect("begin logs.follow")
            .cancel()
            .await
            .expect("clean cancel of logs.follow");
        assert_eq!(session.last_commit_seq(), Some(34));
        assert!(!session.is_poisoned());

        // Follow-up + cancel on already-finished call leaves lane healthy
        let mut call = session
            .dispatch_tick(args::DispatchTickArgs {})
            .await
            .expect("begin follow-up tick");
        let Progress::Done(res) = call.next().await.expect("done") else {
            panic!("expected Done");
        };
        assert_eq!(
            res,
            TickResult {
                launched: vec!["tsk_after".into()],
            }
        );
        let finished_cancel = call
            .cancel()
            .await
            .expect_err("cancel on finished call must fail");
        assert_eq!(finished_cancel.exit_code(), 2);
        assert!(!session.is_poisoned());
        peer.await.expect("peer finishes cleanly");
    }

    // ── 9. Cancel refusal, malformed original, and protocol violations ─────────

    #[tokio::test]
    async fn cancel_failures_preserve_certainty_typed_original_and_poison_session() {
        // 9a: cancel refused before original terminal -> OriginalOutcome::Unknown, exit 7
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                let cancel = recv_v3(&mut read).await;
                send(
                    &mut write,
                    &err_frame(
                        cancel.id,
                        ErrorBody::new(
                            ErrorCode::NotPermitted,
                            "cancel denied",
                            Execution::NotExecuted,
                        ),
                    ),
                )
                .await;
                expect_eof(&mut read, "refused cancel before original").await;
            })
            .await;

            let err = session
                .dispatch_run_task(args::DispatchRunTaskArgs {
                    task_id: id("tsk_1"),
                })
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("cancel refused");
            assert_eq!(err.exit_code(), 7);
            assert!(err.render(false).contains("cancel denied"));
            match &err {
                CancelError::CancelRefused { refusal, original } => {
                    assert_eq!(refusal.execution, Execution::NotExecuted);
                    assert!(original.is_unknown());
                }
                other => panic!("expected CancelRefused, got {other:?}"),
            }
            // The original certainty stays unknown even though the cancel
            // refusal itself was NotExecuted.
            assert!(err.render(false).contains("original outcome unknown"));
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9b: cancel refused AFTER valid original Ok -> OriginalOutcome::Ok(typed), exit 7
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let req = recv_v3(&mut read).await;
                let cancel = recv_v3(&mut read).await;
                send(
                    &mut write,
                    &ok_applied(
                        req.id,
                        &TickResult {
                            launched: vec!["tsk_9".into()],
                        },
                        41,
                    ),
                )
                .await;
                send(
                    &mut write,
                    &err_frame(
                        cancel.id,
                        ErrorBody::new(ErrorCode::General, "cancel failed", Execution::NotExecuted),
                    ),
                )
                .await;
                expect_eof(&mut read, "refused cancel after valid ok").await;
            })
            .await;

            let err = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("cancel refused");
            assert_eq!(err.exit_code(), 7);
            match err {
                CancelError::CancelRefused {
                    original: OriginalOutcome::Ok(tick),
                    ..
                } => assert_eq!(
                    tick,
                    TickResult {
                        launched: vec!["tsk_9".into()],
                    }
                ),
                other => panic!("expected CancelRefused with typed Ok, got {other:?}"),
            }
            assert_eq!(session.last_commit_seq(), Some(41));
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9c: cancel refused AFTER valid original Err(Completed) -> OriginalOutcome::Remote, exit 7
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let req = recv_v3(&mut read).await;
                let cancel = recv_v3(&mut read).await;
                send(
                    &mut write,
                    &err_frame(
                        req.id,
                        ErrorBody::new(
                            ErrorCode::Conflict,
                            "observation interrupted; runs continue in the daemon",
                            Execution::Completed,
                        ),
                    ),
                )
                .await;
                send(
                    &mut write,
                    &err_frame(
                        cancel.id,
                        ErrorBody::new(ErrorCode::General, "cancel failed", Execution::NotExecuted),
                    ),
                )
                .await;
                expect_eof(&mut read, "refused cancel after original err").await;
            })
            .await;

            let err = session
                .dispatch_run_all()
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("cancel refused");
            assert_eq!(err.exit_code(), 7);
            match err {
                CancelError::CancelRefused {
                    original: OriginalOutcome::Remote(body),
                    ..
                } => assert_eq!(body.execution, Execution::Completed),
                other => panic!("expected CancelRefused with Remote, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9d: cancel refused AFTER MALFORMED original Ok -> downgraded to Unknown, commit_seq unchanged
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                let cancel = recv_v3(&mut read).await;
                send_raw(
                    &mut write,
                    r#"{"id":1,"ok":{"launched":[],"extra":1},"commit_seq":42}"#,
                )
                .await;
                send(
                    &mut write,
                    &err_frame(
                        cancel.id,
                        ErrorBody::new(ErrorCode::General, "cancel failed", Execution::NotExecuted),
                    ),
                )
                .await;
                expect_eof(&mut read, "refused cancel after malformed ok").await;
            })
            .await;

            let err = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("cancel refused");
            assert_eq!(err.exit_code(), 7);
            match err {
                CancelError::CancelRefused { original, .. } => {
                    assert!(
                        original.is_unknown(),
                        "malformed original ok must downgrade to Unknown"
                    );
                }
                other => panic!("expected CancelRefused with Unknown, got {other:?}"),
            }
            assert_eq!(session.last_commit_seq(), None);
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9e: clean cancel ack + MALFORMED original Ok -> CancelError::Client(exit 7), session poisoned
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                let cancel = recv_v3(&mut read).await;
                send(&mut write, &ok_applied(cancel.id, &Value::Null, 43)).await;
                send_raw(
                    &mut write,
                    r#"{"id":1,"ok":{"interrupted":null},"commit_seq":44}"#,
                )
                .await;
                expect_eof(&mut read, "clean cancel with malformed original").await;
            })
            .await;

            let err = session
                .dispatch_until_terminal()
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("malformed original during cancel");
            assert_eq!(err.exit_code(), 7);
            match err {
                CancelError::Client { error, original } => {
                    assert_unknown(&error);
                    assert!(original.is_unknown());
                }
                other => panic!("expected Client error, got {other:?}"),
            }
            assert_eq!(session.last_commit_seq(), None);
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9f: late Part after original terminal during cancel -> protocol violation, retains valid Ok
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let req = recv_v3(&mut read).await;
                let _cancel = recv_v3(&mut read).await;
                send(&mut write, &ok_applied(req.id, &BatchResult::AllDone, 45)).await;
                send(
                    &mut write,
                    &part(req.id, 0, PartKind::Event, &started_event("tsk_1", "run_1")),
                )
                .await;
                expect_eof(&mut read, "late part during cancel").await;
            })
            .await;

            let err = session
                .dispatch_until_terminal()
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("late part must fail cancel");
            assert_eq!(err.exit_code(), 7);
            match err {
                CancelError::Client {
                    error,
                    original: OriginalOutcome::Ok(BatchResult::AllDone),
                } => assert_unknown(&error),
                other => panic!("expected Client error with retained AllDone, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 9g: non-null or replayed cancel ack -> protocol violation, poisons session
        for (label, bad_ack) in [
            ("non-null cancel ack", r#"{"id":2,"ok":{},"commit_seq":46}"#),
            (
                "replayed cancel ack",
                r#"{"id":2,"ok":null,"commit_seq":46,"replayed":true}"#,
            ),
        ] {
            let (_dir, mut session, peer) = open_session(move |mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                let _cancel = recv_v3(&mut read).await;
                send_raw(&mut write, bad_ack).await;
                expect_eof(&mut read, label).await;
            })
            .await;

            let err = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect(label)
                .cancel()
                .await
                .expect_err(label);
            assert_eq!(err.exit_code(), 7, "{label}");
            match err {
                CancelError::Client { error, original } => {
                    assert_unknown(&error);
                    assert!(original.is_unknown());
                }
                other => panic!("{label}: expected Client error, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }
    }

    // ── 10. Cancel timeout ─────────────────────────────────────────────────────

    #[tokio::test(start_paused = true)]
    async fn cancel_timeout_poisons_session_and_retains_validated_original() {
        // Without original terminal
        {
            let (_dir, mut session, peer) = open_session(|mut read, _write| async move {
                let _req = recv_v3(&mut read).await;
                let _cancel = recv_v3(&mut read).await;
                expect_eof(&mut read, "cancel timeout without original").await;
            })
            .await;

            let started = tokio::time::Instant::now();
            let err = session
                .follow_logs(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                })
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("cancel must time out");
            assert!(started.elapsed() >= handshake::STOP_COMPLETION_TIMEOUT);
            match err {
                CancelError::Client { error, original } => {
                    assert!(matches!(*error, ClientError::Remote(body)
                        if body.execution == Execution::NotExecuted && body.exit_code == 7));
                    assert!(matches!(original, OriginalOutcome::NotExecuted));
                }
                other => panic!("expected Client timeout, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // With validated original Ok before timeout waiting for cancel ack
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let req = recv_v3(&mut read).await;
                let _cancel = recv_v3(&mut read).await;
                send(&mut write, &ok_applied(req.id, &BatchResult::HasFailed, 51)).await;
                expect_eof(&mut read, "cancel timeout after valid original").await;
            })
            .await;

            let err = session
                .dispatch_until_terminal()
                .await
                .expect("begin")
                .cancel()
                .await
                .expect_err("missing cancel ack must time out");
            match err {
                CancelError::Client {
                    error,
                    original: OriginalOutcome::Ok(BatchResult::HasFailed),
                } => assert_unknown(&error),
                other => panic!("expected Client timeout with HasFailed, got {other:?}"),
            }
            assert_eq!(session.last_commit_seq(), Some(51));
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }
    }

    // ── 11. Early drop & interrupted next() poll poison without writing cancel ─

    #[tokio::test]
    async fn early_drop_and_interrupted_next_poison_session_without_writing_cancel() {
        // 11a: dropping unfinished DispatchCall poisons session
        {
            let (_dir, mut session, peer) = open_session(|mut read, _write| async move {
                let _req = recv_v3(&mut read).await;
                expect_eof(&mut read, "early dropped call").await;
            })
            .await;

            let call = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect("begin");
            drop(call);
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }

        // 11b: dropping a pending next() future poisons call & session so retained
        // cancel() writes nothing on the wire.
        {
            let (_dir, mut session, peer) = open_session(|mut read, mut write| async move {
                let _req = recv_v3(&mut read).await;
                write
                    .write_all(b"{\"id\":1,\"ok\":")
                    .await
                    .expect("write partial frame");
                write.flush().await.expect("flush partial frame");
                expect_eof(&mut read, "interrupted next must not write cancel").await;
            })
            .await;

            let mut call = session
                .dispatch_tick(args::DispatchTickArgs {})
                .await
                .expect("begin");
            let timed_out = tokio::time::timeout(Duration::from_millis(25), call.next()).await;
            assert!(timed_out.is_err(), "outer timeout drops next() mid-poll");

            let next_err = call
                .next()
                .await
                .expect_err("retained next() after drop must fail");
            assert_unknown(&next_err);

            let cancel_err = call
                .cancel()
                .await
                .expect_err("retained cancel() after drop must not write");
            match cancel_err {
                CancelError::Client { error, original } => {
                    assert_unknown(&error);
                    assert!(original.is_unknown());
                }
                other => panic!("expected Client error, got {other:?}"),
            }
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes cleanly");
        }
    }

    // ── 12. BUSY_WAIT pre-submission retry & no protocol-2 fallback ────────────

    #[tokio::test(start_paused = true)]
    async fn connect_retries_only_busy_before_submission_and_never_falls_back() {
        // Retries Busy until third attempt succeeds
        {
            let (_dir, _) = invented_project();
            let attempts = Arc::new(AtomicUsize::new(0));
            let attempts_ref = Arc::clone(&attempts);
            let mut peer_handle: Option<JoinHandle<()>> = None;

            let mut session =
                DispatchSession::connect_with_transport(caller(), SessionMode::Normal, || {
                    let n = attempts_ref.fetch_add(1, Ordering::SeqCst);
                    let (dir, project) = invented_project();
                    let stream = if n < 2 {
                        None
                    } else {
                        let (client, server) = tokio::io::duplex(64 * 1024);
                        peer_handle = Some(tokio::spawn(async move {
                            let _keep = dir;
                            let (read, mut write) = tokio::io::split(server);
                            let mut read = FrameReader::new(BufReader::new(read));
                            let hello: HelloFrame = read
                                .read(MAX_HANDSHAKE_BYTES)
                                .await
                                .expect("read hello")
                                .expect("hello");
                            write_frame(
                                &mut write,
                                &HandshakeReply::welcome(welcome_v3(&hello, PROTOCOL)),
                                MAX_HANDSHAKE_BYTES,
                            )
                            .await
                            .expect("write welcome");
                            let req = recv_v3(&mut read).await;
                            send(
                                &mut write,
                                &ok_applied(
                                    req.id,
                                    &DispatchState {
                                        dispatch_on: false,
                                        batch_active: false,
                                    },
                                    1,
                                ),
                            )
                            .await;
                        }));
                        Some(client)
                    };
                    async move {
                        match stream {
                            Some(stream) => Ok((project, stream)),
                            None => Err(ClientError::Connection(NoDaemon::Busy {
                                project_root: "/invented".into(),
                                pid: Some(42),
                                sessions: 1,
                                cap: 1,
                            })),
                        }
                    }
                })
                .await
                .expect("connect succeeds on third attempt");

            assert_eq!(attempts.load(Ordering::SeqCst), 3);
            let state = session
                .dispatch_set(args::DispatchSetArgs {
                    dispatch: args::DispatchSwitch::Off,
                })
                .await
                .expect("call succeeds after busy connect");
            assert!(!state.dispatch_on);
            peer_handle
                .expect("peer spawned")
                .await
                .expect("peer finishes cleanly");
        }

        // Protocol-2 skew fails immediately on attempt 1 with zero retry and zero fallback
        {
            let attempts = Arc::new(AtomicUsize::new(0));
            let attempts_ref = Arc::clone(&attempts);
            let mut peer_handle: Option<JoinHandle<()>> = None;

            let err =
                DispatchSession::connect_with_transport(caller(), SessionMode::Normal, || {
                    attempts_ref.fetch_add(1, Ordering::SeqCst);
                    let (dir, project) = invented_project();
                    let (client, server) = tokio::io::duplex(64 * 1024);
                    peer_handle = Some(tokio::spawn(async move {
                        let _keep = dir;
                        let (read, mut write) = tokio::io::split(server);
                        let mut read = FrameReader::new(BufReader::new(read));
                        let hello: HelloFrame = read
                            .read(MAX_HANDSHAKE_BYTES)
                            .await
                            .expect("read hello")
                            .expect("hello");
                        assert_eq!(hello.hello.protocol, PROTOCOL);
                        write_frame(
                            &mut write,
                            &HandshakeReply::welcome(welcome_v3(
                                &hello,
                                orch_proto::LOCAL_PROTOCOL,
                            )),
                            MAX_HANDSHAKE_BYTES,
                        )
                        .await
                        .expect("write v2 welcome");
                        expect_eof(&mut read, "version skew must not send requests").await;
                    }));
                    async move { Ok((project, client)) }
                })
                .await
                .err()
                .expect("v2 welcome must fail as VersionSkew");

            assert_eq!(attempts.load(Ordering::SeqCst), 1, "no retry on non-busy");
            assert!(matches!(
                err,
                ClientError::Connection(NoDaemon::VersionSkew { .. })
            ));
            assert_eq!(err.exit_code(), 7);
            peer_handle
                .expect("peer spawned")
                .await
                .expect("peer finishes cleanly");
        }

        // Persistent Busy stops at BUSY_WAIT deadline and returns the last Busy error
        {
            let attempts = Arc::new(AtomicUsize::new(0));
            let attempts_ref = Arc::clone(&attempts);
            let started = tokio::time::Instant::now();
            let err =
                DispatchSession::connect_with_transport(caller(), SessionMode::Normal, || {
                    let n = attempts_ref.fetch_add(1, Ordering::SeqCst) + 1;
                    async move {
                        Err::<(Project, DuplexStream), ClientError>(ClientError::Connection(
                            NoDaemon::Busy {
                                project_root: "/invented".into(),
                                pid: Some(42),
                                sessions: n as u32,
                                cap: 1,
                            },
                        ))
                    }
                })
                .await
                .err()
                .expect("persistent busy must exhaust BUSY_WAIT");

            assert!(started.elapsed() >= BUSY_WAIT);
            let total = attempts.load(Ordering::SeqCst);
            assert!(total >= 2, "must retry Busy before deadline");
            assert!(matches!(
                err,
                ClientError::Connection(NoDaemon::Busy { sessions, .. }) if sessions == total as u32
            ));
            assert_eq!(err.exit_code(), 7);
        }
    }

    // ── 13. Compile-time Send proof ────────────────────────────────────────────

    #[allow(dead_code, reason = "compile-time Send proof only")]
    fn dispatch_futures_are_send(
        config: &ClientConfig,
        session: &mut DispatchSession,
        call: &mut DispatchCall<'_, TickResult>,
        owned_call: DispatchCall<'_, BatchResult>,
        cancel_call: DispatchCall<'_, RunOutcome>,
    ) {
        fn assert_send<T: Send>(_: T) {}
        assert_send(DispatchSession::connect(config));
        assert_send(session.dispatch_set(args::DispatchSetArgs {
            dispatch: args::DispatchSwitch::Off,
        }));
        assert_send(session.dispatch_tick(args::DispatchTickArgs {}));
        assert_send(session.dispatch_run_task(args::DispatchRunTaskArgs {
            task_id: id("tsk_1"),
        }));
        assert_send(session.dispatch_run_all());
        assert_send(session.dispatch_until_terminal());
        assert_send(session.follow_logs(args::LogsFollowArgs {
            run_id: None,
            task_id: None,
            agent_id: None,
        }));
        assert_send(session.start_request(Request::DispatchTick(args::DispatchTickArgs {})));
        assert_send(call.next());
        assert_send(owned_call.finish());
        assert_send(cancel_call.cancel());
    }

    // ── 14. D2 failed-session propagation & D3 closed Task decoding ────────────

    #[tokio::test]
    async fn from_session_preserves_failed_raw_session_state() {
        let (_dir, project) = invented_project();
        let (client, server) = tokio::io::duplex(64 * 1024);
        let peer = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(server);
            let mut read = FrameReader::new(BufReader::new(read));
            let hello: HelloFrame = read
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("read hello")
                .expect("hello frame present");
            write_frame(
                &mut write,
                &HandshakeReply::welcome(welcome_v3(&hello, PROTOCOL)),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write welcome");
            // Read the non-dispatch status.get frame and hold without replying until client drops.
            let line = read
                .read_line(MAX_FRAME_BYTES)
                .await
                .expect("read status.get")
                .expect("status.get frame");
            let frame: Value = serde_json::from_slice(&line).expect("parse status.get");
            assert_eq!(frame["req"]["op"], "status.get");
            expect_eof(&mut read, "poisoned wrapped session must write nothing").await;
        });

        let mut raw = Session::from_stream(project, client, caller(), SessionMode::Normal)
            .await
            .expect("handshake succeeds");
        assert!(!raw.is_failed());
        let unfinished = raw
            .begin(CallRequest::new(Request::StatusGet(args::StatusGetArgs {})))
            .await
            .expect("status.get written");
        drop(unfinished);
        assert!(raw.is_failed(), "dropping unfinished Call fails Session");

        let mut wrapped = DispatchSession::from_session(raw);
        assert!(
            wrapped.is_poisoned(),
            "D2: wrapped failed raw session must report is_poisoned() == true"
        );
        let err = wrapped
            .dispatch_set(args::DispatchSetArgs {
                dispatch: args::DispatchSwitch::Off,
            })
            .await
            .expect_err("poisoned wrapped session must refuse without writing");
        assert_unknown(&err);
        drop(wrapped);
        peer.await.expect("peer finishes cleanly");
    }

    #[test]
    fn closed_run_outcome_decoder_rejects_unknown_task_fields() {
        fn frame(body: &Value) -> OkFrame3 {
            ok_applied(RequestId(NonZeroU64::new(1).expect("id")), body, 9)
        }

        let valid_task = json!({
            "id": "tsk_closed",
            "title": "Closed decode",
            "description": "desc",
            "status": "done",
            "priority": 1,
            "assignee": "agt_1",
            "labels": ["a"],
            "depends_on": [],
            "created_at": "2026-12-29T00:00:00Z",
            "updated_at": "2026-12-29T00:01:00Z",
            "attempts": 1,
            "max_attempts": 3,
            "workspace_mode": "shared",
            "workspace": null,
            "proof": {
                "files_changed": ["src/lib.rs"],
                "agent_summary": "ok"
            },
            "review_criteria": ["test_pass"],
            "review_results": [{
                "criterion": "test_pass",
                "passed": true,
                "output": "ok"
            }],
            "scope": ["src/**"],
            "feedback": null,
            "goalId": "goal_1",
            "attachments": null
        });

        let valid = json!({"tasks": [valid_task], "exit_code": 0});
        let decoded = decode_run_outcome(&frame(&valid))
            .unwrap_or_else(|_| panic!("valid closed RunOutcome decodes"));
        assert_eq!(decoded.exit_code, 0);
        assert_eq!(decoded.tasks.len(), 1);
        assert_eq!(decoded.tasks[0].id, "tsk_closed");
        assert_eq!(decoded.tasks[0].goal_id.as_deref(), Some("goal_1"));
        assert_eq!(
            decoded.tasks[0]
                .proof
                .as_ref()
                .expect("proof")
                .files_changed,
            ["src/lib.rs"]
        );

        // Unknown top-level Task field is rejected.
        let mut bad_task = valid_task.clone();
        bad_task
            .as_object_mut()
            .expect("object")
            .insert("unexpected_member".into(), json!(true));
        assert!(decode_run_outcome(&frame(&json!({"tasks": [bad_task], "exit_code": 0}))).is_err());

        // Unknown nested TaskProof field is rejected.
        let mut bad_proof = valid_task.clone();
        bad_proof["proof"]
            .as_object_mut()
            .expect("proof object")
            .insert("extra_proof".into(), json!("nope"));
        assert!(
            decode_run_outcome(&frame(&json!({"tasks": [bad_proof], "exit_code": 0}))).is_err()
        );

        // Unknown nested ReviewResult field is rejected.
        let mut bad_review = valid_task.clone();
        bad_review["review_results"][0]
            .as_object_mut()
            .expect("review object")
            .insert("extra_review".into(), json!(1));
        assert!(
            decode_run_outcome(&frame(&json!({"tasks": [bad_review], "exit_code": 0}))).is_err()
        );

        // Object-form TaskStatus enum is rejected.
        let mut bad_status = valid_task.clone();
        bad_status["status"] = json!({"done": null});
        assert!(
            decode_run_outcome(&frame(&json!({"tasks": [bad_status], "exit_code": 0}))).is_err()
        );

        // Positional-array Task is rejected.
        let bad_array = json!({"tasks": [["tsk_1"]], "exit_code": 0});
        assert!(decode_run_outcome(&frame(&bad_array)).is_err());

        // Security D2: exit_code must be 0 or 1; anything else is rejected.
        let valid_one = json!({"tasks": [valid_task], "exit_code": 1});
        assert_eq!(
            decode_run_outcome(&frame(&valid_one))
                .unwrap_or_else(|_| panic!("exit_code 1 is valid"))
                .exit_code,
            1
        );
        for invalid_exit in [-1, 2, 127] {
            let bad_exit = json!({"tasks": [], "exit_code": invalid_exit});
            assert!(
                decode_run_outcome(&frame(&bad_exit)).is_err(),
                "exit_code {invalid_exit} must be rejected"
            );
        }
    }

    /// Transport wrapper that delays `poll_write` by `delay` once `arm` is enabled,
    /// so tests can exercise delayed cancel writes under paused Tokio time.
    struct DelayedWriteTransport {
        inner: DuplexStream,
        arm: Arc<std::sync::atomic::AtomicBool>,
        delay: Duration,
        sleep: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    }

    impl tokio::io::AsyncRead for DelayedWriteTransport {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl tokio::io::AsyncWrite for DelayedWriteTransport {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.arm.load(Ordering::SeqCst) {
                let delay = self.delay;
                let sleep = self
                    .sleep
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(delay)));
                if sleep.as_mut().poll(cx).is_pending() {
                    return std::task::Poll::Pending;
                }
                self.sleep = None;
                self.arm.store(false, Ordering::SeqCst);
            }
            std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    async fn open_delayed_session<F, Fut>(
        delay: Duration,
        script: F,
    ) -> (
        tempfile::TempDir,
        DispatchSession,
        Arc<std::sync::atomic::AtomicBool>,
        JoinHandle<()>,
    )
    where
        F: FnOnce(ServerRead, ServerWrite) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let (dir, project) = invented_project();
        let (client, server) = tokio::io::duplex(256 * 1024);
        let arm = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let transport = DelayedWriteTransport {
            inner: client,
            arm: Arc::clone(&arm),
            delay,
            sleep: None,
        };
        let peer = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(server);
            let mut read = FrameReader::new(BufReader::new(read));
            let hello: HelloFrame = read
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("read hello")
                .expect("hello frame present");
            write_frame(
                &mut write,
                &HandshakeReply::welcome(welcome_v3(&hello, PROTOCOL)),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write welcome");
            script(read, write).await;
        });
        let session =
            DispatchSession::from_stream(project, transport, caller(), SessionMode::Normal)
                .await
                .expect("open delayed session");
        (dir, session, arm, peer)
    }

    #[tokio::test(start_paused = true)]
    async fn cancel_enforces_single_30s_deadline_including_delayed_write() {
        // 1. Delayed write (4s, within 5s write ceiling) + stalled replies -> total bound is 30s, not 34s.
        {
            let (_dir, mut session, arm, peer) =
                open_delayed_session(Duration::from_secs(4), |mut read, _write| async move {
                    let req = recv_v3(&mut read).await;
                    assert_eq!(req.req.name(), "logs.follow");
                    let cancel = recv_v3(&mut read).await;
                    assert_eq!(cancel.req.name(), "request.cancel");
                    expect_eof(&mut read, "timed out cancel poisons session").await;
                })
                .await;

            let call = session
                .follow_logs(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                })
                .await
                .expect("follow_logs started");
            arm.store(true, Ordering::SeqCst);
            let started = tokio::time::Instant::now();
            let err = call.cancel().await.expect_err("stalled cancel times out");
            let elapsed = started.elapsed();
            assert!(
                elapsed >= handshake::STOP_COMPLETION_TIMEOUT
                    && elapsed < handshake::STOP_COMPLETION_TIMEOUT + Duration::from_secs(1),
                "single 30s total deadline including 4s write, got {elapsed:?}"
            );
            assert!(matches!(
                err,
                CancelError::Client {
                    error,
                    original: OriginalOutcome::NotExecuted,
                } if matches!(&*error, ClientError::Remote(body)
                    if body.execution == Execution::NotExecuted && body.exit_code == 7)
            ));
            assert!(session.is_poisoned());
            assert_session_poisoned(&mut session).await;
            drop(session);
            peer.await.expect("peer finishes");
        }

        // 2. Delayed write (4s) + validated original terminal arrives, cancel ack stalls ->
        //    times out at 30s total, preserves validated original terminal, poisons session.
        {
            let (_dir, mut session, arm, peer) =
                open_delayed_session(Duration::from_secs(4), |mut read, mut write| async move {
                    let req = recv_v3(&mut read).await;
                    let cancel = recv_v3(&mut read).await;
                    assert_eq!(cancel.req.name(), "request.cancel");
                    write_frame(
                        &mut write,
                        &ok_applied(req.id, &Value::Null, 41),
                        MAX_FRAME_BYTES,
                    )
                    .await
                    .expect("write original ok");
                    expect_eof(&mut read, "stalled cancel ack poisons session").await;
                })
                .await;

            let call = session
                .follow_logs(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                })
                .await
                .expect("follow_logs started");
            arm.store(true, Ordering::SeqCst);
            let started = tokio::time::Instant::now();
            let err = call
                .cancel()
                .await
                .expect_err("stalled cancel ack times out");
            let elapsed = started.elapsed();
            assert!(
                elapsed >= handshake::STOP_COMPLETION_TIMEOUT
                    && elapsed < handshake::STOP_COMPLETION_TIMEOUT + Duration::from_secs(1),
                "single 30s total deadline with preserved original, got {elapsed:?}"
            );
            assert!(matches!(
                err,
                CancelError::Client {
                    original: OriginalOutcome::Ok(()),
                    ..
                }
            ));
            assert!(session.is_poisoned());
            drop(session);
            peer.await.expect("peer finishes");
        }

        // 3. Delayed write (4s) + both replies arrive before 30s in both orders -> clean success.
        for original_first in [true, false] {
            let (_dir, mut session, arm, peer) = open_delayed_session(
                Duration::from_secs(4),
                move |mut read, mut write| async move {
                    let req = recv_v3(&mut read).await;
                    let cancel = recv_v3(&mut read).await;
                    assert_eq!(cancel.req.name(), "request.cancel");
                    let orig = ok_applied(req.id, &Value::Null, 50);
                    let ack = ok_applied(cancel.id, &Value::Null, 50);
                    if original_first {
                        write_frame(&mut write, &orig, MAX_FRAME_BYTES)
                            .await
                            .expect("write orig");
                        write_frame(&mut write, &ack, MAX_FRAME_BYTES)
                            .await
                            .expect("write ack");
                    } else {
                        write_frame(&mut write, &ack, MAX_FRAME_BYTES)
                            .await
                            .expect("write ack");
                        write_frame(&mut write, &orig, MAX_FRAME_BYTES)
                            .await
                            .expect("write orig");
                    }
                    expect_eof(&mut read, "clean cancel closes").await;
                },
            )
            .await;

            let call = session
                .follow_logs(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                })
                .await
                .expect("follow_logs started");
            arm.store(true, Ordering::SeqCst);
            let started = tokio::time::Instant::now();
            call.cancel().await.expect("both orders succeed within 30s");
            assert!(started.elapsed() < handshake::STOP_COMPLETION_TIMEOUT);
            assert!(!session.is_poisoned());
            drop(session);
            peer.await.expect("peer finishes");
        }

        // 4. Write stalled beyond the 5-second write ceiling fails at 5s and poisons session.
        {
            let (_dir, mut session, arm, peer) =
                open_delayed_session(Duration::from_secs(10), |mut read, _write| async move {
                    let _req = recv_v3(&mut read).await;
                    expect_eof(&mut read, "write ceiling closes").await;
                })
                .await;

            let call = session
                .follow_logs(args::LogsFollowArgs {
                    run_id: None,
                    task_id: None,
                    agent_id: None,
                })
                .await
                .expect("follow_logs started");
            arm.store(true, Ordering::SeqCst);
            let started = tokio::time::Instant::now();
            let err = call
                .cancel()
                .await
                .expect_err("write stall hits 5s ceiling");
            let elapsed = started.elapsed();
            assert!(
                elapsed >= orch_proto::frame::WRITE_TIMEOUT && elapsed < Duration::from_secs(10),
                "5s write ceiling must remain enforced, got {elapsed:?}"
            );
            assert!(matches!(
                err,
                CancelError::Client {
                    error,
                    original: OriginalOutcome::NotExecuted,
                } if matches!(&*error, ClientError::Remote(body)
                    if body.execution == Execution::NotExecuted && body.exit_code == 7)
            ));
            assert!(session.is_poisoned());
            drop(session);
            peer.await.expect("peer finishes");
        }
    }
}
