use super::paging::tests::{agent, body, empty, nine, page_args, plain, two_pages};
use super::*;
use crate::NoDaemon;
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, Welcome};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::v3::PROTOCOL;
use orch_proto::v3::key::RequestKey;
use orch_proto::v3::request::RequestFrame3;
use serde_json::json;
use std::os::unix::fs::DirBuilderExt;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader};
use tokio::task::JoinHandle;

fn id(text: &str) -> orch_proto::bounded::Id {
    orch_proto::bounded::Id::new(text).expect("an invented id")
}

/// An invented project, with or without its pointer.
pub(super) fn invented(pointed: bool) -> (tempfile::TempDir, ClientConfig) {
    let dir = tempfile::tempdir().expect("an invented project");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("the state directory");
    if pointed {
        std::fs::write(dir.path().join(".orch-project"), "proj_lane_fixture\n")
            .expect("the invented pointer");
    }
    let config = ClientConfig {
        cwd: dir.path().to_path_buf(),
        project_root: Some(dir.path().to_path_buf()),
        socket: None,
        test_socket_root: None,
        caller: caller(),
        mode: SessionMode::Normal,
        agent_context: false,
    };
    (dir, config)
}

pub(super) fn caller() -> Caller {
    Caller {
        kind: CallerKind::Cli,
        agent_id: None,
        pid: None,
    }
}

/// What the peer read: the hello line, then each request line, until the
/// client closed. Each request is answered with the next reply.
type Received = JoinHandle<Vec<Vec<u8>>>;

/// In place of a reply: the daemon reads the request, says nothing and keeps
/// the connection open.
const STALL: &str = "";

/// Answer one connection. The welcome speaks `protocol`, or the client's own
/// protocol when `None`. A reply is the members after `"id":n,`.
pub(super) async fn serve(
    stream: impl AsyncRead + AsyncWrite + Send + Unpin,
    protocol: Option<u32>,
    replies: Vec<String>,
    reply_delay: Duration,
) -> Vec<Vec<u8>> {
    let (read, mut write) = tokio::io::split(stream);
    let mut read = FrameReader::new(BufReader::new(read));
    let line = read
        .read_line(MAX_HANDSHAKE_BYTES)
        .await
        .expect("read the hello")
        .expect("a hello");
    let hello: HelloFrame = serde_json::from_slice(&line).expect("decode the hello");
    let welcome = Welcome {
        protocol: protocol.unwrap_or(hello.hello.protocol),
        binary: orch_proto::bounded::BoundedString::new(orch_proto::BINARY_VERSION)
            .expect("the version fits"),
        project_id: hello.hello.project_id,
        project_root: hello.hello.project_root.clone(),
        instance: id("fixture-instance"),
        pid: 42,
        compatible: true,
        stop_state: None,
    };
    write_frame(
        &mut write,
        &HandshakeReply::welcome(welcome),
        MAX_HANDSHAKE_BYTES,
    )
    .await
    .expect("write the welcome");
    let mut lines = vec![line];
    let mut replies = replies.into_iter();
    while let Ok(Some(line)) = read.read_line(MAX_FRAME_BYTES).await {
        let request: serde_json::Value = serde_json::from_slice(&line).expect("a request");
        lines.push(line);
        let Some(reply) = replies.next() else { break };
        if reply == STALL {
            continue;
        }
        if !reply_delay.is_zero() {
            tokio::time::sleep(reply_delay).await;
        }
        let reply = format!("{{\"id\":{},{reply}}}\n", request["id"]);
        write.write_all(reply.as_bytes()).await.expect("reply");
    }
    lines
}

pub(super) fn ok(body: &serde_json::Value) -> String {
    format!("\"ok\":{body},\"commit_seq\":7")
}

/// The decision over an in-memory stream.
async fn open(project: Project, replies: Vec<String>) -> (Connection, Received) {
    open_with_reply_delay(project, replies, Duration::ZERO).await
}

async fn open_with_reply_delay(
    project: Project,
    replies: Vec<String>,
    delay: Duration,
) -> (Connection, Received) {
    open_with_options(project, replies, delay, None).await
}

async fn open_with_options(
    project: Project,
    replies: Vec<String>,
    delay: Duration,
    key: Option<InvocationRequestKey>,
) -> (Connection, Received) {
    let (client, server) = tokio::io::duplex(1024 * 1024);
    let peer = tokio::spawn(serve(server, None, replies, delay));
    let connection = Connection::open_stream(project, client, caller(), SessionMode::Normal, key)
        .await
        .expect("open the session");
    (connection, peer)
}

async fn received(connection: Connection, peer: Received) -> Vec<Vec<u8>> {
    drop(connection);
    peer.await.expect("the peer finishes")
}

pub(super) fn hello_protocol(lines: &[Vec<u8>]) -> u32 {
    let hello: HelloFrame = serde_json::from_slice(&lines[0]).expect("decode the hello");
    hello.hello.protocol
}

fn task_json() -> serde_json::Value {
    json!({
        "id": "tsk_lane", "title": "invented", "description": "invented",
        "status": "todo", "priority": 2, "labels": [], "depends_on": [],
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0, "max_attempts": 3
    })
}

fn versioned_task_json() -> serde_json::Value {
    let mut task = task_json();
    task["revision"] = json!(4);
    task
}

#[test]
fn a_project_without_a_pointer_is_protocol_2_byte_for_byte() {
    let (dir, _) = invented(false);
    let project = || Project::discover(dir.path(), None).expect("an unpointed project");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        assert_eq!(Protocol::of(&project()), Protocol::V2);
        let reply = || vec![ok(&task_json())];
        let get = || args::TaskGetArgs { id: id("tsk_lane") };

        let (mut chosen, peer) = open(project(), reply()).await;
        assert_eq!(chosen.protocol(), Protocol::V2);
        let through_lane = chosen.request(get()).await.expect("a task");
        assert!(chosen.v2().is_ok());
        let chosen_bytes = received(chosen, peer).await;

        let (client, server) = tokio::io::duplex(1024 * 1024);
        let peer = tokio::spawn(serve(server, None, reply(), Duration::ZERO));
        let mut plain = Client::from_stream(project(), client, caller(), SessionMode::Normal)
            .await
            .expect("open the protocol-2 client");
        let direct = plain.request(get()).await.expect("a task");
        drop(plain);
        let direct_bytes = peer.await.expect("the peer finishes");

        assert_eq!(chosen_bytes, direct_bytes);
        assert_eq!(hello_protocol(&chosen_bytes), orch_proto::LOCAL_PROTOCOL);
        assert_eq!(through_lane, direct);
    });
}

/// Pins that the module is inactive. The switch (plan T24) replaces this test
/// when live discovery starts to select by the pointer.
#[test]
fn before_the_switch_a_pointer_alone_still_selects_protocol_2() {
    let (_dir, config) = invented(true);
    let project = config.project().expect("the live discovery");
    assert_eq!(Protocol::of(&project), Protocol::V2);
}

#[tokio::test]
async fn a_pointed_project_is_protocol_3_and_answers_in_protocol_2_types() {
    let (_dir, config) = invented(true);
    let project = Project::pointed_by(&config);
    assert_eq!(Protocol::of(&project), Protocol::V3);
    let (mut connection, peer) = open(
        project,
        vec![
            ok(&versioned_task_json()),
            ok(&json!({"key": "a", "value": null})),
            ok(&versioned_task_json()),
            ok(&versioned_task_json()),
        ],
    )
    .await;
    assert_eq!(connection.protocol(), Protocol::V3);

    let task = connection
        .request(args::TaskGetArgs { id: id("tsk_lane") })
        .await
        .expect("a task");
    assert_eq!(
        serde_json::to_value(&task).expect("encode"),
        serde_json::to_value(
            serde_json::from_value::<orch_domain::Task>(task_json()).expect("decode")
        )
        .expect("encode")
    );
    let config_value = connection
        .call_json(args::ConfigGetArgs {
            key: serde_json::from_value(json!("a")).expect("a config key"),
        })
        .await
        .expect("a stored null");
    assert_eq!(config_value, json!({"key": "a", "value": null}));
    for _ in 0..2 {
        connection
            .request(args::TaskCancelArgs { id: id("tsk_lane") })
            .await
            .expect("a change");
    }

    let lines = received(connection, peer).await;
    assert_eq!(hello_protocol(&lines), PROTOCOL);
    let frames: Vec<RequestFrame3> = lines[1..]
        .iter()
        .map(|line| RequestFrame3::decode(line).expect("a protocol-3 request"))
        .collect();
    assert_eq!(frames.len(), 4);
    assert!(frames[0].key.is_none() && frames[1].key.is_none());
    let keys: Vec<&RequestKey> = frames[2..]
        .iter()
        .map(|frame| frame.key.as_ref().expect("a change carries a key"))
        .collect();
    assert_ne!(keys[0], keys[1], "each change has its own key");
    assert!(frames.iter().all(|frame| frame.expected_revision.is_none()));
}

fn supplied_key() -> RequestKey {
    RequestKey::new("fixture-supplied-key").expect("an invented request key")
}

#[tokio::test]
async fn supplied_key_covers_only_one_eligible_change_across_connections() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);
    let fixture = supplied_key();
    let invocation = InvocationRequestKey::new(fixture.clone());
    let (mut connection, peer) = open_with_options(
        project(),
        vec![
            ok(&versioned_task_json()),
            ok(&Value::Null),
            ok(&versioned_task_json()),
        ],
        Duration::ZERO,
        Some(invocation.clone()),
    )
    .await;
    let cancel = || args::TaskCancelArgs { id: id("tsk_lane") };

    connection
        .request(args::TaskGetArgs { id: id("tsk_lane") })
        .await
        .expect("the read");
    connection
        .request(args::StateCompleteOnboardingArgs {})
        .await
        .expect("the unkeyed write");
    let apply = serde_json::from_value::<args::TaskDefinitionApplyArgs>(json!({
        "id": "tsk_lane",
        "definition": {"kind": "patch", "input": {"format": "json", "input_transfer": "fixture-transfer"}}
    })).expect("a transfer-backed apply");
    let error = connection
        .request(apply)
        .await
        .expect_err("the ordinary lane excludes transfer-backed applies");
    assert!(matches!(error, ClientError::InvalidArguments(_)));
    connection
        .request(cancel())
        .await
        .expect("the first eligible write");

    let (mut other, other_peer) =
        open_with_options(project(), Vec::new(), Duration::ZERO, Some(invocation)).await;
    for lane in [&mut connection, &mut other] {
        let error = lane
            .request(cancel())
            .await
            .expect_err("the key has been used");
        assert!(matches!(error, ClientError::InvalidArguments(message)
            if message == "a supplied request key can only be used for one change per invocation"));
    }
    let lines = received(connection, peer).await;
    let [_, read, unkeyed, keyed] = lines.as_slice() else {
        panic!("expected one hello and three requests");
    };
    let frame = |line: &[u8]| RequestFrame3::decode(line).expect("decode a request");
    assert!(frame(read).key.is_none());
    assert!(frame(unkeyed).key.is_none());
    assert_eq!(frame(keyed).key, Some(fixture));
    assert_eq!(received(other, other_peer).await.len(), 1, "only the hello");
}

#[tokio::test]
async fn supplied_key_returns_a_stored_reply_and_preserves_changed_body_refusal() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);
    let invocation = || Some(InvocationRequestKey::new(supplied_key()));
    let original_reply = ok(&versioned_task_json());
    let conflict = ErrorBody::new(
        ErrorCode::Conflict,
        "this request key was used with a different request",
        Execution::NotExecuted,
    );
    let frames = [
        ("tsk_lane", original_reply.clone()),
        ("tsk_lane", format!("{original_reply},\"replayed\":true")),
        (
            "tsk_other",
            format!(
                "\"err\":{}",
                serde_json::to_string(&conflict).expect("encode refusal")
            ),
        ),
    ];
    let mut sent = Vec::new();
    let mut answers = Vec::new();
    for (task, reply) in frames {
        let (mut connection, peer) =
            open_with_options(project(), vec![reply], Duration::ZERO, invocation()).await;
        let result = connection
            .call_json(args::TaskCancelArgs { id: id(task) })
            .await;
        if task == "tsk_other" {
            let refusal = result.expect_err("changing the body is refused");
            assert!(matches!(refusal, ClientError::Remote(body) if
                body.code == ErrorCode::Conflict && body.execution == Execution::NotExecuted
                && body.message == conflict.message));
        } else {
            answers.push(result.expect("an applied or stored result"));
        }
        let lines = received(connection, peer).await;
        let [_, request] = lines.as_slice() else {
            panic!("expected one hello and one request");
        };
        let frame = RequestFrame3::decode(request).expect("a valid wire request");
        assert_eq!(frame.key, Some(supplied_key()));
        assert!(frame.expected_revision.is_none());
        sent.push(serde_json::to_value(frame.req).expect("the wire request body"));
    }
    let task: orch_domain::Task = serde_json::from_value(task_json()).expect("the fixture task");
    let projected = serde_json::to_value(task).expect("the projected task");
    assert_eq!(answers, [projected.clone(), projected]);
    assert_eq!(sent[0], sent[1]);
    assert_ne!(sent[0], sent[2]);
}

#[tokio::test]
async fn supplied_key_reports_truncated_replay_as_completed() {
    let (_dir, config) = invented(true);
    let (mut connection, peer) = open_with_options(
        Project::pointed_by(&config),
        vec![format!(
            "{},\"replayed\":true,\"result_truncated\":true",
            ok(&Value::Null)
        )],
        Duration::ZERO,
        Some(InvocationRequestKey::new(supplied_key())),
    )
    .await;
    let error = connection
        .request(args::TaskCancelArgs { id: id("tsk_lane") })
        .await
        .expect_err("the result was not kept");
    assert!(matches!(error, ClientError::Remote(body) if
        body.execution == Execution::Completed
        && body.message.as_str() == "the change was applied, but its result was not kept"));
    assert!(!connection.is_poisoned());
    assert_eq!(received(connection, peer).await.len(), 2, "one send");
}

#[tokio::test]
async fn lost_supplied_key_reply_does_not_allow_another_send_in_the_invocation() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);
    let invocation = InvocationRequestKey::new(supplied_key());
    let cancel = || args::TaskCancelArgs { id: id("tsk_lane") };
    let (mut connection, peer) = open_with_options(
        project(),
        Vec::new(),
        Duration::ZERO,
        Some(invocation.clone()),
    )
    .await;
    let error = connection
        .request(cancel())
        .await
        .expect_err("the peer drops the reply");
    assert_eq!(error.exit_code(), 7);
    assert_eq!(received(connection, peer).await.len(), 2, "one send");
    let (mut other, peer) =
        open_with_options(project(), Vec::new(), Duration::ZERO, Some(invocation)).await;
    let error = other
        .request(cancel())
        .await
        .expect_err("the key remains used");
    assert!(matches!(error, ClientError::InvalidArguments(_)));
    assert_eq!(received(other, peer).await.len(), 1, "only the hello");
}

#[tokio::test]
async fn what_protocol_3_cannot_carry_is_refused_before_it_is_written() {
    let (_dir, config) = invented(true);
    let project = Project::pointed_by(&config);
    let (mut connection, peer) = open(project, Vec::new()).await;

    let dispatched = connection
        .request(args::DispatchSetArgs {
            dispatch: args::DispatchSwitch::On,
        })
        .await;
    for refusal in [
        dispatched.expect_err("dispatch is not carried"),
        connection.v2().err().expect("no protocol-2 lane"),
    ] {
        assert!(
            matches!(refusal, ClientError::InvalidArguments(_)),
            "{refusal:?}"
        );
    }
    let lines = received(connection, peer).await;
    assert_eq!(lines.len(), 1, "only the hello was written");
}

#[tokio::test]
async fn an_unusable_reply_is_never_passed_on() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    // A replay cannot answer a key made for this one send.
    let replayed = format!("{},\"replayed\":true", ok(&versioned_task_json()));
    let (mut connection, peer) = open(project(), vec![replayed]).await;
    let error = connection
        .request(args::TaskCancelArgs { id: id("tsk_lane") })
        .await
        .expect_err("a replayed reply");
    assert_eq!(error.exit_code(), 7, "{error:?}");
    assert_eq!(received(connection, peer).await.len(), 2, "never resent");

    let path = json!({"utf8": "/invented"});
    let status = json!({
        "pid": 1, "project_root": path, "socket": path, "protocol": PROTOCOL,
        "binary": orch_proto::BINARY_VERSION, "instance": "invented",
        "executable": path, "started_at": "2026-01-01T00:00:00.000Z",
        "dispatch": "unreadable", "running_tasks": null,
        "sessions": 1, "session_cap": 2, "busy_rejections": 0,
        "ownership": "held", "removed_env": []
    });
    let (mut connection, peer) = open(project(), vec![ok(&status)]).await;
    let error = connection.status().await.expect_err("unreadable storage");
    assert!(
        matches!(&error, ClientError::Remote(body) if body.execution == Execution::NotExecuted),
        "{error:?}"
    );
    received(connection, peer).await;
}

/// The typed request a frontend makes for `request`, and its answer.
async fn through(connection: &mut Connection, request: Request) -> Result<Listed, ClientError> {
    Ok(match request {
        Request::TaskList(args) => Listed::Tasks(connection.request(args).await?),
        Request::GoalTasks(args) => Listed::Tasks(connection.request(args).await?),
        Request::GoalList(args) => Listed::Goals(connection.request(args).await?),
        Request::AgentList(args) => Listed::Agents(connection.request(args).await?),
        Request::TeamList(args) => Listed::Teams(connection.request(args).await?),
        Request::RunList(args) => Listed::Runs(connection.request(args).await?),
        Request::MessageList(args) => Listed::Messages(connection.request(args).await?),
        Request::MessageInbox(args) => Listed::Messages(connection.request(args).await?),
        Request::ContextList(args) => Listed::Context(connection.request(args).await?),
        other => panic!("{} is not a paged list", other.name()),
    })
}

fn page_reply(body: &str) -> String {
    format!("\"ok\":{body},\"commit_seq\":7")
}

/// A refusal of the daemon's, as a reply and as the body the caller gets.
fn refused() -> (String, ErrorBody) {
    let body = ErrorBody::new(ErrorCode::General, "invented", Execution::NotExecuted);
    let encoded = serde_json::to_string(&body).expect("an error body");
    (format!("\"err\":{encoded}"), body)
}

/// One stored-agent page is complete; `remote.status` is what follows it.
fn stored_agent() -> String {
    page_reply(&body(&plain(&[&agent("agt_a")]), None))
}

/// `remote.status` of a daemon with these remote peers.
fn remote_status(remotes: serde_json::Value) -> String {
    ok(&json!({
        "listen": null, "listen_configured": null, "controller": null,
        "last_session_error": null, "inbound": null, "remotes": remotes
    }))
}

fn one_peer() -> serde_json::Value {
    json!([{
        "alias": "peer", "addr": "invented", "online": true,
        "last_seen": null, "last_error": null, "peer_name": null,
        "instance_id": null, "os": null,
        "agents": [serde_json::to_value(agent("agt_r")).expect("an agent")]
    }])
}

fn frames(lines: &[Vec<u8>]) -> Vec<RequestFrame3> {
    lines[1..]
        .iter()
        .map(|line| RequestFrame3::decode(line).expect("a protocol-3 request"))
        .collect()
}

fn get_agent(agent_id: &str, effective: bool) -> args::AgentGetArgs {
    args::AgentGetArgs {
        id: id(agent_id),
        effective,
    }
}

#[tokio::test]
async fn qualified_agent_get_matches_the_offline_list_without_selecting_a_local_collision() {
    let (_dir, config) = invented(true);
    let mut remotes = one_peer();
    remotes[0]["online"] = json!(false);
    remotes[0]["agents"][0]["id"] = json!("agt_a");
    let cache = remote_status(remotes);
    let mut local = serde_json::to_value(agent("agt_a")).expect("a local agent");
    local["revision"] = json!(4);
    let (mut connection, peer) = open(
        Project::pointed_by(&config),
        vec![
            cache.clone(),
            cache.clone(),
            stored_agent(),
            cache,
            ok(&json!({"agent": local})),
        ],
    )
    .await;
    let view = connection
        .call_json(get_agent("agt_a@peer", false))
        .await
        .expect("an offline peer agent");
    assert!(view.get("effective_config").is_none());
    let agent = &view["agent"];
    assert_eq!(agent["id"], "agt_a@peer");
    assert_eq!(agent["name"], "name-agt_r@peer");
    assert_eq!(agent["status"], "offline");
    assert_eq!(agent["autonomous"], false);
    assert_eq!(agent["adapter"], "remote");
    assert_eq!(agent["remote"], json!({"alias": "peer", "online": false}));
    assert!(agent.get("revision").is_none());
    assert!(agent["config"].get("env").is_none());
    let named = connection
        .call_json(get_agent("name-agt_r@peer", false))
        .await
        .expect("the same agent by qualified name");
    assert_eq!(named, view);

    let listed = connection
        .call_json(args::AgentListArgs {})
        .await
        .expect("the local and peer agents");
    assert_eq!(listed[0]["id"], "agt_a");
    assert_eq!(&listed[1], agent);
    assert_eq!(
        connection
            .call_json(get_agent("agt_a", false))
            .await
            .expect("the local agent"),
        json!({"agent": listed[0]})
    );
    let frames = frames(&received(connection, peer).await);
    assert_eq!(
        frames
            .iter()
            .map(|frame| frame.req.name())
            .collect::<Vec<_>>(),
        [
            "remote.status",
            "remote.status",
            "agent.list",
            "remote.status",
            "agent.get"
        ]
    );
    assert_eq!(frames[4].req, Request::AgentGet(get_agent("agt_a", false)));
    assert!(frames.iter().all(|frame| frame.key.is_none()));
}

#[tokio::test]
async fn qualified_agent_get_preserves_effective_prompt_precedence() {
    let (_dir, config) = invented(true);
    let mut remotes = one_peer();
    remotes[0]["agents"][0]["config"]["prompt_mode"] = json!("normal");
    let (mut connection, peer) = open(
        Project::pointed_by(&config),
        vec![
            remote_status(remotes),
            remote_status(one_peer()),
            ok(&json!("eco")),
        ],
    )
    .await;
    let found = connection
        .call_json(get_agent("agt_r@peer", true))
        .await
        .expect("the agent's explicit mode");
    assert_eq!(
        found["effective_config"],
        json!({"prompt_mode": "normal", "prompt_mode_source": "agent"})
    );
    let found = connection
        .call_json(get_agent("agt_r@peer", true))
        .await
        .expect("the project's mode");
    assert_eq!(
        found["effective_config"],
        json!({"prompt_mode": "eco", "prompt_mode_source": "project"})
    );
    let frames = frames(&received(connection, peer).await);
    assert_eq!(
        frames
            .iter()
            .map(|frame| frame.req.name())
            .collect::<Vec<_>>(),
        ["remote.status", "remote.status", "config.prompt_mode.get"]
    );
    assert!(frames.iter().all(|frame| frame.key.is_none()));
}

#[tokio::test]
async fn qualified_agent_get_reports_missing_peer_or_agent_and_retains_mutation_refusal() {
    let (_dir, config) = invented(true);
    let mutation = ErrorBody::new(
        ErrorCode::InvalidArguments,
        "id: remote agents cannot be mutated",
        Execution::NotExecuted,
    );
    let (mut connection, peer) = open(
        Project::pointed_by(&config),
        vec![
            remote_status(one_peer()),
            remote_status(one_peer()),
            err_reply(&mutation),
        ],
    )
    .await;
    for missing in ["agt_r@unknown", "agt_missing@peer"] {
        let result = connection.request(get_agent(missing, true)).await;
        assert_eq!(
            not_executed_body(result, missing),
            ErrorBody::from_domain(
                &DomainError::AgentNotFound(missing.into()),
                Execution::NotExecuted
            )
        );
    }
    let args = args::AgentEnableArgs {
        id: id("agt_r@peer"),
    };
    let error = connection
        .request(args.clone())
        .await
        .expect_err("a refused change");
    assert!(matches!(error, ClientError::Remote(body) if body == mutation));
    let frames = frames(&received(connection, peer).await);
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0].req.name(), "remote.status");
    assert_eq!(frames[1].req.name(), "remote.status");
    assert_eq!(frames[2].req, Request::AgentEnable(args));
    assert!(frames[2].key.is_some());
}

#[tokio::test(start_paused = true)]
async fn failures_of_either_qualified_agent_read_step_are_not_executed() {
    let (_dir, config) = invented(true);
    for (step, successful_prefix) in [
        ("remote.status", vec![]),
        ("config.prompt_mode.get", vec![remote_status(one_peer())]),
    ] {
        for sent in unsure_refusals() {
            let mut replies = successful_prefix.clone();
            replies.push(err_reply(&sent));
            let (mut connection, peer) = open(Project::pointed_by(&config), replies).await;
            let result = connection.request(get_agent("agt_r@peer", true)).await;
            assert_eq!(not_executed_body(result, step), as_a_read(sent));
            assert_eq!(
                received(connection, peer).await.len(),
                successful_prefix.len() + 2
            );
        }

        for bad in [None, Some(ok(&json!([]))), Some(STALL.to_owned())] {
            let replies = successful_prefix.iter().cloned().chain(bad).collect();
            let (mut connection, peer) = open(Project::pointed_by(&config), replies).await;
            let read = connection.request(get_agent("agt_r@peer", true));
            not_executed_body(in_time(read, step).await, step);
            assert_eq!(
                received(connection, peer).await.len(),
                successful_prefix.len() + 2
            );
        }
    }
}

#[tokio::test]
async fn a_connection_reads_all_nine_lists() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for request in nine() {
        let name = request.name();
        let (first, second, mut expected) = two_pages(&request);
        let mut replies = vec![
            page_reply(&body(&first, Some("next"))),
            page_reply(&body(&second, None)),
        ];
        let agents = matches!(request, Request::AgentList(_));
        if agents {
            replies.push(remote_status(one_peer()));
        }
        if let Listed::Agents(rows) = &mut expected {
            let mut remote = agent("agt_r");
            remote.id = "agt_r@peer".into();
            remote.name = "name-agt_r@peer".into();
            remote.adapter = "remote".into();
            remote.autonomous = Some(false);
            remote.remote = Some(orch_domain::RemoteRef {
                alias: "peer".into(),
                online: true,
            });
            rows.push(remote);
        }

        let (mut connection, peer) = open(project(), replies).await;
        let listed = through(&mut connection, request.clone()).await;
        assert_eq!(listed.expect(name), expected, "{name}");

        let frames = frames(&received(connection, peer).await);
        assert_eq!(frames.len(), if agents { 3 } else { 2 }, "{name}");
        for (frame, cursor) in frames.iter().zip([None, Some("next")]) {
            assert_eq!(frame.req, request, "{name} keeps its filters");
            assert_eq!(frame.page, Some(page_args(cursor)), "{name}");
            assert!(frame.key.is_none() && frame.expected_revision.is_none());
        }
        if agents {
            assert_eq!(frames[2].req.name(), "remote.status");
            assert!(frames[2].page.is_none());
        }
    }
}

#[tokio::test]
async fn a_connection_never_shows_part_of_a_list() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for request in nine() {
        let name = request.name();
        let (first, _, _) = two_pages(&request);
        let first = || page_reply(&body(&first, Some("next")));

        // A refusal is the answer and leaves the session usable.
        let (reply, refusal) = refused();
        let then = vec![first(), reply, page_reply(&body(&[], None))];
        let then = if matches!(request, Request::AgentList(_)) {
            [then, vec![remote_status(json!([]))]].concat()
        } else {
            then
        };
        let (mut connection, peer) = open(project(), then).await;
        let error = through(&mut connection, request.clone())
            .await
            .expect_err(name);
        assert!(
            matches!(&error, ClientError::Remote(body) if *body == refusal),
            "{name}: {error:?}"
        );
        let next = through(&mut connection, request.clone()).await;
        assert_eq!(next.expect(name), empty(&request), "{name}");
        received(connection, peer).await;

        // Decodable pages that do not continue each other show nothing.
        let (mut connection, peer) = open(project(), vec![first(), first()]).await;
        let error = through(&mut connection, request.clone())
            .await
            .expect_err(name);
        assert!(
            matches!(&error, ClientError::Remote(body) if body.execution == Execution::NotExecuted),
            "{name}: {error:?}"
        );
        received(connection, peer).await;
    }
}

#[tokio::test]
async fn an_agent_list_without_its_remote_agents_is_not_shown() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    let (reply, refusal) = refused();
    let (mut connection, peer) = open(project(), vec![stored_agent(), reply]).await;
    let error = connection
        .request(args::AgentListArgs {})
        .await
        .expect_err("no remote agents");
    assert!(
        matches!(&error, ClientError::Remote(body) if *body == refusal),
        "{error:?}"
    );
    assert_eq!(received(connection, peer).await.len(), 3);
}

// A list is a read. However it fails, the answer says that nothing was
// executed, never that the outcome is unknown, and it carries no rows.

/// The refusal inside a failed read, which must say that nothing was executed.
/// Anything else fails here, a list cut short included.
#[track_caller]
fn not_executed_body<T: std::fmt::Debug>(
    result: Result<T, ClientError>,
    context: &str,
) -> ErrorBody {
    match result {
        Err(ClientError::Remote(body)) if body.execution == Execution::NotExecuted => body,
        other => panic!("{context}: expected a failed read marked not executed, got {other:?}"),
    }
}

/// Far beyond any read deadline. A test that waits pauses the runtime's clock,
/// so the time passes at once and only when nothing else can happen.
const PATIENCE: Duration = Duration::from_secs(3600);

/// The answer to a read, which must arrive without the daemon's help.
async fn in_time<T>(read: impl Future<Output = T>, context: &str) -> T {
    match tokio::time::timeout(PATIENCE, read).await {
        Ok(answer) => answer,
        Err(_) => panic!("{context}: no time limit, the read never ended"),
    }
}

/// A first page of `request` that names a continuation.
fn good_first_page(request: &Request) -> String {
    page_reply(&body(&two_pages(request).0, Some("next")))
}

/// Replies that cannot be used, in place of the one the client asked for.
fn unusable_replies() -> [(&'static str, String); 4] {
    [
        ("a body that is not a page", page_reply("[]")),
        (
            "a row that does not decode",
            page_reply(r#"{"items":[{}]}"#),
        ),
        (
            "a replayed read",
            format!("{},\"replayed\":true", page_reply(&body(&[], None))),
        ),
        ("a line that is not a frame", "\"ok\":".to_owned()),
    ]
}

#[tokio::test]
async fn an_unusable_page_after_a_good_one_is_not_executed() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for request in nine() {
        for (what, bad) in unusable_replies() {
            let context = format!("{}: {what}", request.name());
            let replies = vec![good_first_page(&request), bad];
            let (mut connection, peer) = open(project(), replies).await;
            let listed = through(&mut connection, request.clone()).await;
            not_executed_body(listed, &context);
            let lines = received(connection, peer).await;
            assert_eq!(lines.len(), 3, "{context}: two pages, nothing resent");
        }
    }
}

#[tokio::test]
async fn a_lost_reply_after_a_good_page_is_not_executed() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for request in nine() {
        let name = request.name();
        // The script ends, so the peer closes once it has read the second request.
        let replies = vec![good_first_page(&request)];
        let (mut connection, peer) = open(project(), replies).await;
        let listed = through(&mut connection, request.clone()).await;
        not_executed_body(listed, name);
        let lines = received(connection, peer).await;
        assert_eq!(lines.len(), 3, "{name}: two pages, nothing resent");
    }
}

#[tokio::test(start_paused = true)]
async fn a_page_that_never_arrives_is_not_executed_within_a_time_limit() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for request in nine() {
        let first = || good_first_page(&request);
        let stale = err_reply(&orch_proto::v3::page::invalid_cursor_error());
        for (when, replies) in [
            ("on the second page", vec![first(), STALL.to_owned()]),
            (
                "after a restart",
                vec![first(), stale, first(), STALL.to_owned()],
            ),
        ] {
            let context = format!("{} {when}", request.name());
            let sent = replies.len();
            let (mut connection, peer) = open(project(), replies).await;
            let listed = in_time(through(&mut connection, request.clone()), &context).await;
            not_executed_body(listed, &context);
            let lines = received(connection, peer).await;
            assert_eq!(lines.len(), sent + 1, "{context}: nothing resent");
        }
    }
}

/// The failed session stays closed, so a late reply is never read as the answer
/// to a later request. Refusing that later list is a failed read too.
#[tokio::test(start_paused = true)]
async fn a_list_on_a_failed_session_is_not_executed_and_writes_nothing() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for request in nine() {
        let failures = [
            ("after an unusable page", Some(page_reply("[]"))),
            ("after a lost reply", None),
            ("after the time limit", Some(STALL.to_owned())),
        ];
        for (when, second) in failures {
            let context = format!("{} {when}", request.name());
            let replies = std::iter::once(good_first_page(&request))
                .chain(second)
                .collect();
            let (mut connection, peer) = open(project(), replies).await;
            let first = in_time(through(&mut connection, request.clone()), &context).await;
            assert!(first.is_err(), "{context}: {first:?}");
            let next = in_time(through(&mut connection, request.clone()), &context).await;
            not_executed_body(next, &context);
            let lines = received(connection, peer).await;
            assert_eq!(lines.len(), 3, "{context}: the later list wrote nothing");
        }
    }
}

/// Refusals a daemon can send with an execution it could not establish.
fn unsure_refusals() -> [ErrorBody; 3] {
    [
        ErrorCode::General,
        ErrorCode::StorageUnavailable,
        ErrorCode::ShuttingDown,
    ]
    .map(|code| ErrorBody::new(code, "invented", Execution::Unknown).with_hint("an invented hint"))
}

fn err_reply(body: &ErrorBody) -> String {
    let encoded = serde_json::to_string(body).expect("an error body");
    format!("\"err\":{encoded}")
}

/// `sent` as the caller of a read gets it.
fn as_a_read(sent: ErrorBody) -> ErrorBody {
    ErrorBody {
        execution: Execution::NotExecuted,
        ..sent
    }
}

#[tokio::test]
async fn a_page_refusal_of_unknown_execution_is_reported_as_not_executed() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for request in nine() {
        for sent in unsure_refusals() {
            let context = format!("{}: {:?}", request.name(), sent.code);
            let mut replies = vec![
                good_first_page(&request),
                err_reply(&sent),
                page_reply(&body(&[], None)),
            ];
            if matches!(request, Request::AgentList(_)) {
                replies.push(remote_status(json!([])));
            }
            let (mut connection, peer) = open(project(), replies).await;
            let listed = through(&mut connection, request.clone()).await;
            assert_eq!(not_executed_body(listed, &context), as_a_read(sent));
            // The daemon answered, so the session is still good.
            let next = through(&mut connection, request.clone()).await;
            assert_eq!(next.expect(&context), empty(&request), "{context}");
            received(connection, peer).await;
        }
    }
}

#[tokio::test]
async fn an_unusable_remote_status_reply_is_not_executed() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for (what, bad) in unusable_replies() {
        let (mut connection, peer) = open(project(), vec![stored_agent(), bad]).await;
        let listed = connection.request(args::AgentListArgs {}).await;
        not_executed_body(listed, what);
        assert_eq!(received(connection, peer).await.len(), 3, "{what}");
    }
}

#[tokio::test]
async fn a_lost_remote_status_reply_is_not_executed() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    let (mut connection, peer) = open(project(), vec![stored_agent()]).await;
    let listed = connection.request(args::AgentListArgs {}).await;
    not_executed_body(listed, "typed");
    assert_eq!(received(connection, peer).await.len(), 3);

    let (mut connection, peer) = open(project(), vec![stored_agent()]).await;
    let listed = connection.call_json(args::AgentListArgs {}).await;
    not_executed_body(listed, "untyped");
    assert_eq!(received(connection, peer).await.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_remote_status_reply_that_never_arrives_is_not_executed_within_a_time_limit() {
    let (_dir, config) = invented(true);
    let project = Project::pointed_by(&config);

    let replies = vec![stored_agent(), STALL.to_owned()];
    let (mut connection, peer) = open(project, replies).await;
    let read = connection.request(args::AgentListArgs {});
    let listed = in_time(read, "remote.status").await;
    not_executed_body(listed, "remote.status");
    assert_eq!(received(connection, peer).await.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_list_deadline_covers_pages_restarts_and_remote_status() {
    let (_dir, config) = invented(true);
    let project = Project::pointed_by(&config);
    let request = Request::AgentList(args::AgentListArgs {});
    let replies = vec![
        good_first_page(&request),
        err_reply(&orch_proto::v3::page::invalid_cursor_error()),
        stored_agent(),
        remote_status(json!([])),
    ];
    let interval = paging::LIST_COMPLETION_TIMEOUT * 2 / 7;
    let (mut connection, peer) = open_with_reply_delay(project, replies, interval).await;
    let started = Instant::now();
    let listed = connection.request(args::AgentListArgs {}).await;
    let error = not_executed_body(listed, "remote status shares the restarted walk's deadline");
    assert!(error.message.as_str().contains("deadline"));
    assert_eq!(started.elapsed(), paging::LIST_COMPLETION_TIMEOUT);

    // Let the peer send its late remote status before another request is tried.
    tokio::time::sleep(interval).await;
    let next = connection.request(args::AgentListArgs {}).await;
    not_executed_body(next, "a late reply cannot satisfy another list");
    let lines = received(connection, peer).await;
    let requests = frames(&lines);
    assert_eq!(requests.len(), 4);
    assert_eq!(requests[1].page, Some(page_args(Some("next"))));
    assert_eq!(requests[2].page, Some(page_args(None)));
    assert_eq!(requests[3].req.name(), "remote.status");
}

#[tokio::test]
async fn a_remote_status_refusal_of_unknown_execution_is_reported_as_not_executed() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for sent in unsure_refusals() {
        let context = format!("{:?}", sent.code);
        let replies = vec![stored_agent(), err_reply(&sent)];
        let (mut connection, peer) = open(project(), replies).await;
        let listed = connection.request(args::AgentListArgs {}).await;
        assert_eq!(not_executed_body(listed, &context), as_a_read(sent));
        received(connection, peer).await;
    }
}

/// MCP moves requests across threads, so a list through a connection must be
/// `Send`. The future is only built, never polled.
#[allow(dead_code, reason = "built, never called: it only has to compile")]
fn a_list_through_a_connection_can_cross_threads(connection: &mut Connection) {
    fn assert_send<T: Send>(_: T) {}
    assert_send(connection.request(args::AgentListArgs {}));
    assert_send(connection.call_json(args::ContextListArgs {}));
}

#[tokio::test(start_paused = true)]
async fn selected_sqlite_dispatch_checks_daemon_binding_and_does_not_fall_back_on_timeout() {
    use dispatch::DispatchSession;
    let (_dir, config) = invented(true);
    let (mut selected, ordinary_peer) = open(Project::pointed_by(&config), vec![]).await;
    let expected = selected.welcome().clone();
    let mut replaced = expected.clone();
    replaced.instance = id("replacement-instance");
    assert!(matches!(
        selected.require_daemon(&replaced),
        Err(ClientError::Connection(_))
    ));
    selected.require_daemon(&expected).expect("same daemon");

    let (client, peer) = tokio::io::duplex(4096);
    let peer = tokio::spawn(serve(peer, None, vec![STALL.to_owned()], Duration::ZERO));
    let dispatch = DispatchSession::from_stream(
        Project::pointed_by(&config),
        client,
        config.caller,
        config.mode,
    )
    .await
    .expect("open a second lane on the same fake daemon");
    let Lane::V3(lane) = &mut selected.0 else {
        panic!("pointed project selects v3");
    };
    lane.bind_dispatch(dispatch)
        .expect("bind to the ordinary lane's daemon");

    let start = tokio::time::Instant::now();
    let error = selected
        .dispatch(args::DispatchSwitch::On)
        .await
        .expect_err("switch times out");
    assert_eq!(
        start.elapsed(),
        orch_proto::handshake::STOP_COMPLETION_TIMEOUT
    );
    assert!(matches!(error, ClientError::Connection(_)));
    let error = selected
        .dispatch(args::DispatchSwitch::Off)
        .await
        .expect_err("switch lane is retired");
    assert!(matches!(error, ClientError::Connection(_)));
    drop(selected);

    assert_eq!(
        ordinary_peer
            .await
            .expect("ordinary transport finishes")
            .len(),
        1
    );
    let frames = peer.await.expect("dispatch transport finishes");
    assert_eq!(frames.len(), 2);
    assert_eq!(hello_protocol(&frames), PROTOCOL);
    assert_eq!(
        serde_json::from_slice::<Value>(&frames[1]).expect("switch request"),
        json!({"id":1,"req":{"op":"dispatch.set","args":{"dispatch":"on"}}})
    );
}

/// A read the lane could not finish: not executed, and the session is gone.
fn lost_read<T: std::fmt::Debug>(result: Result<T, ClientError>, context: &str) {
    let body = not_executed_body(result, context);
    assert_eq!(body.exit_code, 7, "{context}: {body:?}");
}

#[tokio::test(start_paused = true)]
async fn a_failed_ordinary_read_is_not_executed_and_loses_the_lane() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);

    for (what, replies) in [
        ("the peer closes before its reply", Vec::new()),
        ("an unusable reply", vec!["\"ok\":".to_owned()]),
        (
            "a replayed read",
            vec![format!("{},\"replayed\":true", ok(&versioned_task_json()))],
        ),
    ] {
        let (mut connection, peer) = open(project(), replies).await;
        let get = || args::TaskGetArgs { id: id("tsk_lane") };
        lost_read(connection.request(get()).await, what);
        lost_read(connection.request(get()).await, what);
        lost_read(connection.call_json(get()).await, what);
        let lines = received(connection, peer).await;
        assert_eq!(lines.len(), 2, "{what}: one read written, none resent");
    }

    // `daemon.status` has a deadline of its own.
    let (mut connection, peer) = open(project(), vec![STALL.to_owned()]).await;
    lost_read(connection.status().await, "a status that never arrives");
    assert_eq!(received(connection, peer).await.len(), 2, "never resent");

    // A caller that gives up drops the exchange; the next read says so too.
    let (mut connection, peer) = open(project(), vec![STALL.to_owned()]).await;
    let read = connection.request(args::StateGetArgs {});
    assert!(
        tokio::time::timeout(Duration::from_secs(1), read)
            .await
            .is_err()
    );
    lost_read(
        connection.request(args::StateGetArgs {}).await,
        "a retired lane",
    );
    assert_eq!(received(connection, peer).await.len(), 2, "never resent");
}

#[tokio::test]
async fn a_failed_ordinary_write_stays_unknown() {
    let (_dir, config) = invented(true);
    let (mut connection, peer) = open(Project::pointed_by(&config), Vec::new()).await;
    let error = connection
        .request(args::TaskCancelArgs { id: id("tsk_lane") })
        .await
        .expect_err("no reply");
    assert!(
        matches!(
            &error,
            ClientError::Connection(NoDaemon::NoDaemon {
                detail: NoDaemonDetail::RequestOutcomeUnknown,
                ..
            })
        ),
        "{error:?}"
    );
    assert_eq!(received(connection, peer).await.len(), 2, "never resent");
}

#[tokio::test]
async fn an_ordinary_read_refusal_is_not_executed_and_keeps_the_lane() {
    let (_dir, config) = invented(true);
    for sent in unsure_refusals() {
        let context = format!("{:?}", sent.code);
        let replies = vec![err_reply(&sent), ok(&versioned_task_json())];
        let (mut connection, peer) = open(Project::pointed_by(&config), replies).await;
        let get = || args::TaskGetArgs { id: id("tsk_lane") };
        let refused = connection.request(get()).await;
        assert_eq!(not_executed_body(refused, &context), as_a_read(sent));
        connection
            .request(get())
            .await
            .expect("the lane is healthy");
        assert_eq!(received(connection, peer).await.len(), 3);
    }
}

#[tokio::test]
async fn selected_run_all_and_until_terminal_preserve_both_wire_routes() {
    for sqlite in [false, true] {
        let (_dir, config) = invented(sqlite);
        let project = if sqlite {
            Project::pointed_by(&config)
        } else {
            config.project().expect("the invented file project")
        };
        let mut task = task_json();
        task["status"] = json!("done");
        let replies = vec![
            ok(&json!({"tasks": [task], "exit_code": 0})),
            ok(&json!("all_done")),
            ok(&json!("has_failed")),
            ok(&json!("interrupted")),
        ];
        let (mut selected, ordinary_peer, dispatch_peer) = if sqlite {
            let (mut selected, ordinary_peer) = open(Project::pointed_by(&config), vec![]).await;
            let (client, peer) = tokio::io::duplex(4096);
            let peer = tokio::spawn(serve(peer, None, replies, Duration::ZERO));
            let dispatch =
                dispatch::DispatchSession::from_stream(project, client, config.caller, config.mode)
                    .await
                    .expect("open fake dispatch lane");
            let Lane::V3(lane) = &mut selected.0 else {
                panic!("pointed project selects v3");
            };
            lane.bind_dispatch(dispatch).expect("same fake daemon");
            (selected, ordinary_peer, Some(peer))
        } else {
            let (selected, peer) = open(project, replies).await;
            (selected, peer, None)
        };

        let outcome = match selected.dispatch_run_all().await.expect("send run-all") {
            dispatch::SelectedCall::File(call) => call.finish().await,
            dispatch::SelectedCall::Sqlite(call) => call.finish().await,
        }
        .expect("typed run-all result");
        assert_eq!(outcome.exit_code, 0);
        assert_eq!(outcome.tasks.len(), 1);
        assert_eq!(outcome.tasks[0].id, "tsk_lane");
        assert_eq!(outcome.tasks[0].status, orch_domain::TaskStatus::Done);

        for expected in [
            results::BatchResult::AllDone,
            results::BatchResult::HasFailed,
            results::BatchResult::Interrupted,
        ] {
            let result = match selected
                .dispatch_until_terminal()
                .await
                .expect("send batch")
            {
                dispatch::SelectedCall::File(call) => call.finish().await,
                dispatch::SelectedCall::Sqlite(call) => call.finish().await,
            }
            .expect("typed batch result");
            assert_eq!(result, expected);
        }

        let ordinary = received(selected, ordinary_peer).await;
        let frames = if let Some(peer) = dispatch_peer {
            assert_eq!(ordinary.len(), 1, "no requests on the ordinary lane");
            peer.await.expect("dispatch transport finishes")
        } else {
            ordinary
        };
        assert_eq!(
            hello_protocol(&frames),
            if sqlite {
                PROTOCOL
            } else {
                orch_proto::LOCAL_PROTOCOL
            }
        );
        assert_eq!(frames.len(), 5);
        for (index, op) in [
            "dispatch.run_all",
            "dispatch.until_terminal",
            "dispatch.until_terminal",
            "dispatch.until_terminal",
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(
                serde_json::from_slice::<Value>(&frames[index + 1]).expect("request frame"),
                json!({"id": index + 1, "req": { "op": op, "args": {} }})
            );
        }
    }
}

fn subscription_args() -> args::SubscribeArgs {
    args::SubscribeArgs {
        stores: orch_proto::bounded::BoundedVec::new(vec![orch_proto::frame::Store::Tasks])
            .expect("one store"),
        filter: None,
        bus: true,
    }
}

#[tokio::test(start_paused = true)]
async fn selected_sqlite_subscription_delivers_store_bus_and_resync_then_closes() {
    use crate::{SubscriptionEvent, SubscriptionResyncReason};
    use orch_proto::frame::{ChangeKind, Event, EventBody, EventFrame, Store};

    let (_dir, config) = invented(true);
    let (client, peer) = tokio::io::duplex(4096);
    let peer = tokio::spawn(async move {
        let (read, mut write) = tokio::io::split(peer);
        let mut read = FrameReader::new(BufReader::new(read));
        let hello: HelloFrame = read
            .read(MAX_HANDSHAKE_BYTES)
            .await
            .expect("read hello")
            .expect("hello");
        assert_eq!(hello.hello.protocol, PROTOCOL);
        let instance = id("subscription-instance");
        write_frame(
            &mut write,
            &HandshakeReply::welcome(Welcome {
                protocol: PROTOCOL,
                binary: hello.hello.binary,
                project_id: hello.hello.project_id,
                project_root: hello.hello.project_root,
                instance: instance.clone(),
                pid: 42,
                compatible: true,
                stop_state: None,
            }),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("write welcome");
        let request: Value = read
            .read(MAX_FRAME_BYTES)
            .await
            .expect("read subscribe")
            .expect("subscribe");
        assert_eq!(
            request,
            json!({"id":1,"req":{"op":"subscribe","args":{"stores":["tasks"],"filter":null,"bus":true}}})
        );
        let ack =
            json!({"id":1,"ok":{"subscription":7,"instance":instance,"seq":0},"commit_seq":80});
        write_frame(&mut write, &ack, MAX_FRAME_BYTES)
            .await
            .expect("write ack");
        let bodies = [
            (
                1,
                EventBody::Change {
                    store: Store::Tasks,
                    id: Some(id("tsk_invented")),
                    kind: ChangeKind::Updated,
                    commit_seq: 81,
                },
            ),
            (
                2,
                EventBody::Bus(Box::new(orch_domain::OrchestratorEvent::TaskAssigned {
                    task_id: "tsk_invented".into(),
                    agent_id: "agt_invented".into(),
                })),
            ),
            (
                4,
                EventBody::Change {
                    store: Store::Tasks,
                    id: None,
                    kind: ChangeKind::Updated,
                    commit_seq: 83,
                },
            ),
        ];
        for (seq, body) in bodies {
            write_frame(
                &mut write,
                &EventFrame {
                    ev: Event {
                        subscription: 7,
                        instance: instance.clone(),
                        seq,
                        body,
                    },
                },
                MAX_FRAME_BYTES,
            )
            .await
            .expect("write live event");
        }
        assert!(
            read.read_line(MAX_FRAME_BYTES)
                .await
                .expect("peer closes after gap")
                .is_none()
        );
    });
    let connection = Connection::from_stream(
        Project::pointed_by(&config),
        client,
        config.caller,
        config.mode,
    )
    .await
    .expect("select v3");
    let mut subscription = connection
        .into_subscription(subscription_args())
        .await
        .expect("subscribe");
    tokio::time::timeout(Duration::from_secs(2), async {
        assert_eq!(subscription.baseline_commit_seq(), 80);
        assert_eq!(
            subscription.next().await.expect("store change"),
            SubscriptionEvent::Change {
                seq: 1,
                store: Store::Tasks,
                id: Some(id("tsk_invented")),
                kind: ChangeKind::Updated,
                commit_seq: 81,
            }
        );
        assert_eq!(
            subscription.next().await.expect("bus event"),
            SubscriptionEvent::Bus {
                seq: 2,
                event: Box::new(orch_domain::OrchestratorEvent::TaskAssigned {
                    task_id: "tsk_invented".into(),
                    agent_id: "agt_invented".into(),
                }),
            }
        );
        assert_eq!(
            subscription.next().await.expect("sequence gap"),
            SubscriptionEvent::ResyncRequired {
                reason: SubscriptionResyncReason::SequenceGap {
                    expected: 3,
                    received: 4
                },
            }
        );
        assert_eq!(
            subscription.next().await,
            Err(crate::SubscriptionError::Ended)
        );
        peer.await.expect("the transport closed without replay");
    })
    .await
    .expect("all frames and EOF arrive");
}

#[tokio::test(start_paused = true)]
async fn selected_sqlite_subscription_refusal_timeout_and_unsubscribe_stay_on_one_session() {
    let (_dir, config) = invented(true);
    let project = || Project::pointed_by(&config);
    let refusal = ErrorBody::new(
        ErrorCode::ShuttingDown,
        "invented shutdown",
        Execution::NotExecuted,
    );
    let (connection, peer) = open(project(), vec![err_reply(&refusal)]).await;
    assert!(matches!(
        connection.into_subscription(subscription_args()).await,
        Err(ClientError::Remote(body)) if body == refusal
    ));
    assert_eq!(peer.await.expect("the refused peer closes").len(), 2);

    let (connection, peer) = open(project(), vec![STALL.into()]).await;
    let start = Instant::now();
    assert!(matches!(
        connection.into_subscription(subscription_args()).await,
        Err(ClientError::Connection(_))
    ));
    assert_eq!(
        start.elapsed(),
        orch_proto::handshake::STOP_COMPLETION_TIMEOUT
    );
    assert_eq!(peer.await.expect("the timed-out peer closes").len(), 2);

    let (connection, peer) = open(
        project(),
        vec![
            ok(&json!({"subscription":9,"instance":"fixture-instance","seq":0})),
            ok(&Value::Null),
        ],
    )
    .await;
    connection
        .into_subscription(subscription_args())
        .await
        .expect("subscribe")
        .unsubscribe()
        .await
        .expect("unsubscribe");
    let frames = peer.await.expect("the unsubscribed peer closes");
    assert_eq!(frames.len(), 3);
    assert_eq!(
        serde_json::from_slice::<Value>(&frames[2]).expect("unsubscribe frame"),
        json!({"id":2,"req":{"op":"unsubscribe","args":{"subscription":9}}})
    );
}
