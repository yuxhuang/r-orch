use super::*;
use crate::agent_change::isolated_project::{self, isolated_project_case};
use orch_proto::bounded::BoundedVec;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{ChangeKind, ResyncReason, Store};
use orch_proto::handshake::{
    CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, Reject, RejectCode,
};
use orch_proto::ndjson::{FrameReader, write_frame};
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, BufReader, DuplexStream, ReadHalf, WriteHalf};

const INSTANCE: &str = "fixture-instance";

fn id(text: &str) -> Id {
    Id::new(text).expect("an invented id")
}

fn caller() -> Caller {
    Caller {
        kind: CallerKind::Tui,
        agent_id: None,
        pid: None,
    }
}

/// An invented project, with or without its pointer.
fn invented(pointed: bool) -> (tempfile::TempDir, ClientConfig) {
    let dir = tempfile::tempdir().expect("an invented project");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(dir.path().join(".orchestry"))
        .expect("the state directory");
    if pointed {
        std::fs::write(dir.path().join(".orch-project"), "proj_watch_fixture\n")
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

/// A file project is only ever supplied by a harness: discovery refuses one.
fn project_of(dir: &tempfile::TempDir, config: &ClientConfig, pointed: bool) -> Project {
    if pointed {
        config.project().expect("a pointed project")
    } else {
        Project::discover(dir.path(), None).expect("an unpointed project")
    }
}

fn arguments() -> SubscribeArgs {
    SubscribeArgs {
        stores: BoundedVec::new(vec![Store::Tasks, Store::Runs]).expect("two stores"),
        filter: None,
        bus: true,
    }
}

/// The daemon's end of one connection, after the welcome.
struct Peer<S> {
    read: FrameReader<BufReader<ReadHalf<S>>>,
    write: WriteHalf<S>,
    hello: u32,
}

impl<S: AsyncRead + AsyncWrite + Send + Unpin> Peer<S> {
    async fn accept(stream: S, protocol: Option<u32>) -> Self {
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
            instance: id(INSTANCE),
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
        Self {
            read,
            write,
            hello: hello.hello.protocol,
        }
    }

    /// The next request line, or `None` once the client closed.
    async fn request(&mut self) -> Option<Vec<u8>> {
        tokio::time::timeout(Duration::from_secs(5), self.read.read_line(MAX_FRAME_BYTES))
            .await
            .expect("the client writes or closes")
            .ok()
            .flatten()
    }

    async fn line(&mut self, line: &str) {
        // A client that already gave up closes early; that is not a failure here.
        let _ = self.write.write_all(format!("{line}\n").as_bytes()).await;
    }

    async fn send(&mut self, value: &Value) {
        self.line(&value.to_string()).await;
    }
}

fn ack() -> Value {
    json!({"id": 1, "commit_seq": 90,
        "ok": {"subscription": 7, "instance": INSTANCE, "seq": 0}})
}

fn push(seq: u64, body: EventBody) -> Value {
    pushed(7, INSTANCE, seq, body)
}

fn pushed(subscription: u64, instance: &str, seq: u64, body: EventBody) -> Value {
    serde_json::to_value(EventFrame {
        ev: Event {
            subscription,
            instance: id(instance),
            seq,
            body,
        },
    })
    .expect("an event")
}

fn change(commit_seq: u64) -> EventBody {
    EventBody::Change {
        store: Store::Tasks,
        id: Some(id("tsk_watch")),
        kind: ChangeKind::Updated,
        commit_seq,
    }
}

fn bus() -> EventBody {
    EventBody::Bus(Box::new(orch_domain::OrchestratorEvent::TaskAssigned {
        task_id: "tsk_watch".into(),
        agent_id: "agt_watch".into(),
    }))
}

/// Subscribe over an in-memory stream to a peer that answers with `answer`.
/// Returns the peer and the request line it read.
async fn open(
    pointed: bool,
    answer: Vec<Value>,
) -> (
    Result<LaneSubscription, ClientError>,
    Peer<DuplexStream>,
    Vec<u8>,
) {
    let (dir, config) = invented(pointed);
    let project = project_of(&dir, &config, pointed);
    let (client, server) = tokio::io::duplex(1024 * 1024);
    let daemon = tokio::spawn(async move {
        let mut peer = Peer::accept(server, None).await;
        let request = peer.request().await.expect("a subscribe request");
        for value in &answer {
            peer.send(value).await;
        }
        (peer, request)
    });
    let observation =
        from_stream(project, client, caller(), SessionMode::Normal, arguments()).await;
    let (peer, request) = daemon.await.expect("the peer answers");
    (observation, peer, request)
}

/// [`open`], expecting the subscription to be accepted.
async fn watching(pointed: bool) -> (LaneSubscription, Peer<DuplexStream>) {
    let (observation, peer, _) = open(pointed, vec![ack()]).await;
    (observation.expect("subscribed"), peer)
}

/// Everything a handle yields until it ends.
async fn drain(observation: &mut LaneSubscription) -> (Vec<SubscriptionEvent>, SubscriptionError) {
    let mut seen = Vec::new();
    loop {
        match observation.next().await {
            Ok(event) => seen.push(event),
            Err(error) => return (seen, error),
        }
    }
}

isolated_project_case!(
    a_pointed_project_is_observed_on_protocol_3,
    isolated_a_pointed_project_is_observed_on_protocol_3,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_a_pointed_project_is_observed_on_protocol_3() {
    isolated_project::create_discovery_run();
    let (observation, mut peer, request) = open(true, vec![ack()]).await;
    let mut observation = observation.expect("subscribed");
    assert_eq!(peer.hello, PROTOCOL);
    let frame = RequestFrame3::decode(&request).expect("a protocol-3 request");
    assert_eq!(frame.req, Request::Subscribe(arguments()));
    assert!(frame.key.is_none() && frame.expected_revision.is_none() && frame.page.is_none());
    assert_eq!(observation.protocol(), Protocol::V3);
    assert_eq!(observation.subscription(), 7);
    assert_eq!(observation.instance(), &id(INSTANCE));
    assert_eq!(observation.baseline_commit_seq(), 90);

    peer.send(&push(1, change(91))).await;
    peer.send(&push(2, bus())).await;
    assert!(matches!(
        observation.next().await.expect("a change"),
        SubscriptionEvent::Change {
            seq: 1,
            commit_seq: 91,
            ..
        }
    ));
    assert!(matches!(
        observation.next().await.expect("a bus event"),
        SubscriptionEvent::Bus { seq: 2, .. }
    ));

    // An event already in flight is discarded; only the acknowledgement ends it.
    peer.send(&push(3, change(92))).await;
    let daemon = tokio::spawn(async move {
        let request = peer.request().await.expect("an unsubscribe request");
        peer.send(&push(4, change(93))).await;
        peer.send(&json!({"id": 2, "commit_seq": 93, "ok": null}))
            .await;
        assert!(peer.request().await.is_none(), "the connection is closed");
        request
    });
    observation.unsubscribe().await.expect("acknowledged");
    let request = daemon.await.expect("the peer finishes");
    let frame = RequestFrame3::decode(&request).expect("a protocol-3 request");
    assert_eq!(
        frame.req,
        Request::Unsubscribe(UnsubscribeArgs { subscription: 7 })
    );
    assert!(frame.key.is_none() && frame.expected_revision.is_none());
}

isolated_project_case!(
    both_protocols_observe_alike,
    isolated_both_protocols_observe_alike,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_both_protocols_observe_alike() {
    isolated_project::create_discovery_run();
    let resync = EventBody::Resync {
        reason: ResyncReason::Lagged,
    };
    let scripts = [
        vec![
            push(1, change(91)),
            push(2, bus()),
            push(3, resync),
            push(4, change(92)),
        ],
        vec![push(1, change(91)), push(3, change(92))],
        vec![pushed(7, "another-instance", 1, change(91))],
        vec![pushed(8, INSTANCE, 1, change(91))],
        vec![json!({"id": 1, "commit_seq": 91, "ok": null})],
        vec![json!({"surprise": true})],
    ];
    for script in scripts {
        let mut outcomes = Vec::new();
        for pointed in [false, true] {
            let (mut observation, mut peer) = watching(pointed).await;
            for value in &script {
                peer.send(value).await;
            }
            outcomes.push(drain(&mut observation).await);
        }
        assert_eq!(outcomes[0], outcomes[1], "{script:?}");
        let ended = &outcomes[0].1;
        assert!(
            matches!(
                ended,
                SubscriptionError::Ended | SubscriptionError::InvalidFrame
            ),
            "{script:?}: {ended:?}"
        );
    }

    // A lost connection, seen by a read and by an unsubscribe.
    for pointed in [false, true] {
        let (mut observation, peer) = watching(pointed).await;
        drop(peer);
        assert_eq!(
            drain(&mut observation).await,
            (Vec::new(), SubscriptionError::TransportClosed)
        );
        assert_eq!(
            observation.unsubscribe().await,
            Err(SubscriptionError::Ended)
        );

        let (observation, mut peer) = watching(pointed).await;
        let daemon = tokio::spawn(async move {
            peer.request().await.expect("an unsubscribe request");
        });
        let lost = observation.unsubscribe().await;
        daemon.await.expect("the peer finishes");
        assert_eq!(lost, Err(SubscriptionError::TransportClosed));

        let (observation, mut peer) = watching(pointed).await;
        let refusal = ErrorBody::new(ErrorCode::General, "invented", Execution::NotExecuted);
        let reply = json!({"id": 2, "err": refusal});
        let daemon = tokio::spawn(async move {
            peer.request().await.expect("an unsubscribe request");
            peer.send(&reply).await;
            peer
        });
        let refused = observation.unsubscribe().await;
        daemon.await.expect("the peer finishes");
        assert_eq!(
            refused,
            Err(SubscriptionError::Remote(Box::new(refusal.clone())))
        );
    }
}

isolated_project_case!(
    an_unacknowledged_subscription_is_refused,
    isolated_an_unacknowledged_subscription_is_refused,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_an_unacknowledged_subscription_is_refused() {
    isolated_project::create_discovery_run();
    let refusal = ErrorBody::new(ErrorCode::Overloaded, "invented", Execution::NotExecuted);
    for pointed in [false, true] {
        let (observation, _, _) = open(pointed, vec![json!({"id": 1, "err": refusal})]).await;
        let error = observation.err().expect("refused");
        assert!(
            matches!(&error, ClientError::Remote(body) if *body == refusal),
            "{error:?}"
        );
    }

    let with = |member: &str, value: Value| {
        let mut reply = ack();
        reply["ok"][member] = value;
        reply
    };
    let mut wrong_id = ack();
    wrong_id["id"] = json!(9);
    let mut replayed = ack();
    replayed["replayed"] = json!(true);
    let unusable = [
        with("instance", json!("another-instance")),
        with("subscription", json!(0)),
        with("seq", json!(1)),
        wrong_id,
        replayed,
        push(1, change(91)),
    ];
    for reply in unusable {
        // Protocol 2 has no `replayed`; every other reply is refused alike.
        let protocols: &[bool] = if reply.get("replayed").is_some() {
            &[true]
        } else {
            &[false, true]
        };
        for &pointed in protocols {
            let (observation, _, _) = open(pointed, vec![reply.clone()]).await;
            let error = observation.err().expect("not subscribed");
            assert!(
                matches!(error, ClientError::Connection(_)),
                "{reply}: {error:?}"
            );
            assert_eq!(error.exit_code(), 7, "{reply}");
        }
    }

    // No reply at all.
    for pointed in [false, true] {
        let (dir, config) = invented(pointed);
        let project = project_of(&dir, &config, pointed);
        let (client, server) = tokio::io::duplex(1024 * 1024);
        let daemon = tokio::spawn(async move {
            let mut peer = Peer::accept(server, None).await;
            peer.request().await.expect("a subscribe request");
        });
        let observation =
            from_stream(project, client, caller(), SessionMode::Normal, arguments()).await;
        daemon.await.expect("the peer finishes");
        assert_eq!(observation.err().expect("lost").exit_code(), 7);
    }
}

isolated_project_case!(
    a_protocol_3_observation_is_bounded_and_cancellation_safe,
    isolated_a_protocol_3_observation_is_bounded_and_cancellation_safe,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_a_protocol_3_observation_is_bounded_and_cancellation_safe() {
    isolated_project::create_discovery_run();

    // A read cancelled in the middle of a frame loses no byte of it.
    let (mut observation, mut peer) = watching(true).await;
    let line = format!("{}\n", push(1, change(91)));
    let (head, tail) = line.split_at(line.len() / 2);
    peer.write.write_all(head.as_bytes()).await.expect("half");
    let cancelled = tokio::time::timeout(Duration::from_millis(50), observation.next()).await;
    assert!(cancelled.is_err(), "no whole frame yet");
    peer.write.write_all(tail.as_bytes()).await.expect("rest");
    assert!(matches!(
        observation.next().await.expect("the whole event"),
        SubscriptionEvent::Change { seq: 1, .. }
    ));

    // Dropping the handle closes the connection and asks for nothing.
    drop(observation);
    assert!(peer.request().await.is_none(), "closed without a request");

    // One event more than the queue holds: resync, then the end.
    let (mut observation, mut peer) = watching(true).await;
    for seq in 1..=limits::MAX_QUEUED_EVENTS_PER_SUBSCRIPTION as u64 + 1 {
        peer.send(&push(seq, change(90 + seq))).await;
    }
    assert!(peer.request().await.is_none(), "the overflow closes it");
    assert_eq!(
        observation.next().await,
        Ok(SubscriptionEvent::ResyncRequired {
            reason: SubscriptionResyncReason::BufferOverflow
        })
    );
    assert_eq!(observation.next().await, Err(SubscriptionError::Ended));
}

isolated_project_case!(
    the_project_socket_is_observed_on_protocol_3_after_busy,
    isolated_the_project_socket_is_observed_on_protocol_3_after_busy,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_the_project_socket_is_observed_on_protocol_3_after_busy() {
    isolated_project::create_discovery_run();
    let (dir, mut config) = invented(true);
    let socket = dir.path().join("s");
    let listener = tokio::net::UnixListener::bind(&socket).expect("bind a private socket");
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))
        .expect("make the socket private");
    config.socket = Some(socket);

    let daemon = tokio::spawn(async move {
        // Busy once, then welcomed and subscribed.
        let (stream, _) = listener.accept().await.expect("a first dial");
        let (read, mut write) = tokio::io::split(stream);
        let mut read = FrameReader::new(BufReader::new(read));
        read.read_line(MAX_HANDSHAKE_BYTES).await.expect("a hello");
        let busy = Reject {
            code: RejectCode::Busy,
            message: orch_proto::bounded::BoundedString::new("busy").expect("it fits"),
            sessions: Some(1),
            cap: Some(1),
            project_root: None,
        };
        write_frame(
            &mut write,
            &HandshakeReply::reject(busy),
            MAX_HANDSHAKE_BYTES,
        )
        .await
        .expect("reject");
        let (stream, _) = listener.accept().await.expect("a second dial");
        let mut peer = Peer::accept(stream, None).await;
        peer.request().await.expect("a subscribe request");
        peer.send(&ack()).await;

        // A daemon that answers the pointed project on protocol 2.
        let (stream, _) = listener.accept().await.expect("a third dial");
        let mut old = Peer::accept(stream, Some(orch_proto::LOCAL_PROTOCOL)).await;
        assert!(old.request().await.is_none(), "nothing is asked of it");
        (peer.hello, old.hello, listener)
    });

    let observation = subscribe(&config, arguments())
        .await
        .expect("subscribed after busy");
    assert_eq!(observation.protocol(), Protocol::V3);
    let skew = subscribe(&config, arguments())
        .await
        .err()
        .expect("a version skew");
    assert_eq!(skew.exit_code(), 7, "{skew:?}");
    let (first, second, listener) = daemon.await.expect("the peer finishes");
    assert_eq!((first, second), (PROTOCOL, PROTOCOL), "never downgraded");
    let again = tokio::time::timeout(Duration::from_millis(100), listener.accept()).await;
    assert!(again.is_err(), "no further dial");
}

isolated_project_case!(
    a_file_project_subscribes_byte_for_byte_as_before,
    isolated_a_file_project_subscribes_byte_for_byte_as_before,
    false
);

#[tokio::test]
#[ignore = "child entry, selected by the isolated fixture parent"]
async fn isolated_a_file_project_subscribes_byte_for_byte_as_before() {
    isolated_project::create_discovery_run();
    let (dir, _) = invented(false);
    let project = || Project::discover(dir.path(), None).expect("an unpointed project");
    let mut sent = Vec::new();
    for through_lane in [true, false] {
        let (client, server) = tokio::io::duplex(1024 * 1024);
        let daemon = tokio::spawn(async move {
            let mut peer = Peer::accept(server, None).await;
            let subscribe = peer.request().await.expect("a subscribe request");
            peer.send(&ack()).await;
            let unsubscribe = peer.request().await.expect("an unsubscribe request");
            peer.send(&json!({"id": 2, "commit_seq": 90, "ok": null}))
                .await;
            (peer.hello, subscribe, unsubscribe)
        });
        if through_lane {
            let observation = from_stream(
                project(),
                client,
                caller(),
                SessionMode::Normal,
                arguments(),
            )
            .await
            .expect("subscribed");
            assert_eq!(observation.protocol(), Protocol::V2);
            observation.unsubscribe().await.expect("acknowledged");
        } else {
            Client::from_stream(project(), client, caller(), SessionMode::Normal)
                .await
                .expect("the protocol-2 client")
                .into_subscription(arguments())
                .await
                .expect("subscribed")
                .unsubscribe()
                .await
                .expect("acknowledged");
        }
        sent.push(daemon.await.expect("the peer finishes"));
    }
    assert_eq!(sent[0], sent[1]);
    assert_eq!(sent[0].0, orch_proto::LOCAL_PROTOCOL);
}

/// The dashboard's pump is spawned, so these must be `Send`. The futures are
/// only built, never polled.
#[allow(dead_code, reason = "built, never called: it only has to compile")]
fn an_observation_can_cross_threads(
    config: &ClientConfig,
    mut observation: LaneSubscription,
    other: LaneSubscription,
) {
    fn assert_send<T: Send>(_: T) {}
    assert_send(subscribe(config, arguments()));
    assert_send(observation.next());
    assert_send(other.unsubscribe());
}
