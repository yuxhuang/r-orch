use super::*;
use orch_proto::frame::PartKind;
use orch_proto::handshake::{Caller, CallerKind, SessionMode};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;

/// Requests that are lost, or held until the test releases them.
#[derive(Default)]
struct Fake {
    lose: bool,
    release: Option<oneshot::Receiver<()>>,
    accepted: Option<oneshot::Sender<()>>,
    retired: Option<oneshot::Sender<()>>,
}

impl Requests for Fake {
    fn accept(&mut self, frame: RequestFrame3) -> Work {
        let lose = self.lose;
        let release = self.release.take();
        if let Some(accepted) = self.accepted.take() {
            accepted.send(()).expect("the test waits for the request");
        }
        Box::pin(async move {
            assert!(!lose, "an invented lost request");
            if let Some(release) = release {
                release.await.expect("the test releases the request");
            }
            Answer::Change(format!("{{\"id\":{}}}\n", frame.id.0.get()).into_bytes())
        })
    }

    fn retire(&mut self) {
        if let Some(retired) = self.retired.take() {
            retired.send(()).expect("the test waits for the teardown");
        }
    }
}

fn channel() -> Channel {
    let session = Session {
        caller: Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    };
    let peer = Peer {
        uid: None,
        pid: None,
    };
    open(session, peer).1
}

const WITHIN: Duration = Duration::from_secs(30);

#[tokio::test]
async fn a_lost_request_is_answered_with_what_is_known_of_it() {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (_drain, draining) = watch::channel(false);
    let mut fake = Fake {
        lose: true,
        ..Fake::default()
    };
    let serving = channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut fake,
    );
    let asking = async {
        let mut lines = BufReader::new(from_daemon).lines();
        for (id, frame, execution) in [
            (
                1,
                r#"{"id":1,"req":{"op":"task.list","args":{}}}"#,
                "not_executed",
            ),
            (
                2,
                r#"{"id":2,"req":{"op":"context.set","args":{"key":"invented","value":"example"}}}"#,
                "unknown",
            ),
        ] {
            to_daemon
                .write_all(format!("{frame}\n").as_bytes())
                .await
                .expect("the frame fits the pipe");
            let line = lines
                .next_line()
                .await
                .expect("the reply is readable")
                .expect("a lost request is still answered");
            let reply: Value = serde_json::from_str(&line).expect("a reply line is JSON");
            assert_eq!(reply["id"], id, "{reply}");
            assert_eq!(reply["err"]["code"], "general", "{reply}");
            assert_eq!(reply["err"]["execution"], execution, "{reply}");
        }
        to_daemon.shutdown().await.expect("the peer closes");
        assert_eq!(
            lines.next_line().await.expect("the stream is readable"),
            None,
            "one reply for each request"
        );
    };
    tokio::time::timeout(WITHIN, async { tokio::join!(serving, asking) })
        .await
        .expect("the connection ends");
}

/// A launch that reports one event, then holds its result until released. As
/// for the daemon's requests, a request given no part channel reports nothing.
struct Launching {
    release: Option<oneshot::Receiver<()>>,
    lose: bool,
}

impl Requests for Launching {
    fn accept(&mut self, frame: RequestFrame3) -> Work {
        let line = format!("{{\"id\":{}}}\n", frame.id.0.get());
        Box::pin(std::future::ready(Answer::Change(line.into_bytes())))
    }

    fn accept_with_parts(&mut self, frame: RequestFrame3, parts: mpsc::Sender<Part>) -> Work {
        let release = self.release.take().expect("the peer launches once");
        let lose = self.lose;
        Box::pin(async move {
            let data = serde_json::value::RawValue::from_string("{}".to_owned())
                .expect("an invented event");
            let part = Part {
                n: 0,
                kind: PartKind::Event,
                data,
            };
            parts.send(part).await.expect("the request is observed");
            release.await.expect("the test releases the request");
            assert!(!lose, "an invented lost request");
            Answer::Change(format!("{{\"id\":{}}}\n", frame.id.0.get()).into_bytes())
        })
    }

    fn retire(&mut self) {}
}

#[tokio::test]
async fn a_task_launch_is_confirmed_before_its_one_final_reply() {
    let frames: [&[u8]; 2] = [
        b"{\"id\":1,\"req\":{\"op\":\"dispatch.run_task\",\"args\":{\"task_id\":\"tsk_live\"}}}\n",
        b"{\"id\":1,\"req\":{\"op\":\"dispatch.run_all\",\"args\":{}}}\n",
    ];
    for (frame, lose) in frames.into_iter().flat_map(|f| [(f, false), (f, true)]) {
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let (release, held) = oneshot::channel();
        let mut launching = Launching {
            release: Some(held),
            lose,
        };
        let serving = channel().serve(
            FrameReader::new(BufReader::new(read)),
            write,
            draining,
            &mut launching,
        );
        let asking = async {
            to_daemon
                .write_all(frame)
                .await
                .expect("the frame fits the pipe");
            let mut lines = BufReader::new(from_daemon).lines();
            let line = lines
                .next_line()
                .await
                .expect("the event is readable")
                .expect("an event while the launch is unfinished");
            let event: Value = serde_json::from_str(&line).expect("a part line is JSON");
            assert_eq!(event["id"], 1, "{event}");
            assert_eq!(event["part"]["n"], 0, "{event}");
            assert_eq!(event["part"]["kind"], "event", "{event}");
            release.send(()).expect("the launch is still held");
            let line = lines
                .next_line()
                .await
                .expect("the reply is readable")
                .expect("a final reply");
            let reply: Value = serde_json::from_str(&line).expect("a reply line is JSON");
            assert_eq!(reply["id"], 1, "{reply}");
            if lose {
                // The launch was reported, then its task was lost.
                assert_eq!(reply["err"]["code"], "general", "{reply}");
                assert_eq!(reply["err"]["execution"], "unknown", "{reply}");
            } else {
                assert_eq!(line, r#"{"id":1}"#);
            }
            to_daemon.shutdown().await.expect("the peer closes");
            assert_eq!(
                lines.next_line().await.expect("the stream is readable"),
                None,
                "one final reply"
            );
        };
        tokio::time::timeout(WITHIN, async { tokio::join!(serving, asking) })
            .await
            .expect("the connection ends");
    }
}

#[tokio::test]
async fn a_stop_retires_the_requests_and_still_delivers_an_accepted_answer() {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (drain, draining) = watch::channel(false);
    let (release, held) = oneshot::channel();
    let (accepted, taken) = oneshot::channel();
    let (retired, torn_down) = oneshot::channel();
    let mut fake = Fake {
        lose: false,
        release: Some(held),
        accepted: Some(accepted),
        retired: Some(retired),
    };
    let serving = channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut fake,
    );
    let stopping = async {
        to_daemon
            .write_all(
                b"{\"id\":1,\"req\":{\"op\":\"context.set\",\"args\":{\"key\":\"invented\",\"value\":\"example\"}}}\n",
            )
            .await
            .expect("the frame fits the pipe");
        taken.await.expect("the request is accepted");
        drain.send(true).expect("the connection watches the stop");
        torn_down.await.expect("the requests are retired");
        let mut lines = BufReader::new(from_daemon).lines();
        to_daemon
            .write_all(b"{\"id\":2,\"req\":{\"op\":\"task.list\",\"args\":{}}}\n")
            .await
            .expect("the frame fits the pipe");
        let line = lines
            .next_line()
            .await
            .expect("the reply is readable")
            .expect("a request after admission closed is answered");
        let refused: Value = serde_json::from_str(&line).expect("a reply line is JSON");
        assert_eq!(refused["id"], 2, "{refused}");
        assert_eq!(refused["err"]["code"], "shutting_down", "{refused}");
        assert_eq!(refused["err"]["execution"], "not_executed", "{refused}");
        release
            .send(())
            .expect("the accepted request is still held");
        let line = lines
            .next_line()
            .await
            .expect("the reply is readable")
            .expect("the accepted request is answered before the end");
        assert_eq!(line, r#"{"id":1}"#);
        assert!(
            lines
                .next_line()
                .await
                .expect("the stream is readable")
                .is_none()
        );
    };
    tokio::time::timeout(WITHIN, async { tokio::join!(serving, stopping) })
        .await
        .expect("the connection ends");
}

#[tokio::test]
async fn a_peer_that_leaves_retires_the_work_in_progress() {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (_drain, draining) = watch::channel(false);
    let (release, held) = oneshot::channel();
    let (accepted, taken) = oneshot::channel();
    let (retired, torn_down) = oneshot::channel();
    let mut fake = Fake {
        lose: false,
        release: Some(held),
        accepted: Some(accepted),
        retired: Some(retired),
    };
    let serving = channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut fake,
    );
    let leaving = async {
        to_daemon
            .write_all(
                b"{\"id\":1,\"req\":{\"op\":\"context.set\",\"args\":{\"key\":\"invented\",\"value\":\"example\"}}}\n",
            )
            .await
            .expect("the frame fits the pipe");
        taken.await.expect("the request is accepted");
        to_daemon
            .shutdown()
            .await
            .expect("the peer closes its side");
        torn_down.await.expect("the requests are retired");
        release
            .send(())
            .expect("the accepted request is still held");
        let mut lines = BufReader::new(from_daemon).lines();
        assert_eq!(
            lines.next_line().await.expect("the stream is readable"),
            Some(r#"{"id":1}"#.to_owned())
        );
        assert_eq!(
            lines.next_line().await.expect("the stream is readable"),
            None
        );
    };
    tokio::time::timeout(WITHIN, async { tokio::join!(serving, leaving) })
        .await
        .expect("the connection ends");
}

#[tokio::test]
async fn a_dropped_connection_closes_its_socket_while_the_peer_is_idle() {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (_drain, draining) = watch::channel(false);
    let mut fake = Fake::default();
    let mut lines = BufReader::new(from_daemon).lines();
    {
        let serving = channel().serve(
            FrameReader::new(BufReader::new(read)),
            write,
            draining,
            &mut fake,
        );
        // One answered request shows that both I/O tasks are running.
        let asking = async {
            to_daemon
                .write_all(b"{\"id\":1,\"req\":{\"op\":\"task.list\",\"args\":{}}}\n")
                .await
                .expect("the frame fits the pipe");
            lines.next_line().await.expect("the reply is readable")
        };
        tokio::time::timeout(WITHIN, async {
            tokio::select! {
                () = serving => unreachable!("the peer is still there"),
                line = asking => assert!(line.is_some()),
            }
        })
        .await
        .expect("the request is answered");
    }
    // Writes succeed for as long as anything still holds the daemon's side.
    // The bytes stay far below the frame bound, at which a reader left behind
    // would give up and close it by itself.
    let mut closed = false;
    for _ in 0..1000 {
        tokio::task::yield_now().await;
        if to_daemon.write_all(b" ").await.is_err() {
            closed = true;
            break;
        }
    }
    assert!(closed, "the daemon's side of the socket is still held");
}

/// Every field of every event, at every level, of the current thread.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<String>>>);

impl tracing::Subscriber for Captured {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }

    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={value:?};", field.name()));
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0
            .lock()
            .expect("the fixture log is uncontended")
            .push(fields.0);
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

/// Answers a change with a refusal whose text must not reach a log.
struct Refusal;

impl Requests for Refusal {
    fn accept(&mut self, frame: RequestFrame3) -> Work {
        let line = format!(
            "{{\"id\":{},\"err\":{{\"code\":\"conflict\",\"message\":\"canary-message\",\"execution\":\"not_executed\"}}}}\n",
            frame.id.0.get()
        );
        Box::pin(std::future::ready(Answer::Change(line.into_bytes())))
    }

    fn retire(&mut self) {}
}

#[tokio::test]
async fn a_request_logs_its_classes_and_none_of_its_text() {
    let captured = Captured::default();
    let _logging = tracing::subscriber::set_default(captured.clone());
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (_drain, draining) = watch::channel(false);
    let mut refusal = Refusal;
    let serving = channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut refusal,
    );
    let asking = async {
        to_daemon
            .write_all(
                b"{\"id\":7,\"req\":{\"op\":\"context.set\",\"args\":{\"key\":\"invented\",\"value\":\"canary-value\"}}}\n",
            )
            .await
            .expect("the frame fits the pipe");
        let mut lines = BufReader::new(from_daemon).lines();
        lines.next_line().await.expect("the reply is readable");
        to_daemon.shutdown().await.expect("the peer closes");
    };
    tokio::time::timeout(WITHIN, async { tokio::join!(serving, asking) })
        .await
        .expect("the connection ends");

    let logged = captured.0.lock().expect("the fixture log is uncontended");
    let ends: Vec<&String> = logged
        .iter()
        .filter(|line| line.contains(r#"op="context.set""#))
        .collect();
    assert_eq!(ends.len(), 1, "{logged:?}");
    for field in [
        "id=7;",
        "code=Conflict;",
        "execution=NotExecuted;",
        "elapsed_ms=",
    ] {
        assert!(ends[0].contains(field), "{field}: {}", ends[0]);
    }
    assert!(
        logged.iter().all(|line| !line.contains("canary")),
        "{logged:?}"
    );
}

/// Holds its first request until released, and counts what it is handed.
struct Held {
    release: Option<oneshot::Receiver<()>>,
    accepted: Option<oneshot::Sender<()>>,
    admitted: usize,
}

impl Requests for Held {
    fn accept(&mut self, frame: RequestFrame3) -> Work {
        self.admitted += 1;
        let release = self.release.take();
        if let Some(accepted) = self.accepted.take() {
            accepted.send(()).expect("the test waits for the request");
        }
        Box::pin(async move {
            if let Some(release) = release {
                release.await.expect("the test releases the request");
            }
            Answer::Change(format!("{{\"id\":{}}}\n", frame.id.0.get()).into_bytes())
        })
    }

    fn retire(&mut self) {}
}

/// What a test does with a stopping connection whose peer never reads.
#[derive(Clone, Copy, PartialEq)]
enum Stalled {
    /// Send more requests to refuse than the output can queue.
    Refusals,
    /// Release the accepted request, so that its reply blocks the writer.
    Reply,
    /// Stop only after the peer closed its side.
    AfterThePeerLeft,
}

/// Serve one held request of a peer that reads nothing, stop, and give the time
/// from the stop to the end of the connection.
async fn stop_to_end(stalled: Stalled) -> Duration {
    let (mut to_daemon, read) = tokio::io::duplex(64 * 1024);
    // Too small for one reply line, and nothing reads it.
    let (write, _unread) = tokio::io::duplex(4);
    let (drain, draining) = watch::channel(false);
    let (release, held) = oneshot::channel();
    let (accepted, taken) = oneshot::channel();
    let mut requests = Held {
        release: Some(held),
        accepted: Some(accepted),
        admitted: 0,
    };
    let serving = channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut requests,
    );
    let stopping = async {
        let list =
            |id: u32| format!("{{\"id\":{id},\"req\":{{\"op\":\"task.list\",\"args\":{{}}}}}}\n");
        to_daemon
            .write_all(list(1).as_bytes())
            .await
            .expect("the frame fits the pipe");
        taken.await.expect("the request is accepted");
        if stalled == Stalled::AfterThePeerLeft {
            to_daemon
                .shutdown()
                .await
                .expect("the peer closes its side");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let stopped = Instant::now();
        drain.send(true).expect("the connection watches the stop");
        // Late in the bound, so that a bound that restarts here ends late.
        tokio::time::sleep(Duration::from_secs(4)).await;
        let mut release = Some(release);
        match stalled {
            Stalled::Refusals => {
                // The output queue holds 64 lines.
                for id in 2..=100 {
                    to_daemon
                        .write_all(list(id).as_bytes())
                        .await
                        .expect("the frame fits the pipe");
                }
            }
            Stalled::Reply => release
                .take()
                .expect("released once")
                .send(())
                .expect("the accepted request is still held"),
            Stalled::AfterThePeerLeft => {}
        }
        // The sender outlives the connection: the request stays held.
        (stopped, release)
    };
    let ending = async {
        serving.await;
        Instant::now()
    };
    let ((stopped, _held), ended) =
        tokio::time::timeout(WITHIN, async { tokio::join!(stopping, ending) })
            .await
            .expect("the connection ends");
    assert_eq!(requests.admitted, 1, "a stop admits nothing more");
    ended - stopped
}

/// Timer rounding on the paused clock.
const SLACK: Duration = Duration::from_millis(100);

#[tokio::test(start_paused = true)]
async fn a_stop_bounds_refusals_that_find_no_room_in_the_output() {
    let took = stop_to_end(Stalled::Refusals).await;
    assert!(
        took >= DRAIN_TIMEOUT && took < DRAIN_TIMEOUT + SLACK,
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stop_bounds_an_accepted_reply_the_peer_does_not_read() {
    let took = stop_to_end(Stalled::Reply).await;
    assert!(
        took >= DRAIN_TIMEOUT && took < DRAIN_TIMEOUT + SLACK,
        "{took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stop_bounds_a_connection_already_ending_because_its_peer_left() {
    let took = stop_to_end(Stalled::AfterThePeerLeft).await;
    assert!(
        took >= DRAIN_TIMEOUT && took < DRAIN_TIMEOUT + SLACK,
        "{took:?}"
    );
}

/// One request answered with a result that holds the only permit of a budget.
struct Charged(Option<ReadReply>);

impl Requests for Charged {
    fn accept(&mut self, _frame: RequestFrame3) -> Work {
        panic!("the peer asks only for a database query");
    }

    fn accept_db(&mut self, frame: DbFrame) -> Work {
        assert!(matches!(frame, DbFrame::Query(_)));
        let reply = self.0.take().expect("the peer asks once");
        Box::pin(std::future::ready(Answer::Read(Ok(reply))))
    }

    fn retire(&mut self) {}
}

/// How the delivery of a charged result ends.
#[derive(Clone, Copy, Debug)]
enum Delivery {
    /// The peer reads every line.
    Read,
    /// The peer closes, so the writer fails.
    PeerLeft,
    /// The daemon stops while the peer reads nothing more.
    Stopped,
    /// The connection's future is dropped.
    Dropped,
}

/// Serve a result of several lines to a peer that takes it slowly, and end the
/// delivery as `end` says. The permit must be held until then and come back once.
async fn deliver(end: Delivery) {
    let budget = Arc::new(tokio::sync::Semaphore::new(1));
    let charge = Arc::clone(&budget)
        .try_acquire_owned()
        .expect("an unused budget");
    let body = format!("\"{}\"", "a".repeat(5 * limits::MAX_CHUNK_BYTES));
    let body = serde_json::value::RawValue::from_string(body).expect("an invented result");
    let id = serde_json::from_str("1").expect("a request id");
    let frame = orch_proto::v3::response::OkFrame3::applied(id, body, 0);
    let reply = ReadReply::new(frame, || "invented".into())
        .expect("within the transport bound")
        .with_charge(Some(charge));
    let lines: Vec<_> = reply.lines().collect();
    assert!(lines.len() > 2, "a streamed result: {}", lines.len());
    let mut requests = Charged(Some(reply));

    let (mut to_daemon, read) = tokio::io::duplex(4096);
    let (write, from_daemon) = tokio::io::duplex(64);
    let (drain, draining) = watch::channel(false);
    let serving = channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut requests,
    );
    let held = Arc::clone(&budget);
    let peer = async move {
        to_daemon
            .write_all(
                b"{\"id\":1,\"req\":{\"op\":\"db.query\",\"args\":{\"statement\":\"SELECT 1\"}}}\n",
            )
            .await
            .expect("send the request");
        let mut from_daemon = BufReader::new(from_daemon);
        // Delivery has begun and cannot finish: the pipe is far smaller.
        let mut first = [0; 1];
        tokio::io::AsyncReadExt::read_exact(&mut from_daemon, &mut first)
            .await
            .expect("the first byte of the result");
        assert_eq!(held.available_permits(), 0, "{end:?}");
        (from_daemon, to_daemon, first[0])
    };

    match end {
        Delivery::Dropped => {
            let _unread = tokio::select! {
                () = serving => panic!("the connection waits for its peer"),
                unread = peer => unread,
            };
        }
        _ => {
            let ending = async {
                let (mut from_daemon, mut to_daemon, first) = peer.await;
                match end {
                    Delivery::Read => {
                        let mut line = vec![first];
                        for expected in lines {
                            from_daemon
                                .read_until(b'\n', &mut line)
                                .await
                                .expect("a line of the result");
                            assert_eq!(line, expected);
                            line.clear();
                        }
                        to_daemon.shutdown().await.expect("close the client");
                    }
                    Delivery::PeerLeft => drop((from_daemon, to_daemon)),
                    Delivery::Stopped => {
                        drain.send(true).expect("the connection watches the stop");
                        // The peer stays, and reads nothing.
                        released_once(&budget).await;
                    }
                    Delivery::Dropped => unreachable!("handled above"),
                }
            };
            tokio::time::timeout(WITHIN, async { tokio::join!(serving, ending) })
                .await
                .expect("the connection ends");
        }
    }
    released_once(&budget).await;
}

async fn released_once(budget: &tokio::sync::Semaphore) {
    let permit = tokio::time::timeout(WITHIN, budget.acquire())
        .await
        .expect("the result's room is given back")
        .expect("the budget stays open");
    drop(permit);
    assert_eq!(budget.available_permits(), 1);
}

#[tokio::test]
async fn a_result_holds_its_room_until_the_peer_has_read_it() {
    deliver(Delivery::Read).await;
}

#[tokio::test]
async fn a_writer_that_fails_gives_the_room_back() {
    deliver(Delivery::PeerLeft).await;
}

#[tokio::test(start_paused = true)]
async fn a_stop_that_discards_a_result_gives_the_room_back() {
    deliver(Delivery::Stopped).await;
}

#[tokio::test]
async fn a_dropped_connection_gives_the_room_back() {
    deliver(Delivery::Dropped).await;
}

/// One request held past the ordinary drain bound of a stopping connection,
/// and what the client then reads.
async fn held_past_the_drain_bound(request: &str) -> Option<String> {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (drain, draining) = watch::channel(false);
    let (release, held) = oneshot::channel();
    let (accepted, taken) = oneshot::channel();
    let mut fake = Fake {
        release: Some(held),
        accepted: Some(accepted),
        ..Fake::default()
    };
    let serving = channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut fake,
    );
    let stopping = async {
        to_daemon
            .write_all(format!("{request}\n").as_bytes())
            .await
            .expect("the frame fits the pipe");
        taken.await.expect("the request is accepted");
        drain.send(true).expect("the connection watches the stop");
        tokio::time::sleep(DRAIN_TIMEOUT * 3).await;
        release
            .send(())
            .expect("the accepted request is still held");
        BufReader::new(from_daemon)
            .lines()
            .next_line()
            .await
            .expect("the stream is readable")
    };
    tokio::time::timeout(WITHIN, async { tokio::join!(serving, stopping) })
        .await
        .expect("the connection ends")
        .1
}

#[tokio::test(start_paused = true)]
async fn the_answer_of_a_session_stop_outlasts_the_ordinary_drain_bound() {
    let stop = r#"{"id":1,"req":{"op":"daemon.stop","args":{}}}"#;
    assert_eq!(
        held_past_the_drain_bound(stop).await.as_deref(),
        Some(r#"{"id":1}"#)
    );
    let change =
        r#"{"id":1,"req":{"op":"context.set","args":{"key":"invented","value":"example"}}}"#;
    assert_eq!(held_past_the_drain_bound(change).await, None);
}

#[tokio::test]
async fn cancelling_a_joined_connection_closes_its_backpressured_writer_inline() {
    let (client, stream) = tokio::io::duplex(1);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let mut input = BufReader::new(from_daemon);
    let (_drain, draining) = watch::channel(false);
    let mut requests = Fake::default();
    let mut serving = Box::pin(channel().serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut requests,
    ));
    tokio::time::timeout(WITHIN, async {
        tokio::select! {
            () = &mut serving => panic!("the Stop reply still needs to be written"),
            () = async {
                to_daemon
                    .write_all(b"{\"id\":1,\"req\":{\"op\":\"daemon.stop\",\"args\":{}}}\n")
                    .await
                    .expect("send a Stop");
                assert_eq!(input.fill_buf().await.expect("first reply byte"), b"{");
            } => {}
        }
    })
    .await
    .expect("the writer reached backpressure");
    drop(serving);

    let mut partial = Vec::new();
    let result = {
        let mut read = std::pin::pin!(input.read_to_end(&mut partial));
        std::future::poll_fn(|cx| std::task::Poll::Ready(read.as_mut().poll(cx))).await
    };
    assert!(
        matches!(result, std::task::Poll::Ready(Ok(_))),
        "the socket has closed without a task turn"
    );
    assert!(!partial.contains(&b'\n'), "the pending reply was cut");
}
