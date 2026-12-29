use super::*;
use orch_proto::handshake::{Caller, CallerKind, SessionMode};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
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
