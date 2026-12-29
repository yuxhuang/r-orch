use super::*;
use orch_proto::handshake::{Caller, CallerKind, SessionMode};
use serde_json::Value;
use std::time::Duration;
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
        for (frame, execution) in [
            (
                r#"{"id":1,"req":{"op":"task.list","args":{}}}"#,
                "not_executed",
            ),
            (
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
            assert_eq!(reply["err"]["execution"], execution, "{reply}");
        }
        to_daemon.shutdown().await.expect("the peer closes");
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
        release
            .send(())
            .expect("the accepted request is still held");
        let mut lines = BufReader::new(from_daemon).lines();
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
