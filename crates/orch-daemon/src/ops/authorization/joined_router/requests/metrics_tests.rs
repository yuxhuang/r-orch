use std::sync::atomic::AtomicUsize;

use orch_engine::scheduler::metrics::OpenTasks;
use orch_proto::handshake::{CallerKind, SessionMode};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

use super::super::tests::{Refusing, daemon_over, owner_of};
use super::*;
use crate::ops::authorization::tests::session;

async fn exchange(
    daemon: &Daemon<Refusing, Refusing>,
    kind: CallerKind,
    frames: &[&str],
) -> Vec<Value> {
    let (client, server) = tokio::io::duplex(4096);
    let (read, write) = tokio::io::split(server);
    let (_stop, drain) = watch::channel(false);
    let serving = serve(
        FrameReader::new(BufReader::new(read)),
        write,
        session(kind, SessionMode::ReadOnly).session,
        Peer {
            uid: None,
            pid: None,
        },
        drain,
        daemon,
    );
    let client = async {
        let (read, mut write) = tokio::io::split(client);
        let mut lines = BufReader::new(read).lines();
        let mut replies = Vec::new();
        for frame in frames {
            write.write_all(frame.as_bytes()).await.expect("send frame");
            write.write_all(b"\n").await.expect("terminate frame");
            let line = lines
                .next_line()
                .await
                .expect("read reply")
                .expect("one reply");
            replies.push(serde_json::from_str(&line).expect("decode reply"));
        }
        write.shutdown().await.expect("close invented client");
        replies
    };
    let (served, replies) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(serving, client)
    })
    .await
    .expect("in-process exchange finishes");
    served.expect("session was bound");
    replies
}

#[tokio::test]
async fn metrics_frames_keep_ids_and_only_admitted_owner_reads_sample() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("a UTF-8 fixture path");
    let runtime = Arc::new(Refusing::default());
    let mut daemon = daemon_over(project, owner_of(project), &runtime);
    let caller = daemon.caller.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    daemon.last_tick = Some(Arc::new(move |admitted| {
        assert_eq!(admitted, &caller);
        Ok(
            (count.fetch_add(1, Ordering::SeqCst) > 0).then(|| TickSample {
                duration: Duration::from_millis(25),
                open_tasks: OpenTasks::count(&[]),
            }),
        )
    }));
    const EMPTY: &str = r#"{"id":17,"req":{"op":"metrics.get","args":{}}}"#;
    const POPULATED: &str = r#"{"id":21,"req":{"op":"metrics.get","args":{}}}"#;
    let denied = exchange(&daemon, CallerKind::Mcp, &[EMPTY]).await;
    assert_eq!(denied[0]["id"], 17);
    assert_eq!(denied[0]["err"]["code"], "not_permitted");
    assert_eq!(denied[0]["err"]["execution"], "not_executed");
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let replies = exchange(
        &daemon,
        CallerKind::Cli,
        &[
            r#"{"id":16,"req":{"op":"metrics.get","args":{"project":"elsewhere"}}}"#,
            EMPTY,
            r#"{"id":19,"key":null,"req":{"op":"metrics.get","args":{}}}"#,
            POPULATED,
        ],
    )
    .await;
    for (reply, id) in [(&replies[0], 16), (&replies[2], 19)] {
        assert_eq!(reply["id"], id);
        assert_eq!(reply["err"]["code"], "invalid_arguments");
        assert_eq!(reply["err"]["execution"], "not_executed");
    }
    assert_eq!(
        replies[1],
        json!({"id":17,"ok":{"last_tick":null},"commit_seq":0})
    );
    assert_eq!(
        replies[3],
        json!({
            "id":21,"ok":{"last_tick":{
                "scheduler_tick_seconds":0.025,
                "scheduler_open_tasks":{"todo":0,"in_progress":0,"retrying":0,"review":0}
            }},"commit_seq":0
        })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(runtime.calls().is_empty(), "metrics use no snapshot");
}

#[tokio::test]
async fn metrics_owner_failure_returns_not_executed_instead_of_null() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("a UTF-8 fixture path");
    let mut daemon = daemon_over(project, owner_of(project), &Arc::new(Refusing::default()));
    daemon.last_tick = Some(Arc::new(|_| Err(NativeReadError::Stopping)));
    let replies = exchange(
        &daemon,
        CallerKind::Cli,
        &[r#"{"id":8,"req":{"op":"metrics.get","args":{}}}"#],
    )
    .await;
    assert_eq!(replies[0]["id"], 8);
    assert_eq!(replies[0]["err"]["code"], "shutting_down");
    assert_eq!(replies[0]["err"]["execution"], "not_executed");
    assert!(replies[0].get("ok").is_none());
}
