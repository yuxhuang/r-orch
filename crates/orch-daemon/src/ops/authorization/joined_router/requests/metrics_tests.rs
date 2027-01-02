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
    let figures_calls = Arc::new(AtomicUsize::new(0));
    let figures_count = figures_calls.clone();
    let figures_caller = caller.clone();
    daemon.metrics = Some(MetricsSources {
        last_tick: Arc::new(move |admitted| {
            assert_eq!(admitted, &caller);
            Ok(
                (count.fetch_add(1, Ordering::SeqCst) > 0).then(|| TickSample {
                    duration: Duration::from_millis(25),
                    open_tasks: OpenTasks::count(&[]),
                }),
            )
        }),
        wal_figures: Arc::new(move |admitted| {
            assert_eq!(admitted, &figures_caller);
            Ok(if figures_count.fetch_add(1, Ordering::SeqCst) == 0 {
                WalFigures::default()
            } else {
                WalFigures {
                    writer_commit: Some(Duration::ZERO),
                    wal_bytes: Some(0),
                    wal_file_bytes: Some(0),
                }
            })
        }),
    });
    const EMPTY: &str = r#"{"id":17,"req":{"op":"metrics.get","args":{}}}"#;
    const POPULATED: &str = r#"{"id":21,"req":{"op":"metrics.get","args":{}}}"#;
    let denied = exchange(&daemon, CallerKind::Mcp, &[EMPTY]).await;
    assert_eq!(denied[0]["id"], 17);
    assert_eq!(denied[0]["err"]["code"], "not_permitted");
    assert_eq!(denied[0]["err"]["execution"], "not_executed");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(figures_calls.load(Ordering::SeqCst), 0);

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
        json!({
            "id":17,"ok":{"last_tick":null,"writer_commit_seconds":null,
                "wal_bytes":null,"wal_file_bytes":null},"commit_seq":0
        })
    );
    assert_eq!(
        replies[3],
        json!({
            "id":21,"ok":{
                "last_tick":{
                    "scheduler_tick_seconds":0.025,
                    "scheduler_open_tasks":{"todo":0,"in_progress":0,"retrying":0,"review":0}
                },
                "writer_commit_seconds":0.0,"wal_bytes":0,"wal_file_bytes":0
            },"commit_seq":0
        })
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(figures_calls.load(Ordering::SeqCst), 2);
    assert!(runtime.calls().is_empty(), "metrics use no snapshot");
}

#[tokio::test]
async fn metrics_owner_failure_returns_not_executed_instead_of_null() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("a UTF-8 fixture path");
    let mut daemon = daemon_over(project, owner_of(project), &Arc::new(Refusing::default()));
    for fail_tick in [true, false] {
        daemon.metrics = Some(MetricsSources {
            last_tick: Arc::new(move |_| {
                if fail_tick {
                    return Err(NativeReadError::Stopping);
                }
                Ok(None)
            }),
            wal_figures: Arc::new(move |_| {
                assert!(!fail_tick, "do not read figures after a failed tick read");
                Err(NativeReadError::Stopping)
            }),
        });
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
}

mod ops_metrics {
    use orch_core::store::retries::Retry;
    use orch_core::store::wal::{CheckpointCall, WalStore};
    use orch_core::store::{Lane, StorageExt};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};

    use super::*;

    fn storage(root: &std::path::Path) -> Arc<SqliteStorage> {
        let data = DataDir::acquire(
            &root.join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("open the invented data directory");
        Arc::new(
            SqliteStorage::open(Arc::new(data), StorageOptions::default())
                .expect("open invented storage"),
        )
    }

    async fn record_commit(storage: &SqliteStorage, caller: &Caller) {
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                unit.put_retry(&Retry {
                    task: "tsk_metrics".into(),
                    attempt: 1,
                    due_at: 1,
                    error: "synthetic".into(),
                })
            })
            .await
            .expect("commit a row");
    }

    async fn read(daemon: &Daemon<Refusing, Refusing>) -> Value {
        let mut replies = exchange(
            daemon,
            CallerKind::Cli,
            &[r#"{"id":8,"req":{"op":"metrics.get","args":{}}}"#],
        )
        .await;
        let reply = replies.remove(0);
        assert_eq!(reply["id"], 8);
        assert_eq!(reply["commit_seq"], 0);
        reply.get("ok").expect("a metrics reply").clone()
    }

    fn sources(storage: Arc<SqliteStorage>) -> MetricsSources {
        MetricsSources {
            last_tick: Arc::new(|_| Ok(None)),
            wal_figures: Arc::new(move |caller| {
                storage.wal_figures(caller.clone()).map_err(Into::into)
            }),
        }
    }

    #[tokio::test]
    async fn commit_time_is_recorded_apart() {
        let root = tempfile::tempdir().expect("an invented project");
        let project = root.path().to_str().expect("a UTF-8 fixture path");
        let storage = storage(root.path());
        let mut daemon = daemon_over(project, owner_of(project), &Arc::new(Refusing::default()));
        daemon.metrics = Some(sources(storage.clone()));
        let initial = read(&daemon).await;
        assert_eq!(initial["writer_commit_seconds"], Value::Null);
        assert_eq!(initial["last_tick"], Value::Null);

        record_commit(&storage, &daemon.caller).await;
        let committed = storage
            .wal_figures(daemon.caller.clone())
            .expect("read storage figures")
            .writer_commit
            .expect("a known commit was timed");
        let reply = read(&daemon).await;
        assert_eq!(reply["last_tick"], Value::Null);
        let expected: Value = serde_json::from_str(&json!(committed.as_secs_f64()).to_string())
            .expect("decode the expected wire duration");
        assert_eq!(reply["writer_commit_seconds"], expected);
        storage.close().await.expect("close test storage");
    }

    #[tokio::test]
    async fn backlog_and_file_length_are_reported_apart() {
        let root = tempfile::tempdir().expect("an invented project");
        let project = root.path().to_str().expect("a UTF-8 fixture path");
        let storage = storage(root.path());
        let mut daemon = daemon_over(project, owner_of(project), &Arc::new(Refusing::default()));
        daemon.metrics = Some(sources(storage.clone()));
        record_commit(&storage, &daemon.caller).await;
        let before = read(&daemon).await;
        assert!(before["wal_bytes"].as_u64().expect("backlog bytes") > 0);
        let file_bytes = std::fs::metadata(root.path().join("data/orch.db-wal"))
            .expect("the real WAL file")
            .len();
        assert!(file_bytes > 0);
        assert_eq!(before["wal_file_bytes"], file_bytes);

        let checkpoint = storage
            .checkpoint_wal(daemon.caller.clone())
            .await
            .expect("request a checkpoint");
        assert!(matches!(checkpoint, CheckpointCall::Succeeded(_)));
        let after = read(&daemon).await;
        assert_eq!(after["wal_bytes"], 0);
        assert_eq!(after["wal_file_bytes"], file_bytes);
        assert_eq!(
            after["writer_commit_seconds"],
            before["writer_commit_seconds"]
        );
        storage.close().await.expect("close test storage");
    }
}
