use super::*;
use crate::ops::OpContext;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::{ClaimOutcome, Lease, NewLease};
use orch_core::store::{
    Caller, CommitEvidence, Cursor, Lane, Principal, Revision, StorageExt, StoreError, WriteWork,
};
use orch_domain::{RunEvent, RunEventType};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::bounded::Id;
use orch_proto::frame::RequestId;
use orch_proto::handshake::{self, CallerKind, Session, SessionMode};
use orch_proto::ops::args::{RunGetArgs, RunHistoryArgs};
use orch_proto::v3::key::RequestKey;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const PROJECT: &str = "test-project";
const OBSERVED: u64 = 73;
const REFUSAL: &str =
    "run history: the result is more than the 100663296-byte local transport bound";

fn owner() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "test-owner".into(),
        },
        project: PROJECT.into(),
    }
}

fn session() -> OpContext {
    OpContext::new(Session {
        caller: handshake::Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    })
}

fn authority<'a>(caller: &'a Caller, session: &'a OpContext) -> Authority<'a> {
    Authority {
        project: PROJECT,
        caller,
        session: Some(session),
        lease: None,
    }
}

fn frame(req: Request) -> RequestFrame3 {
    RequestFrame3 {
        id: RequestId(17_u64.try_into().unwrap()),
        key: Some(RequestKey::new("test-read-key-0001").unwrap()),
        req,
        expected_revision: None,
        page: None,
        agent_limit: Default::default(),
    }
}

fn history_request() -> RequestFrame3 {
    frame(Request::RunHistory(RunHistoryArgs {}))
}

/// The time `second` seconds into a day, so that text order is time order.
fn at(second: u64) -> String {
    format!("2026-01-01T00:{:02}:{:02}.000Z", second / 60, second % 60)
}

fn run(id: &str, status: RunStatus, started: u64) -> Run {
    serde_json::from_value(json!({
        "id": id,
        "task_id": format!("{id}-task"),
        "agent_id": format!("{id}-agent"),
        "attempt": 1,
        "status": status.as_str(),
        "started_at": at(started),
        "workspace_path": "workspace",
        "prompt": "synthetic",
    }))
    .unwrap()
}

fn event(seq: u64, second: u64, data: Value) -> SequencedEvent {
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: at(second),
            event_type: RunEventType::AgentOutput,
            data,
        },
    }
}

fn sqlite() -> (tempfile::TempDir, SqliteStorage) {
    let root = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: at(0),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    // No test here is about the idle bound, so a loaded host must not reach it.
    let options = StorageOptions {
        snapshot_idle: Duration::from_secs(60),
        ..StorageOptions::default()
    };
    let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
    (root, storage)
}

/// Store a run and its events, under a lease of its own.
async fn add(storage: &SqliteStorage, row: Run, events: Vec<SequencedEvent>) -> Lease {
    let new = NewLease {
        task: row.task_id.clone(),
        agent: row.agent_id.clone(),
        run: row.id.clone(),
    };
    storage
        .transaction(owner(), Lane::Claims, move |unit| {
            unit.create(Entity::Run(Box::new(row)))?;
            let ClaimOutcome::Granted(lease) = unit.claim_lease(&new, 0)? else {
                panic!("a fresh run did not receive a lease");
            };
            unit.append_events(&new.run, &lease.lineage, lease.epoch, &events)?;
            Ok(lease)
        })
        .await
        .unwrap()
}

// The session that will own this reply is a spawned task.
fn send<T: Send>(future: T) -> T {
    future
}

async fn reply<S: Storage + ?Sized>(storage: &S) -> Result<ReadReply, ErrorBody> {
    let caller = owner();
    let session = session();
    send(history_reply(
        storage,
        &authority(&caller, &session),
        &history_request(),
        OBSERVED,
    ))
    .await
}

/// The result of `reply` as sent: the `ok` of its one frame, or its parts
/// joined and checked against the summary that closes them.
fn result_of(reply: &ReadReply) -> String {
    #[derive(serde::Deserialize)]
    struct Terminal {
        id: u64,
        ok: Box<RawValue>,
        commit_seq: u64,
    }
    let mut joined = Vec::new();
    let mut parts = 0;
    let mut result = None;
    for line in reply.lines() {
        assert!(result.is_none(), "nothing follows the terminal frame");
        let value: Value = serde_json::from_slice(&line).unwrap();
        if let Some(part) = value.get("part") {
            assert_eq!(part["n"], parts);
            assert_eq!(part["kind"], "result_chunk");
            joined.extend(STANDARD.decode(part["data"].as_str().unwrap()).unwrap());
            parts += 1;
            continue;
        }
        let terminal: Terminal = serde_json::from_slice(&line).unwrap();
        assert_eq!((terminal.id, terminal.commit_seq), (17, OBSERVED));
        let ok = terminal.ok.get().to_owned();
        if parts == 0 {
            result = Some(ok);
            continue;
        }
        let digest: String = Sha256::digest(&joined)
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        assert_eq!(
            serde_json::from_str::<Value>(&ok).unwrap(),
            json!({
                "streamed": true, "encoding": "json_utf8",
                "bytes": joined.len(), "sha256": digest
            })
        );
        result = Some(String::from_utf8(std::mem::take(&mut joined)).unwrap());
    }
    result.expect("a reply ends in a terminal frame")
}

/// Each batch as the run and the data of its entries.
async fn batches<S: Storage + ?Sized>(storage: &S) -> Vec<Vec<(String, String)>> {
    let history: RunHistory =
        serde_json::from_str(&result_of(&reply(storage).await.unwrap())).unwrap();
    history
        .batches
        .into_iter()
        .map(|batch| {
            batch
                .into_iter()
                .map(|entry| (entry.run_id, entry.data))
                .collect()
        })
        .collect()
}

fn pairs(rows: &[(&str, &str)]) -> Vec<(String, String)> {
    rows.iter()
        .map(|(run, data)| ((*run).to_owned(), (*data).to_owned()))
        .collect()
}

fn assert_too_large(error: ErrorBody) {
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(error.message.as_str(), REFUSAL);
}

#[tokio::test]
async fn the_reply_keeps_the_1_0_shape_and_only_succeeded_and_failed_runs() {
    let (_root, storage) = sqlite();
    add(
        &storage,
        run("run-ok", RunStatus::Succeeded, 10),
        vec![
            event(1, 2, json!("plain text")),
            event(2, 4, json!({"exit": 0})),
        ],
    )
    .await;
    let mut failed = event(1, 3, json!("boom"));
    failed.event.event_type = RunEventType::Error;
    add(
        &storage,
        run("run-bad", RunStatus::Failed, 20),
        vec![failed],
    )
    .await;
    for (started, status) in [
        (30, RunStatus::Preparing),
        (40, RunStatus::Running),
        (50, RunStatus::TimedOut),
        (60, RunStatus::Cancelled),
    ] {
        let id = format!("run-{status}");
        add(
            &storage,
            run(&id, status, started),
            vec![event(1, 1, json!("not shown"))],
        )
        .await;
    }

    assert_eq!(
        result_of(&reply(&storage).await.unwrap()),
        concat!(
            r#"{"batches":[["#,
            r#"{"timestamp":"2026-01-01T00:00:02.000Z","run_id":"run-ok","agent_id":"run-ok-agent","#,
            r#""task_id":"run-ok-task","event_type":"agent_output","data":"plain text"},"#,
            r#"{"timestamp":"2026-01-01T00:00:03.000Z","run_id":"run-bad","agent_id":"run-bad-agent","#,
            r#""task_id":"run-bad-task","event_type":"error","data":"boom"},"#,
            r#"{"timestamp":"2026-01-01T00:00:04.000Z","run_id":"run-ok","agent_id":"run-ok-agent","#,
            r#""task_id":"run-ok-task","event_type":"agent_output","data":"{\"exit\":0}"}]]}"#,
        )
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn batches_are_the_newest_three_finished_runs_then_the_next_seven() {
    let (_root, storage) = sqlite();
    for i in 0..11 {
        // Runs 08 and 09 start together, so their order is by id.
        let started = if i == 8 { 9 } else { i };
        add(
            &storage,
            run(&format!("run-{i:02}"), RunStatus::Succeeded, started),
            // One time for all, so that a batch stays in the order of its runs.
            vec![event(1, 0, json!("e"))],
        )
        .await;
    }
    let ids: Vec<Vec<String>> = batches(&storage)
        .await
        .into_iter()
        .map(|batch| batch.into_iter().map(|(run, _)| run).collect())
        .collect();
    assert_eq!(
        ids,
        [
            vec!["run-10", "run-08", "run-09"],
            vec![
                "run-07", "run-06", "run-05", "run-04", "run-03", "run-02", "run-01"
            ],
        ]
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_run_gives_its_last_thirty_events_and_a_batch_its_last_two_hundred() {
    let (_root, storage) = sqlite();
    // Run 0 is the newest. Event `n` of run `r` is at second `10n + r`.
    for r in 0..10 {
        let events = (1..=31)
            .map(|n| event(n, 10 * n + r, json!(format!("{r}/{n}"))))
            .collect();
        add(
            &storage,
            run(&format!("run-{r}"), RunStatus::Succeeded, 100 - r),
            events,
        )
        .await;
    }
    let expected = |runs: std::ops::Range<u64>| -> Vec<String> {
        (2..=31)
            .flat_map(|n| runs.clone().map(move |r| format!("{r}/{n}")))
            .collect()
    };
    let data: Vec<Vec<String>> = batches(&storage)
        .await
        .into_iter()
        .map(|batch| batch.into_iter().map(|(_, data)| data).collect())
        .collect();
    assert_eq!(data.len(), 2);
    // Ninety entries: every run's first event is past its tail.
    assert_eq!(data[0], expected(0..3));
    // Seven tails are 210 entries, and the earliest ten are cut.
    assert_eq!(data[1].len(), 200);
    assert_eq!(data[1], expected(3..10)[10..]);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn no_finished_run_is_no_batch_and_a_finished_run_without_events_is_an_empty_one() {
    let (_root, storage) = sqlite();
    let result = result_of(&reply(&storage).await.unwrap());
    assert_eq!(result, r#"{"batches":[]}"#);
    add(&storage, run("run-live", RunStatus::Running, 2), Vec::new()).await;
    let result = result_of(&reply(&storage).await.unwrap());
    assert_eq!(result, r#"{"batches":[]}"#);
    add(
        &storage,
        run("run-done", RunStatus::Succeeded, 1),
        Vec::new(),
    )
    .await;
    let result = result_of(&reply(&storage).await.unwrap());
    assert_eq!(result, r#"{"batches":[[]]}"#);
    storage.close().await.unwrap();
}

type Listed = orch_core::store::Result<Page<Record>>;

fn page(runs: impl IntoIterator<Item = Run>, next: Option<&str>) -> Listed {
    Ok(Page {
        items: runs
            .into_iter()
            .map(|row| Record {
                entity: Entity::Run(Box::new(row)),
                revision: Revision::ONE,
                position: 1,
            })
            .collect(),
        next_cursor: next.map(|next| Cursor::new(next.into()).unwrap()),
        total: None,
    })
}

/// Select from scripted pages. A read past the script fails the test, so a walk
/// that goes on where it must stop cannot spin.
async fn select(script: Vec<Listed>) -> (Result<Vec<String>, ErrorBody>, Vec<Option<Cursor>>) {
    let mut script = VecDeque::from(script);
    let mut asked = Vec::new();
    let result = finished_runs(|request| {
        asked.push(request.cursor);
        let page = script.pop_front().expect("no page past the script");
        async move { page }
    })
    .await;
    let ids = result.map(|runs| runs.into_iter().map(|row| row.id).collect());
    (ids, asked)
}

#[tokio::test]
async fn run_selection_follows_cursors_and_stops_at_the_tenth_finished_run() {
    let finished = |i: u64| run(&format!("run-{i}"), RunStatus::Failed, i);
    let (ids, asked) = select(vec![
        page([run("run-live", RunStatus::Running, 99)], Some("a")),
        page((0..9).map(finished), Some("b")),
        // The tenth is here, so the cursor that follows is not used.
        page((9..12).map(finished), Some("c")),
    ])
    .await;
    let expected: Vec<String> = (0..10).map(|i| format!("run-{i}")).collect();
    assert_eq!(ids.unwrap(), expected);
    let cursor = |value: &str| Some(Cursor::new(value.into()).unwrap());
    assert_eq!(asked, [None, cursor("a"), cursor("b")]);
}

#[tokio::test]
async fn run_selection_gives_no_partial_list_after_a_failed_or_empty_continued_page() {
    let first = || page([run("run-ok", RunStatus::Succeeded, 1)], Some("a"));

    let (ids, asked) = select(vec![first(), page([], Some("b"))]).await;
    let error = ids.unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(
        error.message.as_str(),
        "the run list returned an empty page with a cursor"
    );
    assert_eq!(asked.len(), 2);

    let (ids, _) = select(vec![first(), Err(StoreError::InvalidCursor)]).await;
    assert!(ids.is_err());
}

/// Commits after the reply's snapshot is taken and before anything is read
/// from it.
struct Overtaken<'a> {
    storage: &'a SqliteStorage,
    old: Lease,
    reads: AtomicUsize,
}

#[async_trait::async_trait]
impl Storage for Overtaken<'_> {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        let snapshot = self.storage.read(caller).await?;
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            add(
                self.storage,
                run("run-new", RunStatus::Succeeded, 20),
                vec![event(1, 3, json!("new run"))],
            )
            .await;
            let old = self.old.clone();
            self.storage
                .transaction(owner(), Lane::Events, move |unit| {
                    let late = [event(2, 2, json!("late"))];
                    unit.append_events(&old.run, &old.lineage, old.epoch, &late)?;
                    Ok(())
                })
                .await?;
        }
        Ok(snapshot)
    }

    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
        panic!("a history read cannot write")
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        panic!("a history read cannot write")
    }
}

#[tokio::test]
async fn the_run_list_and_every_tail_come_from_one_snapshot() {
    let (_root, storage) = sqlite();
    let old = add(
        &storage,
        run("run-old", RunStatus::Succeeded, 10),
        vec![event(1, 1, json!("early"))],
    )
    .await;
    let overtaken = Overtaken {
        storage: &storage,
        old,
        reads: AtomicUsize::new(0),
    };

    assert_eq!(batches(&overtaken).await, [pairs(&[("run-old", "early")])]);
    assert_eq!(overtaken.reads.load(Ordering::SeqCst), 1);
    // Both commits are there for the next snapshot.
    assert_eq!(
        batches(&storage).await,
        [pairs(&[
            ("run-old", "early"),
            ("run-old", "late"),
            ("run-new", "new run"),
        ])]
    );
    storage.close().await.unwrap();
}

/// Remove the stored objects of large payloads, so that reading one fails.
fn lose_large_objects(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            lose_large_objects(&path);
        } else if path.metadata().unwrap().len() > 65_536 {
            std::fs::remove_file(path).unwrap();
        }
    }
}

#[tokio::test]
async fn a_tail_that_cannot_be_read_fails_the_whole_reply() {
    let (root, storage) = sqlite();
    for i in 1..=3 {
        add(
            &storage,
            run(&format!("run-{i}"), RunStatus::Succeeded, 10 + i),
            vec![event(1, i, json!("small"))],
        )
        .await;
    }
    // The fourth run is in the second batch.
    add(
        &storage,
        run("run-4", RunStatus::Succeeded, 1),
        vec![event(1, 4, json!("x".repeat(100_000)))],
    )
    .await;
    assert_eq!(batches(&storage).await.len(), 2);

    lose_large_objects(&root.path().join("data/blobs/sha256"));
    let error = reply(&storage).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.message.as_str(), "storage operation failed");
    storage.close().await.unwrap();
}

/// A history of one entry whose encoding is exactly `len` bytes.
fn sized(len: usize) -> RunHistory {
    let mut history = RunHistory {
        batches: vec![vec![HistoryEntry {
            timestamp: at(0),
            run_id: "run".into(),
            agent_id: "agent".into(),
            task_id: "task".into(),
            event_type: "agent_output".into(),
            data: String::new(),
        }]],
    };
    let empty = serde_json::to_string(&history).unwrap().len();
    history.batches[0][0].data = "x".repeat(len - empty);
    history
}

#[test]
fn an_encoding_of_exactly_the_ceiling_is_kept_and_one_byte_more_is_refused() {
    let kept = encode(&sized(MAX_STREAMED_RESULT_BYTES), ENTITY).unwrap();
    assert_eq!(kept.get().len(), MAX_STREAMED_RESULT_BYTES);
    drop(kept);
    assert_too_large(encode(&sized(MAX_STREAMED_RESULT_BYTES + 1), ENTITY).unwrap_err());

    // The bytes counted are the encoded ones: each of these takes six.
    let mut escaped = sized(1_000);
    escaped.batches[0][0].data = "\u{1}".repeat(MAX_STREAMED_RESULT_BYTES / 6 + 1);
    assert_too_large(encode(&escaped, ENTITY).unwrap_err());
}

#[tokio::test]
async fn a_history_over_one_frame_arrives_whole_in_parts() {
    let (_root, storage) = sqlite();
    let large = "x".repeat(2 * 1024 * 1024);
    add(
        &storage,
        run("run-ok", RunStatus::Succeeded, 1),
        vec![event(1, 1, json!(large))],
    )
    .await;
    let reply = reply(&storage).await.unwrap();
    assert!(reply.lines().count() > 1);
    let history: RunHistory = serde_json::from_str(&result_of(&reply)).unwrap();
    // Not `assert_eq!`: a failure would print both strings.
    assert!(history.batches[0][0].data == large);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_history_over_the_ceiling_is_refused_by_name() {
    let (_root, storage) = sqlite();
    // Thirteen alike, so they share one stored object.
    let big = json!("x".repeat(8 * 1024 * 1024));
    let events = (1..=13).map(|n| event(n, n, big.clone())).collect();
    add(&storage, run("run-ok", RunStatus::Succeeded, 1), events).await;
    assert_too_large(reply(&storage).await.unwrap_err());
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_refused_request_reaches_no_storage_and_a_closed_store_is_no_empty_history() {
    let (_root, storage) = sqlite();
    // Whatever asks a closed store for a snapshot is told of a storage failure.
    storage.close().await.unwrap();
    let session = session();
    let other_project = Caller {
        project: "other-test-project".into(),
        ..owner()
    };
    let task_without_lease = Caller {
        principal: Principal::Task {
            identity: "test-task-identity".into(),
            task: "test-task".into(),
            run: "test-run".into(),
            lineage: "test-lineage".into(),
            epoch: 1,
        },
        project: PROJECT.into(),
    };
    for caller in [other_project, task_without_lease] {
        let error = history_reply(
            &storage,
            &authority(&caller, &session),
            &history_request(),
            OBSERVED,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    let other_operation = frame(Request::RunGet(RunGetArgs {
        id: Id::try_from("test-run").unwrap(),
    }));
    let error = history_reply(
        &storage,
        &authority(&owner(), &session),
        &other_operation,
        OBSERVED,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(error.execution, Execution::NotExecuted);

    let error = reply(&storage).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.message.as_str(), "storage operation failed");
}
