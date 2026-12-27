use super::*;
use crate::ops::OpContext;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::store::events::SequencedEvent;
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{Caller, Lane, Principal, StorageExt};
use orch_domain::{RunEvent, RunEventType};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::StorageOptions;
use orch_proto::bounded::Id;
use orch_proto::frame::RequestId;
use orch_proto::handshake::{self, CallerKind, Session, SessionMode};
use orch_proto::ops::args::{RunEventsArgs, RunEventsTailArgs, RunGetArgs};
use orch_proto::v3::key::RequestKey;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::time::Duration;

const PROJECT: &str = "test-project";
const RUN: &str = "test-run";
const AT: &str = "2026-01-10T00:00:00.000Z";
const OBSERVED: u64 = 73;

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

fn events_of(run: &str) -> Request {
    Request::RunEvents(RunEventsArgs {
        run_id: Id::try_from(run).unwrap(),
    })
}

fn tail_of(run: &str, count: u32) -> Request {
    Request::RunEventsTail(RunEventsTailArgs {
        run_id: Id::try_from(run).unwrap(),
        count,
    })
}

/// An event whose timestamp runs against its sequence, so that time order
/// cannot pass for sequence order.
fn event(seq: u64) -> SequencedEvent {
    let second = 86_399 - seq;
    SequencedEvent {
        seq,
        event: RunEvent {
            timestamp: format!(
                "2026-01-01T{:02}:{:02}:{:02}Z",
                second / 3_600,
                second / 60 % 60,
                second % 60
            ),
            event_type: RunEventType::AgentOutput,
            data: json!({"z": seq, "a": "é\n"}),
        },
    }
}

/// An event whose encoded form is exactly `len` bytes.
fn sized(seq: u64, len: usize) -> SequencedEvent {
    let mut row = event(1);
    row.seq = seq;
    row.event.data = json!("");
    let empty = serde_json::to_string(&row.event).unwrap().len();
    row.event.data = Value::String("x".repeat(len - empty));
    assert_eq!(serde_json::to_string(&row.event).unwrap().len(), len);
    row
}

fn sqlite() -> (tempfile::TempDir, SqliteStorage) {
    let root = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &root.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: AT.into(),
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

/// Take away every stored object, so that a reply that opens one fails.
fn lose_the_objects(root: &tempfile::TempDir) {
    std::fs::remove_dir_all(root.path().join("data/blobs/sha256")).unwrap();
}

/// Store `rows` as the events of `run`, under a lease of its own.
async fn store(storage: &SqliteStorage, run: &str, rows: Vec<SequencedEvent>) {
    let new = NewLease {
        task: format!("{run}-task"),
        // An agent holds one lease at a time.
        agent: format!("{run}-agent"),
        run: run.into(),
    };
    let run = run.to_owned();
    storage
        .transaction(owner(), Lane::Claims, move |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(&new, 0)? else {
                panic!("a fresh run did not receive a lease");
            };
            unit.append_events(&run, &lease.lineage, lease.epoch, &rows)?;
            Ok(())
        })
        .await
        .unwrap();
}

// The session that will own this reply is a spawned task.
fn send<T: Send>(future: T) -> T {
    future
}

async fn reply(storage: &SqliteStorage, req: Request) -> Result<ReadReply, ErrorBody> {
    let caller = owner();
    let session = session();
    send(events_reply(
        storage,
        &authority(&caller, &session),
        &frame(req),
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

/// The 1.0 result: the events of `rows`, in that order, without their numbers.
fn shape(rows: &[SequencedEvent]) -> String {
    serde_json::to_string(&rows.iter().map(|row| &row.event).collect::<Vec<_>>()).unwrap()
}

#[tokio::test]
async fn both_reads_keep_the_1_0_shape_and_sequence_order_across_a_recorded_gap() {
    let (_root, storage) = sqlite();
    // Appended highest first, with numbers missing after 1 and after 3.
    store(&storage, RUN, vec![event(7), event(3), event(1)]).await;
    storage
        .transaction(owner(), Lane::Events, |unit| {
            unit.record_event_gap(RUN, 1, 1)?;
            unit.record_event_gap(RUN, 3, 3)
        })
        .await
        .unwrap();

    let all = reply(&storage, events_of(RUN)).await.unwrap();
    assert_eq!(
        result_of(&all),
        concat!(
            r#"[{"timestamp":"2026-01-01T23:59:58Z","type":"agent_output","data":{"z":1,"a":"é\n"}},"#,
            r#"{"timestamp":"2026-01-01T23:59:56Z","type":"agent_output","data":{"z":3,"a":"é\n"}},"#,
            r#"{"timestamp":"2026-01-01T23:59:52Z","type":"agent_output","data":{"z":7,"a":"é\n"}}]"#,
        )
    );
    // A tail counts stored events: a gap takes none of the two places.
    let tail = reply(&storage, tail_of(RUN, 2)).await.unwrap();
    assert_eq!(result_of(&tail), shape(&[event(3), event(7)]));
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_run_without_events_and_a_tail_of_none_are_empty_arrays() {
    let (_root, storage) = sqlite();
    store(&storage, RUN, vec![event(1)]).await;
    store(&storage, "test-silent", Vec::new()).await;
    for req in [
        events_of("test-silent"),
        tail_of("test-silent", 5),
        tail_of("test-silent", 2_000),
        events_of("test-missing"),
        tail_of("test-missing", 5),
        tail_of(RUN, 0),
    ] {
        let reply = reply(&storage, req).await.unwrap();
        assert_eq!(result_of(&reply), "[]");
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn whole_and_tail_reads_give_exactly_the_selected_events() {
    let (_root, storage) = sqlite();
    // Odd numbers only, so that a number is never mistaken for a row count.
    let rows: Vec<_> = (0..1_003).map(|n| event(2 * n + 1)).collect();
    store(&storage, RUN, rows.clone()).await;
    let cases = [
        (events_of(RUN), 1_003),
        (tail_of(RUN, 1), 1),
        (tail_of(RUN, 999), 999),
        (tail_of(RUN, 1_000), 1_000),
        (tail_of(RUN, 1_001), 1_001),
        (tail_of(RUN, 1_002), 1_002),
        (tail_of(RUN, 1_003), 1_003),
        (tail_of(RUN, 1_004), 1_003),
        (tail_of(RUN, u32::MAX), 1_003),
    ];
    for (req, expected) in cases {
        let name = format!("{req:?}");
        let reply = reply(&storage, req).await.unwrap();
        assert_eq!(
            result_of(&reply),
            shape(&rows[rows.len() - expected..]),
            "{name}"
        );
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_refused_request_reaches_no_storage() {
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
            run: RUN.into(),
            lineage: "test-lineage".into(),
            epoch: 1,
        },
        project: PROJECT.into(),
    };
    for caller in [other_project, task_without_lease] {
        for req in [events_of(RUN), tail_of(RUN, 5), tail_of(RUN, 0)] {
            let error = events_reply(
                &storage,
                &authority(&caller, &session),
                &frame(req),
                OBSERVED,
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, ErrorCode::NotPermitted);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
    }
    let other_operation = frame(Request::RunGet(RunGetArgs {
        id: Id::try_from(RUN).unwrap(),
    }));
    let error = events_reply(
        &storage,
        &authority(&owner(), &session),
        &other_operation,
        OBSERVED,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(error.execution, Execution::NotExecuted);
}

#[tokio::test]
async fn a_closed_store_is_a_storage_error_and_not_an_empty_run() {
    let (_root, storage) = sqlite();
    storage.close().await.unwrap();
    for req in [events_of(RUN), tail_of(RUN, 5), tail_of(RUN, 0)] {
        let error = reply(&storage, req).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.message.as_str(), "storage operation failed");
    }
}

const REFUSAL: &str =
    "run test-run: the result is more than the 100663296-byte local transport bound";

fn assert_refused(result: Result<ReadReply, ErrorBody>) {
    let error = result.expect_err("a result over the ceiling");
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(error.message.as_str(), REFUSAL);
}

fn assert_storage_failure(result: Result<ReadReply, ErrorBody>) {
    let error = result.expect_err("a stored object is gone");
    assert_eq!(error.code, ErrorCode::General);
    assert_eq!(error.message.as_str(), "storage operation failed");
}

const BIG: usize = 8 * 1024 * 1024;

/// Twelve events whose array is exactly `total` bytes. Eleven are alike, so
/// they share one stored object.
fn twelve(total: usize) -> Vec<SequencedEvent> {
    // Two brackets and eleven commas.
    let last = total - 13 - 11 * BIG;
    let big = sized(1, BIG);
    let mut rows: Vec<_> = (1..=11)
        .map(|seq| SequencedEvent { seq, ..big.clone() })
        .collect();
    rows.push(sized(12, last));
    rows
}

/// Both reads of a run of `total` encoded bytes come back whole.
async fn assert_accepted_whole(total: usize) {
    let (_root, storage) = sqlite();
    store(&storage, RUN, twelve(total)).await;
    let all = result_of(&reply(&storage, events_of(RUN)).await.unwrap());
    let tail = result_of(&reply(&storage, tail_of(RUN, 12)).await.unwrap());
    storage.close().await.unwrap();
    assert_eq!(all.len(), total);
    // Not `assert_eq!`: a failure would print both arrays.
    assert!(all == shape(&twelve(total)), "the whole run, in order");
    assert!(tail == all, "a tail of every event is the whole run");
}

#[tokio::test]
async fn a_result_one_byte_under_the_ceiling_arrives_whole_in_parts() {
    assert_accepted_whole(MAX_STREAMED_RESULT_BYTES - 1).await;
}

#[tokio::test]
async fn a_result_of_exactly_the_ceiling_arrives_whole_in_parts() {
    assert_accepted_whole(MAX_STREAMED_RESULT_BYTES).await;
}

#[tokio::test]
async fn a_result_one_byte_over_the_ceiling_is_refused_by_name_before_any_object_is_read() {
    let (root, storage) = sqlite();
    store(&storage, RUN, twelve(MAX_STREAMED_RESULT_BYTES + 1)).await;
    lose_the_objects(&root);
    assert_refused(reply(&storage, events_of(RUN)).await);
    assert_refused(reply(&storage, tail_of(RUN, 12)).await);
    // The same rows without the oldest are under the ceiling, and reading them
    // does find the objects gone.
    assert_storage_failure(reply(&storage, tail_of(RUN, 11)).await);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn an_excluded_history_is_neither_charged_nor_read() {
    let (root, storage) = sqlite();
    // Thirteen big events, more than the ceiling, before 1,001 small ones.
    let big = sized(1, BIG);
    let mut rows: Vec<_> = (1..=13)
        .map(|seq| SequencedEvent { seq, ..big.clone() })
        .collect();
    let small: Vec<_> = (14..14 + 1_001).map(event).collect();
    rows.extend(small.clone());
    store(&storage, RUN, rows).await;
    lose_the_objects(&root);

    for count in [1_000, 1_001] {
        let tail = reply(&storage, tail_of(RUN, count)).await.unwrap();
        assert!(
            result_of(&tail) == shape(&small[1_001 - count as usize..]),
            "the last {count} small events"
        );
    }
    assert_refused(reply(&storage, tail_of(RUN, 1_014)).await);
    assert_refused(reply(&storage, events_of(RUN)).await);
    // One big event is within the bound, so it is read, and it is gone.
    assert_storage_failure(reply(&storage, tail_of(RUN, 1_002)).await);
    storage.close().await.unwrap();
}
