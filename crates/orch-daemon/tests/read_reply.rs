//! Bounded protocol 3 read replies at the dispatcher (issue 1091; spec R9, R10,
//! R49, R97), inactive: every get and list over SQLite, `goal.progress`,
//! `team.for_agent`, `task.definition.get` and `agent.definition.get`, at and
//! around the frame bound, through parts, and up to the streamed ceiling.
//!
//! The bound is on the encoded frame without its LF. Cases named `P…` follow the
//! check matrix of the issue.

mod protocol3_support;

use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::storage::ContextEntry;
use orch_core::store::{
    Caller, CommitEvidence, ConfigEntry, Entity, EntityKind, Lane, ReadSnapshot,
    Result as StoreResult, Revision, Storage, StorageExt, WriteWork,
};
use orch_daemon::ops::OpContext;
use orch_daemon::ops::authorization::Authority;
use orch_daemon::ops::protocol3::{
    ReadReply, dispatch_get_reply, dispatch_list_reply, list_page_at,
};
use orch_domain::{Goal, Message, MessageChannel, MessageStatus, PromptMode, Task, Team};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId, limits};
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use orch_proto::v3::page::Cursor;
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::time;
use protocol3_support::*;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const AT: &str = "2026-01-10T00:00:00.000Z";
const SEQ: u64 = 9;
const CEILING: usize = 96 * 1024 * 1024;

// -- storage ---------------------------------------------------------------

struct Db {
    root: tempfile::TempDir,
    storage: SqliteStorage,
}

fn open(root: &std::path::Path) -> SqliteStorage {
    let data = DataDir::acquire(
        &root.join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: AT.into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap()
}

fn me() -> Caller {
    owner("me", "p")
}

async fn db(rows: Vec<Entity>) -> Db {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    create(&storage, rows).await;
    Db { root, storage }
}

async fn create(storage: &(impl Storage + ?Sized), rows: Vec<Entity>) {
    for row in rows {
        storage
            .transaction(me(), Lane::Entities, move |unit| {
                unit.create(row).map(|_| ())
            })
            .await
            .unwrap();
    }
}

// -- rows ------------------------------------------------------------------

fn entity(kind: &str, value: Value) -> Entity {
    serde_json::from_value(json!({"kind": kind, "value": value})).unwrap()
}

fn task_value(id: &str, text: &str) -> Value {
    json!({
        "id": id, "title": "t", "description": text, "status": "todo", "priority": 2,
        "created_at": AT, "updated_at": AT, "attempts": 0, "max_attempts": 3, "goalId": "goal_0",
    })
}

/// A context row that takes `value` without copying it.
fn context_row(key: &str, value: String) -> Entity {
    Entity::Context(ContextEntry {
        key: key.into(),
        value,
        created_at: AT.into(),
        updated_at: AT.into(),
        ttl_ms: None,
        expires_at: None,
    })
}

/// One row of `family` whose free text is `text`.
fn row(family: &str, id: &str, text: &str) -> Entity {
    match family {
        "task" => entity("task", task_value(id, text)),
        "goal" => entity(
            "goal",
            json!({"id": id, "title": "g", "description": text, "status": "active", "created_at": AT}),
        ),
        "agent" => entity(
            "agent",
            json!({
                "id": id, "name": id, "adapter": "shell", "role": text, "config": {}, "status": "idle",
                "stats": {"tasks_completed":0, "tasks_failed":0, "total_runs":0, "total_runtime_ms":0},
            }),
        ),
        "team" => entity(
            "team",
            json!({
                "id": id, "name": text, "status": "active", "members": [], "task_pool": [],
                "lead_agent_id": "agt_0", "created_at": AT, "updated_at": AT,
                "config": {"auto_claim": false},
            }),
        ),
        "run" => entity(
            "run",
            json!({
                "id": id, "task_id": "tsk_0", "agent_id": "agt_0", "attempt": 1,
                "status": "preparing", "started_at": AT, "workspace_path": "w", "prompt": text,
            }),
        ),
        "context" => context_row(id, text.into()),
        "message" => Entity::Message(Box::new(Message {
            id: id.into(),
            channel: MessageChannel::Direct,
            from_agent_id: "agt_0".into(),
            to_agent_id: Some("agt_1".into()),
            subject: "s".into(),
            body: text.into(),
            created_at: AT.into(),
            expires_at: None,
            status: MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
            reply_to: None,
        })),
        other => panic!("no row of {other}"),
    }
}

// -- requests and replies --------------------------------------------------

fn request(op: &str, args: Value, id: u64) -> RequestFrame3 {
    let mut request = frame(&json!({"op": op, "args": args}).to_string());
    request.id = RequestId(id.try_into().unwrap());
    request
}

const GETS: [(&str, &str); 6] = [
    ("task.get", "task"),
    ("goal.get", "goal"),
    ("agent.get", "agent"),
    ("team.get", "team"),
    ("run.get", "run"),
    ("context.get", "context"),
];

fn get_args(family: &str, id: &str) -> Value {
    if family == "context" {
        json!({"key": id})
    } else {
        json!({"id": id})
    }
}

const LISTS: [(&str, &str); 9] = [
    ("task.list", "task"),
    ("goal.tasks", "task"),
    ("goal.list", "goal"),
    ("agent.list", "agent"),
    ("team.list", "team"),
    ("context.list", "context"),
    ("run.list", "run"),
    ("message.list", "message"),
    ("message.inbox", "message"),
];

fn list_args(op: &str) -> Value {
    match op {
        "goal.tasks" => json!({"id": "goal_0"}),
        "message.inbox" => json!({"agent_id": "agt_1"}),
        _ => json!({}),
    }
}

/// A list request sorted by `id`, with a count.
fn list(op: &str, limit: u32, cursor: Option<&str>) -> RequestFrame3 {
    let mut args = list_args(op);
    args["limit"] = json!(limit);
    args["sort"] = json!("id");
    args["with_count"] = json!(true);
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor);
    }
    request(op, args, 7)
}

fn cli() -> OpContext {
    OpContext::new(Session {
        caller: SessionCaller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    })
}

async fn get_as<S: Storage + ?Sized>(
    storage: &S,
    caller: &Caller,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let session = cli();
    let authority = Authority {
        project: "p",
        caller,
        session: Some(&session),
        lease: None,
    };
    dispatch_get_reply(storage, &authority, request, commit_seq).await
}

async fn list_as<S: Storage + ?Sized>(
    storage: &S,
    caller: &Caller,
    request: &RequestFrame3,
) -> Result<ReadReply, ErrorBody> {
    let session = cli();
    let authority = Authority {
        project: "p",
        caller,
        session: Some(&session),
        lease: None,
    };
    dispatch_list_reply(storage, &authority, request, SEQ).await
}

/// What the lines of a reply carry.
struct Answer {
    /// `None` for one frame; otherwise how many parts preceded the summary.
    parts: Option<usize>,
    /// The bytes of the terminal line, without its LF.
    terminal: usize,
    result: Value,
}

/// Read a reply as a client does, checking the framing on the way.
fn answer(reply: &ReadReply) -> Answer {
    let mut lines: Vec<Vec<u8>> = reply.lines().collect();
    let last = lines.pop().expect("a terminal line");
    let mut raw = Vec::new();
    for (n, line) in lines.iter().enumerate() {
        assert!(line.len() - 1 <= MAX_FRAME_BYTES);
        let line: Value = serde_json::from_slice(line).unwrap();
        assert_eq!(line["part"]["n"], n);
        assert_eq!(line["part"]["kind"], "result_chunk");
        raw.extend(
            STANDARD
                .decode(line["part"]["data"].as_str().unwrap())
                .unwrap(),
        );
    }
    let terminal = last.len() - 1;
    assert!(terminal <= MAX_FRAME_BYTES, "an oversized terminal line");
    let frame: Value = serde_json::from_slice(&last).unwrap();
    if lines.is_empty() {
        return Answer {
            parts: None,
            terminal,
            result: frame["ok"].clone(),
        };
    }
    let digest: String = Sha256::digest(&raw)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        frame["ok"],
        json!({"streamed": true, "encoding": "json_utf8", "bytes": raw.len(), "sha256": digest})
    );
    Answer {
        parts: Some(lines.len()),
        terminal,
        result: serde_json::from_slice(&raw).unwrap(),
    }
}

/// The frame length of a reply that is one line.
fn one_line(answer: &Answer) -> usize {
    assert_eq!(answer.parts, None, "expected one frame");
    answer.terminal
}

fn text_of(result: &Value, family: &str) -> String {
    let row = match family {
        "goal" if result.get("goal").is_some() => &result["goal"],
        "agent" if result.get("agent").is_some() => &result["agent"],
        _ => result,
    };
    let field = match family {
        "task" | "goal" => "description",
        "agent" => "role",
        "team" => "name",
        "run" => "prompt",
        "context" => "value",
        _ => "body",
    };
    row[field].as_str().unwrap().to_owned()
}

fn id_of(row: &Value) -> String {
    row.get("id")
        .or_else(|| row.get("key"))
        .and_then(Value::as_str)
        .unwrap()
        .to_owned()
}

fn ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(id_of)
        .collect()
}

// -- P1: every get at the bound --------------------------------------------

/// P1: one frame below and at the bound; the whole entity in parts above it.
#[tokio::test]
async fn p1_every_get_is_one_frame_up_to_the_bound_and_whole_in_parts_above_it() {
    const PROBE: usize = 70_000;
    for (op, family) in GETS {
        let db = db(vec![row(family, "r0", &"a".repeat(PROBE))]).await;
        let read = async |id: &str| {
            let request = request(op, get_args(family, id), 7);
            answer(&get_as(&db.storage, &me(), &request, SEQ).await.unwrap())
        };
        let edge = PROBE + MAX_FRAME_BYTES - one_line(&read("r0").await);
        for (id, len) in [("r1", edge - 1), ("r2", edge), ("r3", edge + 1)] {
            let text = "a".repeat(len);
            create(&db.storage, vec![row(family, id, &text)]).await;
            let got = read(id).await;
            assert_eq!(text_of(&got.result, family), text, "{op} {id}");
            match id {
                "r1" => assert_eq!(one_line(&got), MAX_FRAME_BYTES - 1, "{op}"),
                "r2" => assert_eq!(one_line(&got), MAX_FRAME_BYTES, "{op}"),
                _ => assert!(got.parts.is_some(), "{op} above the bound"),
            }
        }
        db.storage.close().await.unwrap();
    }
}

/// P2: the request id and `commit_seq` count; the raw length does not decide.
#[tokio::test]
async fn p2_the_width_of_the_request_id_and_commit_seq_is_part_of_the_bound() {
    const PROBE: usize = 70_000;
    let db = db(vec![row("task", "r0", &"a".repeat(PROBE))]).await;
    let read = async |id: &str, request_id: u64, commit_seq: u64| {
        let request = request("task.get", json!({"id": id}), request_id);
        answer(
            &get_as(&db.storage, &me(), &request, commit_seq)
                .await
                .unwrap(),
        )
    };
    let edge = PROBE + MAX_FRAME_BYTES - one_line(&read("r0", 9, 9).await);
    create(&db.storage, vec![row("task", "r1", &"a".repeat(edge))]).await;
    assert_eq!(one_line(&read("r1", 9, 9).await), MAX_FRAME_BYTES);
    assert!(read("r1", 9, 10).await.parts.is_some(), "commit_seq 10");
    assert!(read("r1", 10, 9).await.parts.is_some(), "request id 10");
    db.storage.close().await.unwrap();
}

// -- P3: every list at the bound -------------------------------------------

const PAD: usize = 300_000;

/// P3: a page one byte below, at and above the bound, for each of the nine
/// lists. Above it the page is shorter and resumes; it is never an error.
#[tokio::test]
async fn p3_every_list_shortens_a_page_over_the_bound_and_resumes() {
    for (op, family) in LISTS {
        let probe = db(vec![
            row(family, "r1", &"a".repeat(PAD)),
            row(family, "r2", &"a".repeat(PAD)),
        ])
        .await;
        let got = answer(
            &list_as(&probe.storage, &me(), &list(op, 2, None))
                .await
                .unwrap(),
        );
        let edge = PAD + MAX_FRAME_BYTES - one_line(&got);
        probe.storage.close().await.unwrap();

        for len in [edge - 1, edge, edge + 1] {
            let texts = ["a".repeat(PAD), "a".repeat(len)];
            let db = db(vec![
                row(family, "r1", &texts[0]),
                row(family, "r2", &texts[1]),
            ])
            .await;
            let first = answer(
                &list_as(&db.storage, &me(), &list(op, 2, None))
                    .await
                    .unwrap(),
            );
            assert_eq!(first.result["total"], 2, "{op}");
            if len <= edge {
                assert_eq!(one_line(&first), MAX_FRAME_BYTES - (edge - len), "{op}");
                assert_eq!(ids(&first.result), ["r1", "r2"], "{op}");
                assert!(first.result.get("next_cursor").is_none(), "{op}");
            } else {
                one_line(&first);
                assert_eq!(ids(&first.result), ["r1"], "{op}");
                let cursor = first.result["next_cursor"].as_str().unwrap();
                let request = list(op, 2, Some(cursor));
                let second = answer(&list_as(&db.storage, &me(), &request).await.unwrap());
                one_line(&second);
                assert_eq!(ids(&second.result), ["r2"], "{op}");
                assert_eq!(second.result["total"], 2, "{op}");
                assert!(second.result.get("next_cursor").is_none(), "{op}");
                assert_eq!(
                    text_of(&second.result["items"][0], family),
                    texts[1],
                    "{op}"
                );
            }
            db.storage.close().await.unwrap();
        }
    }
}

/// P3, P5: a single row has no shorter page. At the bound it is one frame, and
/// above it the same page goes in parts.
#[tokio::test]
async fn p5_every_list_sends_an_indivisible_row_in_parts() {
    for (op, family) in LISTS {
        let probe = db(vec![row(family, "r1", &"a".repeat(PAD))]).await;
        let got = answer(
            &list_as(&probe.storage, &me(), &list(op, 2, None))
                .await
                .unwrap(),
        );
        let edge = PAD + MAX_FRAME_BYTES - one_line(&got);
        probe.storage.close().await.unwrap();

        for len in [edge, edge + 1] {
            let text = "a".repeat(len);
            let db = db(vec![row(family, "r1", &text)]).await;
            let got = answer(
                &list_as(&db.storage, &me(), &list(op, 2, None))
                    .await
                    .unwrap(),
            );
            assert_eq!(got.parts.is_some(), len > edge, "{op} {len}");
            assert_eq!(ids(&got.result), ["r1"], "{op}");
            assert_eq!(text_of(&got.result["items"][0], family), text, "{op}");
            assert!(got.result.get("next_cursor").is_none(), "{op}");
            db.storage.close().await.unwrap();
        }
    }
}

/// P3: a cut page is listed again on the snapshot the first listing used.
#[tokio::test]
async fn p3_a_shortened_page_comes_from_one_snapshot() {
    let storage = Counting::new();
    let text = "a".repeat(600_000);
    create(
        &storage.inner,
        vec![row("task", "r1", &text), row("task", "r2", &text)],
    )
    .await;
    let request = list("task.list", 2, None);
    let got = answer(&list_as(&*storage, &me(), &request).await.unwrap());
    assert_eq!(ids(&got.result), ["r1"]);
    assert_eq!(storage.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// -- P4, P6, P7: walks ------------------------------------------------------

/// Every page of a list from the first, with the largest limit.
async fn walk<S: Storage + ?Sized>(
    storage: &S,
    op: &str,
    sort: &str,
) -> (Vec<String>, Vec<Answer>) {
    let mut rows = Vec::new();
    let mut pages = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let mut args = list_args(op);
        args["limit"] = json!(1000);
        args["sort"] = json!(sort);
        args["with_count"] = json!(true);
        if let Some(cursor) = &cursor {
            args["cursor"] = json!(cursor);
        }
        let request = request(op, args, 7);
        let got = answer(&list_as(storage, &me(), &request).await.unwrap());
        rows.extend(ids(&got.result));
        cursor = got
            .result
            .get("next_cursor")
            .map(|c| c.as_str().unwrap().to_owned());
        pages.push(got);
        if cursor.is_none() {
            return (rows, pages);
        }
    }
}

/// P4, P6: 1,001 rows of 2 KiB and one row over the frame, placed first, in the
/// middle and last, by both sorts, on SQLite and on the file reference.
#[tokio::test]
async fn p4_p6_a_full_walk_returns_every_row_once_on_both_stores() {
    for big in ["tsk_0000", "tsk_0500x", "tsk_9999"] {
        let mut expected: Vec<String> = (0..1001).map(|n| format!("tsk_{n:04}")).collect();
        expected.retain(|id| id != big);
        expected.push(big.to_owned());
        expected.sort();
        let small = "a".repeat(2048);
        let large = "b".repeat(MAX_FRAME_BYTES);
        let rows: Vec<Entity> = expected
            .iter()
            .map(|id| row("task", id, if id == big { &large } else { &small }))
            .collect();

        let root = tempfile::tempdir().unwrap();
        let file = FileStorage::new(root.path());
        let db = db(Vec::new()).await;
        for storage in [&db.storage as &dyn Storage, &file] {
            let rows = rows.clone();
            storage
                .transaction(me(), Lane::Entities, move |unit| {
                    for row in rows {
                        unit.create(row)?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            for sort in ["id", "default"] {
                let (mut got, pages) = walk(storage, "task.list", sort).await;
                if sort == "id" {
                    assert_eq!(got, expected, "{big}");
                }
                got.sort();
                assert_eq!(got, expected, "{big} {sort}");
                let streamed: Vec<_> = pages.iter().filter(|p| p.parts.is_some()).collect();
                assert_eq!(streamed.len(), 1, "only the indivisible row is in parts");
                assert_eq!(ids(&streamed[0].result), [big]);
                assert!(pages.len() > 2, "2 MiB of rows take several pages");
                for page in &pages {
                    assert_eq!(page.result["total"], expected.len());
                }
            }
        }
        db.storage.close().await.unwrap();
    }
}

/// P7: escapes and multibyte text are judged on their encoded bytes.
#[tokio::test]
async fn p7_the_bound_is_on_encoded_bytes() {
    // Each character and the bytes it takes in the frame.
    for (special, width) in [
        ("\"", 2),
        ("\\", 2),
        ("\n", 2),
        ("\u{1}", 6),
        ("é", 2),
        ("𝄞", 4),
    ] {
        const PROBE: usize = 70_000;
        let db = db(vec![row("context", "r0", &"a".repeat(PROBE))]).await;
        let read = async |id: &str| {
            let request = request("context.get", json!({"key": id}), 7);
            answer(&get_as(&db.storage, &me(), &request, SEQ).await.unwrap())
        };
        let room = PROBE + MAX_FRAME_BYTES - one_line(&read("r0").await);
        for (id, encoded) in [("r1", room - 1), ("r2", room), ("r3", room + 1)] {
            // As many of the special character as go, and ASCII for the rest.
            let text = special.repeat(encoded / width) + &"a".repeat(encoded % width);
            create(&db.storage, vec![row("context", id, &text)]).await;
            let got = read(id).await;
            assert_eq!(text_of(&got.result, "context"), text, "{special:?} {id}");
            assert_eq!(got.parts.is_some(), encoded > room, "{special:?} {id}");
            if encoded == room {
                assert_eq!(one_line(&got), MAX_FRAME_BYTES, "{special:?}");
            }
        }
        db.storage.close().await.unwrap();
    }
}

// -- P8 to P11: cursors ----------------------------------------------------

/// P8: a shortened page resumes exactly, whichever kind of cursor its last row
/// takes: inline, held, looked up, or a long Task id's.
#[tokio::test]
async fn p8_a_shortened_page_resumes_from_every_kind_of_cursor() {
    let text = "a".repeat(600_000);
    let shared = "k".repeat(70_000);
    for (op, family, keys) in [
        (
            "task.list",
            "task",
            ["t1", "t2", "t3"].map(str::to_owned).to_vec(),
        ),
        (
            "task.list",
            "task",
            (1..4).map(|n| format!("{}{n}", "t".repeat(1500))).collect(),
        ),
        (
            "context.list",
            "context",
            vec!["k1".into(), "k2".into(), "k3".into()],
        ),
        (
            "context.list",
            "context",
            (1..4).map(|n| format!("{}{n}", "k".repeat(2000))).collect(),
        ),
        (
            "context.list",
            "context",
            (1..4).map(|n| format!("{shared}{n}")).collect(),
        ),
    ] {
        let db = db(keys.iter().map(|id| row(family, id, &text)).collect()).await;
        for sort in ["id", "default"] {
            if family == "context" && sort == "default" {
                continue;
            }
            let (got, pages) = walk(&db.storage, op, sort).await;
            let mut got = got;
            got.sort();
            assert_eq!(got, keys, "{op} {sort} {}", keys[0].len());
            assert_eq!(pages.len(), 3, "one row fits each frame");
        }
        db.storage.close().await.unwrap();
    }
}

/// P8: a shortened Task reply carries the cursor kind of its visible anchor.
#[tokio::test]
async fn p8_shortened_task_pages_name_the_visible_anchor_kind() {
    let long_id = format!("tsk_b{}", "b".repeat(1_500));
    let keys = ["tsk_a", long_id.as_str(), "tsk_c", "tsk_d"];
    let description = "a".repeat(600_000);
    assert!(2 * description.len() > MAX_FRAME_BYTES);
    let db = db(keys
        .iter()
        .rev()
        .map(|id| row("task", id, &description))
        .collect())
    .await;

    // The unsized page anchors on the long ID; using its cursor skips that row.
    let initial = list("task.list", 2, None);
    let full = list_page_at(&db.storage, me(), &initial, 0).await.unwrap();
    let full_ids: Vec<_> = full.items.iter().map(|item| id_of(&item.entity)).collect();
    assert_eq!(full_ids, keys[..2]);
    let full_cursor = full.next_cursor.expect("two tasks remain");
    assert_eq!(full_cursor.as_str().get(..2), Some("02"));
    let resume = list("task.list", 2, Some(full_cursor.as_str()));
    let control = answer(&list_as(&db.storage, &me(), &resume).await.unwrap());
    assert_eq!(ids(&control.result), ["tsk_c"]);

    let mut cursor = None;
    for (index, (key, expected_kind)) in keys
        .into_iter()
        .zip([Some("01"), Some("02"), Some("01"), None])
        .enumerate()
    {
        let request = list("task.list", 2, cursor.as_deref());
        let page = answer(&list_as(&db.storage, &me(), &request).await.unwrap());

        one_line(&page);
        assert_eq!(ids(&page.result), [key], "Task page {index}");
        assert_eq!(
            page.result["items"][0]["description"].as_str(),
            Some(description.as_str()),
            "Task page {index} description"
        );
        assert_eq!(page.result["total"], 4, "Task page {index} count");

        cursor = page
            .result
            .get("next_cursor")
            .map(|next| next.as_str().unwrap().to_owned());
        let kind = cursor
            .as_deref()
            .map(|next| next.get(..2).expect("SQLite cursor kind"));
        assert_eq!(kind, expected_kind, "Task page {index} anchor kind");
    }
    db.storage.close().await.unwrap();
}

/// P8: the timed SQLite cursor anchors on the row that fits in the reply.
#[tokio::test]
async fn p8_shortened_context_pages_resume_from_each_emitted_anchor_kind() {
    let keys = [
        "a".to_owned(),
        "b".repeat(2_000),
        "c".repeat(70_000),
        "d".to_owned(),
    ];
    let value = "a".repeat(600_000);
    // The two values alone exceed the frame cap for every adjacent pair.
    assert!(2 * value.len() > MAX_FRAME_BYTES);
    let db = db(keys
        .iter()
        .rev()
        .map(|key| row("context", key, &value))
        .collect())
    .await;
    let mut cursor = None;

    for (index, (key, expected_kind)) in keys
        .iter()
        .zip([Some("01"), Some("02"), Some("03"), None])
        .enumerate()
    {
        let request = list("context.list", 2, cursor.as_deref());
        let page = answer(&list_as(&db.storage, &me(), &request).await.unwrap());

        one_line(&page);
        assert_eq!(ids(&page.result), [key.as_str()], "Context page {index}");
        assert_eq!(
            page.result["items"][0]["value"].as_str(),
            Some(value.as_str())
        );

        cursor = page
            .result
            .get("next_cursor")
            .map(|next| next.as_str().unwrap().to_owned());
        let kind = cursor.as_ref().map(|next| {
            let sealed = Cursor::new(next.clone()).unwrap();
            let (_, native) = time::open(&sealed).unwrap();
            native.get(..2).expect("SQLite cursor kind").to_owned()
        });
        assert_eq!(
            kind.as_deref(),
            expected_kind,
            "Context page {index} anchor kind"
        );
    }
    db.storage.close().await.unwrap();
}

/// P9: a timed walk keeps its captured instant and its count on every page.
#[tokio::test]
async fn p9_shortened_timed_pages_keep_the_instant_and_the_total() {
    let text = "a".repeat(600_000);
    for (op, family, extra) in [
        ("context.list", "context", json!({})),
        ("message.inbox", "message", json!({"agent_id": "agt_1"})),
        ("run.list", "run", json!({"since_ms": 60_000})),
    ] {
        let db = db(["r1", "r2", "r3"].map(|id| row(family, id, &text)).to_vec()).await;
        let mut cursor: Option<String> = None;
        let mut instants = Vec::new();
        let mut got = Vec::new();
        loop {
            let mut args = extra.clone();
            args["sort"] = json!("id");
            args["with_count"] = json!(true);
            if let Some(cursor) = &cursor {
                args["cursor"] = json!(cursor);
            }
            let request = request(op, args, 7);
            let page = answer(&list_as(&db.storage, &me(), &request).await.unwrap());
            assert_eq!(page.result["total"], 3, "{op}");
            got.extend(ids(&page.result));
            let Some(next) = page.result.get("next_cursor") else {
                break;
            };
            let next = next.as_str().unwrap().to_owned();
            let sealed = Cursor::new(next.clone()).unwrap();
            instants.push(time::open(&sealed).unwrap().0);
            cursor = Some(next);
        }
        assert_eq!(got, ["r1", "r2", "r3"], "{op}");
        assert_eq!(instants.len(), 2, "{op}");
        assert_eq!(instants[0], instants[1], "{op}");
        db.storage.close().await.unwrap();
    }
}

/// P10: rows come, go and change between shortened pages; a cursor the daemon
/// no longer holds is the restart refusal and not a shifted page.
#[tokio::test]
async fn p10_changes_between_shortened_pages_neither_skip_nor_repeat_a_survivor() {
    let text = "a".repeat(600_000);
    let db = db(["r2", "r4", "r6"].map(|id| row("task", id, &text)).to_vec()).await;
    let page = async |storage: &SqliteStorage, cursor: Option<&str>| {
        list_as(storage, &me(), &list("task.list", 1000, cursor))
            .await
            .map(|reply| answer(&reply).result)
    };
    let first = page(&db.storage, None).await.unwrap();
    assert_eq!(ids(&first), ["r2"]);
    let cursor = first["next_cursor"].as_str().unwrap().to_owned();

    // The anchor goes, one row arrives behind it and one ahead, one changes.
    create(
        &db.storage,
        vec![row("task", "r1", "new"), row("task", "r5", "new")],
    )
    .await;
    db.storage
        .transaction(me(), Lane::Entities, |unit| {
            let anchor = unit.get(EntityKind::Task, "r2")?.unwrap();
            unit.delete(EntityKind::Task, "r2", anchor.revision)?;
            let changed = unit.get(EntityKind::Task, "r4")?.unwrap();
            unit.update(row("task", "r4", "changed"), changed.revision)?;
            Ok(())
        })
        .await
        .unwrap();

    let second = page(&db.storage, Some(&cursor)).await.unwrap();
    assert_eq!(ids(&second), ["r4", "r5", "r6"]);
    assert_eq!(second["total"], 4, "r1, r4, r5 and r6");

    // A daemon restart: the held cursor is refused, and a new walk is whole.
    let held = {
        let request = list("context.list", 1000, None);
        let long = "k".repeat(70_000);
        create(
            &db.storage,
            vec![
                row("context", &format!("{long}1"), &text),
                row("context", &format!("{long}2"), &text),
            ],
        )
        .await;
        answer(&list_as(&db.storage, &me(), &request).await.unwrap()).result["next_cursor"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    db.storage.close().await.unwrap();
    let reopened = open(db.root.path());
    let error = list_as(&reopened, &me(), &list("context.list", 1000, Some(&held)))
        .await
        .unwrap_err();
    assert!(orch_proto::v3::page::is_invalid_cursor(&error), "{error:?}");
    let (again, _) = walk(&reopened, "context.list", "id").await;
    assert_eq!(again.len(), 2);
    reopened.close().await.unwrap();
}

/// P11: a `--limit` page cut to fewer rows continues at the next row.
#[tokio::test]
async fn p11_the_cursor_of_a_cut_page_continues_at_the_next_row() {
    let text = "a".repeat(400_000);
    let rows = ["r1", "r2", "r3", "r4", "r5"];
    let db = db(rows.map(|id| row("task", id, &text)).to_vec()).await;
    let first = answer(
        &list_as(&db.storage, &me(), &list("task.list", 1000, None))
            .await
            .unwrap(),
    );
    assert_eq!(ids(&first.result), ["r1", "r2"]);
    let cursor = first.result["next_cursor"].as_str().unwrap();
    let next = list("task.list", 1, Some(cursor));
    let second = answer(&list_as(&db.storage, &me(), &next).await.unwrap());
    assert_eq!(ids(&second.result), ["r3"]);
    db.storage.close().await.unwrap();
}

// -- P12: authorization ----------------------------------------------------

/// A storage that must not be read.
struct Unread;

#[async_trait::async_trait]
impl Storage for Unread {
    async fn read(&self, _: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
        panic!("a refused principal reaches no storage")
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> StoreResult<()> {
        panic!("a read writes nothing")
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> StoreResult<()> {
        panic!("a read writes nothing")
    }
}

/// P12: refused before any read, with no size, id or part disclosed.
#[tokio::test]
async fn p12_a_refused_principal_learns_nothing_of_a_row() {
    let outsider = owner("me", "other");
    let refused = |error: ErrorBody| {
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert!(
            !error.message.as_str().contains("r1"),
            "{}",
            error.message.as_str()
        );
    };
    for (op, family) in GETS {
        let request = request(op, get_args(family, "r1"), 7);
        refused(get_as(&Unread, &outsider, &request, SEQ).await.unwrap_err());
    }
    for (op, _) in LISTS {
        refused(
            list_as(&Unread, &outsider, &list(op, 2, None))
                .await
                .unwrap_err(),
        );
    }
    for (op, args) in [
        ("goal.progress", json!({"id": "r1"})),
        ("team.for_agent", json!({"agent_id": "r1"})),
        ("task.definition.get", json!({"id": "r1"})),
        ("agent.definition.get", json!({"id": "r1"})),
    ] {
        let request = request(op, args, 7);
        refused(get_as(&Unread, &outsider, &request, SEQ).await.unwrap_err());
    }
}

// -- the ceiling ------------------------------------------------------------

/// Beyond the ceiling the refusal names the entity, and a walk ends on it with
/// the rows before it and nothing of the row.
#[tokio::test]
async fn p6_a_result_over_the_ceiling_is_refused_by_name() {
    let root = tempfile::tempdir().unwrap();
    let file = FileStorage::new(root.path());
    // Stored text stops at 64 MiB; each control character is six bytes on the wire.
    let over = "\u{1}".repeat(CEILING / 6 + 1);
    create(
        &file,
        vec![row("context", "k1", "small"), row("context", "k2", &over)],
    )
    .await;
    let get = request("context.get", json!({"key": "k2"}), 7);
    let error = get_as(&file, &me(), &get, SEQ).await.unwrap_err();
    let message = "context k2: the result is more than the 100663296-byte local transport bound";
    assert_eq!(error.message.as_str(), message);
    assert_eq!(
        (error.exit_code, error.execution),
        (1, Execution::NotExecuted)
    );

    let first = answer(
        &list_as(&file, &me(), &list("context.list", 1000, None))
            .await
            .unwrap(),
    );
    assert_eq!(ids(&first.result), ["k1"]);
    let cursor = first.result["next_cursor"].as_str().unwrap();
    let next = list("context.list", 1000, Some(cursor));
    let error = list_as(&file, &me(), &next).await.unwrap_err();
    assert_eq!(error.message.as_str(), message);
}

// The `context.get` body of row `k2`, on either side of the stored value. The
// revision is one digit wide both before and after the update.
const BEFORE_VALUE: &[u8] = br#"{"key":"k2","value":""#;
const AFTER_VALUE: &[u8] = br#"","created_at":"2026-01-10T00:00:00.000Z","updated_at":"2026-01-10T00:00:00.000Z","revision":1}"#;
/// Control characters, of six encoded bytes each, that fit below the ceiling.
const CONTROLS: usize = (CEILING - BEFORE_VALUE.len() - AFTER_VALUE.len()) / 6;
/// Source characters between two block numbers. A block encodes to 196,608
/// bytes, so every part of 256 KiB holds a block number that no other has.
const BLOCK: usize = 32_768;

/// The control character at `i`: U+0001, except that each block starts with its
/// number in three digits, written as U+0010 to U+0019.
fn control(i: usize) -> u8 {
    let block = i / BLOCK;
    match i % BLOCK {
        0 => 0x10 + (block / 100) as u8,
        1 => 0x10 + (block / 10 % 10) as u8,
        2 => 0x10 + (block % 10) as u8,
        _ => 1,
    }
}

/// The controls and then `tail`, in one allocation.
fn edge_value(tail: &str) -> String {
    let mut value = Vec::with_capacity(CONTROLS + tail.len());
    value.resize(CONTROLS, 1);
    for (block, chars) in value.chunks_mut(BLOCK).enumerate() {
        for (i, byte) in chars.iter_mut().take(3).enumerate() {
            *byte = control(block * BLOCK + i);
        }
    }
    value.extend_from_slice(tail.as_bytes());
    String::from_utf8(value).expect("control characters and ASCII")
}

/// The length of the whole body when row `k2` holds `value`.
fn body_len(value: &str) -> usize {
    let quoted = serde_json::to_string(value).unwrap();
    BEFORE_VALUE.len() + (quoted.len() - 2) + AFTER_VALUE.len()
}

/// Fill `out` with `len` bytes, from offset `at`, of the body whose value ends
/// in `aaaa`. They come from the fixture's recipe and not from an encoder.
fn expected_body(at: usize, len: usize, out: &mut Vec<u8>) {
    let controls_at = BEFORE_VALUE.len();
    let tail_at = controls_at + 6 * CONTROLS;
    out.clear();
    while out.len() < len {
        let position = at + out.len();
        let escaped;
        let piece: &[u8] = if position < controls_at {
            &BEFORE_VALUE[position..]
        } else if position < tail_at {
            let i = position - controls_at;
            let code = control(i / 6);
            escaped = [b'\\', b'u', b'0', b'0', b'0' + code / 16, b'0' + code % 16];
            &escaped[i % 6..]
        } else if position < tail_at + 4 {
            &b"aaaa"[position - tail_at..]
        } else {
            &AFTER_VALUE[position - tail_at - 4..]
        };
        out.extend_from_slice(&piece[..piece.len().min(len - out.len())]);
    }
}

/// Read the reply of a body exactly at the ceiling, holding one line at a time.
/// Each decoded part is compared at its own offset, so parts that are moved,
/// repeated or lost fail even under a digest that matches what was sent. A
/// failure names a part and an offset and never prints the payload.
fn check_ceiling_reply(reply: &ReadReply) {
    let mut lines = reply.lines();
    let mut expected = Vec::with_capacity(limits::MAX_CHUNK_BYTES);
    let mut digest = Sha256::new();
    let (mut parts, mut at, mut split_escapes) = (0u64, 0usize, 0usize);
    let controls = BEFORE_VALUE.len()..BEFORE_VALUE.len() + 6 * CONTROLS;
    let summary = loop {
        let line = lines.next().expect("a terminal line");
        let (end, line) = line.split_last().expect("a line that is not empty");
        assert!(
            *end == b'\n' && !line.contains(&b'\n'),
            "line {parts} does not end in its only LF"
        );
        assert!(line.len() <= MAX_FRAME_BYTES, "line {parts} is oversized");
        let frame: Value = serde_json::from_slice(line).unwrap();
        if frame.get("part").is_none() {
            assert!(line.len() < 512, "a last line of {} bytes", line.len());
            break frame;
        }
        assert_eq!(frame["id"], 7, "part {parts}");
        assert_eq!(frame["part"]["n"], parts);
        assert_eq!(frame["part"]["kind"], "result_chunk", "part {parts}");
        let data = frame["part"]["data"].as_str().expect("base64 text");
        let span = STANDARD.decode(data).expect("standard base64");
        assert!(
            !span.is_empty() && span.len() <= limits::MAX_CHUNK_BYTES,
            "part {parts} carries {} bytes",
            span.len()
        );
        assert!(
            at + span.len() <= CEILING,
            "part {parts} passes the ceiling"
        );
        if controls.contains(&at) && !(at - controls.start).is_multiple_of(6) {
            split_escapes += 1;
        }
        expected_body(at, span.len(), &mut expected);
        assert!(
            span == expected,
            "part {parts} differs at body offset {}",
            at + span
                .iter()
                .zip(&expected)
                .take_while(|(got, want)| got == want)
                .count()
        );
        digest.update(&span);
        at += span.len();
        parts += 1;
    };
    assert!(lines.next().is_none(), "a line follows the last frame");
    assert!(parts > 1, "{parts} parts");
    assert!(split_escapes > 0, "no part starts inside an escape");
    assert_eq!(at, CEILING);
    let sha256: String = digest
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        summary,
        json!({
            "id": 7,
            "ok": {"streamed": true, "encoding": "json_utf8", "bytes": CEILING, "sha256": sha256},
            "commit_seq": SEQ,
        })
    );
}

/// A value SQLite stored and read back is answered in parts when its body is
/// exactly at the ceiling. The page that holds only that row is over it, by the
/// envelope of the page. One encoded byte more, in as many stored bytes, is
/// refused by name: the counted page before it is whole, and the resumed list
/// and the point read answer alike.
#[tokio::test]
async fn p6_sqlite_context_refuses_an_over_ceiling_value_by_name() {
    let exact = edge_value("aaaa");
    // The quote is one stored byte, as `a` is, and two on the wire.
    let over = edge_value("aaa\"");
    assert_eq!((BEFORE_VALUE.len(), AFTER_VALUE.len()), (21, 95));
    assert_eq!(CONTROLS, 16_777_196);
    assert_eq!((exact.len(), over.len()), (16_777_200, 16_777_200));
    assert_eq!(body_len(&exact), CEILING);
    assert_eq!(body_len(&over), CEILING + 1);

    let db = db(vec![
        row("context", "k1", "small"),
        context_row("k2", exact),
    ])
    .await;
    let get = request("context.get", json!({"key": "k2"}), 7);
    check_ceiling_reply(
        &get_as(&db.storage, &me(), &get, SEQ)
            .await
            .expect("a body at the ceiling is answered"),
    );
    let refusal = (
        ErrorCode::General,
        1,
        Execution::NotExecuted,
        "context k2: the result is more than the 100663296-byte local transport bound",
    );

    // Still at revision 1: the row is at the ceiling, and `{"items":[` with
    // `],"total":2}` puts its page 22 bytes over.
    let early = answer(
        &list_as(&db.storage, &me(), &list("context.list", 1, None))
            .await
            .unwrap(),
    );
    assert_eq!(ids(&early.result), ["k1"]);
    let cursor = early.result["next_cursor"].as_str().unwrap();
    let next = list("context.list", 1, Some(cursor));
    let Err(page) = list_as(&db.storage, &me(), &next).await else {
        panic!("a page was answered over the ceiling");
    };
    assert_eq!(
        (
            page.code,
            page.exit_code,
            page.execution,
            page.message.as_str()
        ),
        refusal
    );

    let replacement = context_row("k2", over);
    let revision = db
        .storage
        .transaction(me(), Lane::Entities, move |unit| {
            unit.update(replacement, Revision::ONE)
                .map(|record| record.revision.get())
        })
        .await
        .unwrap();
    assert_eq!(revision, 2);

    // A limit of one keeps the oversized row out of the first page's encoding.
    let first = answer(
        &list_as(&db.storage, &me(), &list("context.list", 1, None))
            .await
            .unwrap(),
    );
    one_line(&first);
    assert_eq!(ids(&first.result), ["k1"]);
    assert_eq!(first.result["items"][0]["value"], "small");
    assert_eq!(first.result["total"], 2);
    let cursor = first.result["next_cursor"].as_str().unwrap();
    assert!(!cursor.is_empty());

    let next = list("context.list", 1, Some(cursor));
    // `unwrap_err` would print the whole reply that it did not expect.
    let Err(resumed) = list_as(&db.storage, &me(), &next).await else {
        panic!("the resumed list answered over the ceiling");
    };
    let Err(point) = get_as(&db.storage, &me(), &get, SEQ).await else {
        panic!("the point read answered over the ceiling");
    };
    for error in [resumed, point] {
        assert_eq!(
            (
                error.code,
                error.exit_code,
                error.execution,
                error.message.as_str()
            ),
            refusal
        );
    }
    db.storage.close().await.unwrap();
}

/// The tasks of one `goal.get` are bounded together: the refusal names the goal.
#[tokio::test]
async fn p6_a_goal_whose_tasks_are_over_the_ceiling_is_refused_by_name() {
    let half = "\u{1}".repeat(CEILING / 12 + 1);
    let root = tempfile::tempdir().unwrap();
    let file = FileStorage::new(root.path());
    create(
        &file,
        vec![
            row("goal", "goal_0", "g"),
            row("task", "tsk_1", &half),
            row("task", "tsk_2", &half),
        ],
    )
    .await;
    let get = request("goal.get", json!({"id": "goal_0"}), 7);
    let error = get_as(&file, &me(), &get, SEQ).await.unwrap_err();
    assert_eq!(
        error.message.as_str(),
        "goal goal_0: the result is more than the 100663296-byte local transport bound"
    );
    assert_eq!(
        (error.exit_code, error.execution),
        (1, Execution::NotExecuted)
    );
}

/// SQLite restores both descriptions before `goal.get` applies the combined bound.
#[tokio::test]
async fn p6_sqlite_goal_whose_tasks_are_over_the_ceiling_is_refused_by_name() {
    // Each escaped description fits alone, but together they exceed the ceiling.
    let half = "\u{1}".repeat(CEILING / 12 + 1);
    let db = db(vec![
        row("goal", "goal_0", "g"),
        row("task", "tsk_1", &half),
        row("task", "tsk_2", &half),
    ])
    .await;
    let get = request("goal.get", json!({"id": "goal_0"}), 7);
    let error = get_as(&db.storage, &me(), &get, SEQ).await.unwrap_err();
    assert_eq!(
        (
            error.code,
            error.exit_code,
            error.execution,
            error.message.as_str()
        ),
        (
            ErrorCode::General,
            1,
            Execution::NotExecuted,
            "goal goal_0: the result is more than the 100663296-byte local transport bound"
        )
    );
    db.storage.close().await.unwrap();
}

// -- P13, P14: parity --------------------------------------------------------

fn goal_task(n: usize, status: &str, updated: &str) -> Entity {
    let mut value = task_value(&format!("tsk_{n:04}"), "d");
    value["status"] = json!(status);
    value["updated_at"] = json!(updated);
    entity("task", value)
}

/// `goal.get` is one answer: the goal, every linked task in the order of 1.0
/// (status, then newest update, then stored order) and the progress note.
#[tokio::test]
async fn goal_get_returns_the_goal_all_its_tasks_and_its_progress() {
    let newer = "2026-01-11T00:00:00.000Z";
    // More tasks than one storage page, so the collection has to continue.
    let mut tasks: Vec<Entity> = (0..1002).map(|n| goal_task(n, "todo", AT)).collect();
    tasks.push(goal_task(2000, "done", newer));
    tasks.push(goal_task(2001, "todo", newer));
    tasks.push(goal_task(2002, "in_progress", AT));
    let mut other = task_value("tsk_other", "d");
    other["goalId"] = json!("goal_9");
    tasks.push(entity("task", other));
    tasks.push(row("goal", "goal_0", "the goal"));
    tasks.push(row("context", "goal_0-progress", "half way"));
    let db = db(Vec::new()).await;
    db.storage
        .transaction(me(), Lane::Entities, move |unit| {
            for row in tasks {
                unit.create(row)?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let get = async || {
        let request = request("goal.get", json!({"id": "goal_0"}), 7);
        answer(&get_as(&db.storage, &me(), &request, SEQ).await.unwrap())
    };

    let got = get().await;
    let goal: Goal = serde_json::from_value(got.result["goal"].clone()).unwrap();
    assert_eq!(goal.description, "the goal");
    assert_eq!(got.result["goal"]["revision"], 1);
    assert_eq!(got.result["progress"], "half way");
    let listed: Vec<Task> = serde_json::from_value(got.result["tasks"].clone()).unwrap();
    let listed: Vec<&str> = listed.iter().map(|t| t.id.as_str()).collect();
    let mut expected = vec!["tsk_2002".to_owned(), "tsk_2001".to_owned()];
    expected.extend((0..1002).map(|n| format!("tsk_{n:04}")));
    expected.push("tsk_2000".to_owned());
    assert_eq!(listed, expected);

    // An expired progress note is absent, as `context.get` reads it.
    db.storage
        .transaction(me(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Context, "goal_0-progress")?.unwrap();
            let Entity::Context(mut entry) = row.entity else {
                unreachable!("a context row")
            };
            entry.expires_at = Some("2000-01-01T00:00:00.000Z".into());
            unit.update(Entity::Context(entry), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    assert!(get().await.result.get("progress").is_none());
    let missing = request("goal.get", json!({"id": "goal_none"}), 7);
    let error = get_as(&db.storage, &me(), &missing, SEQ).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::NotFound);
    db.storage.close().await.unwrap();
}

/// `agent.get` carries `effective_config` only when asked, from the agent's own
/// mode, the project's stored one, or the default.
#[tokio::test]
async fn agent_get_reports_the_effective_prompt_mode_as_1_0_does() {
    let mut own = json!(row("agent", "agt_own", "r"))["value"].clone();
    own["config"] = json!({"prompt_mode": "eco"});
    let db = db(vec![entity("agent", own), row("agent", "agt_plain", "r")]).await;
    let get = async |id: &str, effective: bool| {
        let args = json!({"id": id, "effective": effective});
        let request = request("agent.get", args, 7);
        get_as(&db.storage, &me(), &request, SEQ)
            .await
            .map(|reply| answer(&reply).result)
    };
    let config =
        |mode: PromptMode, source: &str| json!({"prompt_mode": mode, "prompt_mode_source": source});

    let bare = get("agt_plain", false).await.unwrap();
    assert_eq!(bare["agent"]["id"], "agt_plain");
    assert_eq!(bare["agent"]["revision"], 1);
    assert!(bare.get("effective_config").is_none());
    assert_eq!(
        get("agt_plain", true).await.unwrap()["effective_config"],
        config(PromptMode::Normal, "project")
    );

    let project = |value: &str| {
        Entity::Config(ConfigEntry {
            key: "defaults.agent.prompt_mode".into(),
            value: value.into(),
        })
    };
    create(&db.storage, vec![project(r#""eco""#)]).await;
    assert_eq!(
        get("agt_plain", true).await.unwrap()["effective_config"],
        config(PromptMode::Eco, "project")
    );
    assert_eq!(
        get("agt_own", true).await.unwrap()["effective_config"],
        config(PromptMode::Eco, "agent")
    );

    db.storage
        .transaction(me(), Lane::Entities, move |unit| {
            let row = unit
                .get(EntityKind::Config, "defaults.agent.prompt_mode")?
                .unwrap();
            unit.update(project("loud"), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
    let error = get("agt_plain", true).await.unwrap_err();
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(
        error.message.as_str(),
        "the stored project prompt mode is not valid"
    );
    let missing = get("agt_none", true).await.unwrap_err();
    assert_eq!(missing.code, ErrorCode::NotFound);
    db.storage.close().await.unwrap();
}

/// P14: a value that `context.set` accepts in one frame and `context.get` cannot
/// answer in one frame is read back whole.
#[tokio::test]
async fn p14_a_value_written_in_the_read_window_is_read_back_whole() {
    // The longest value of control characters and ASCII whose set frame fits.
    let set = |value: &str| {
        json!({"id": 7, "req": {"op": "context.set", "args": {"key": "k", "value": value}}})
            .to_string()
    };
    let room = MAX_FRAME_BYTES - set("").len();
    let value = "\u{1}".repeat(room / 6) + &"a".repeat(room % 6);
    assert_eq!(set(&value).len(), MAX_FRAME_BYTES);
    assert!(
        RequestFrame3::parse(&set(&value)).is_ok(),
        "the write is admitted"
    );

    let db = db(vec![row("context", "k", &value)]).await;
    let request = request("context.get", json!({"key": "k"}), 7);
    let got = answer(&get_as(&db.storage, &me(), &request, SEQ).await.unwrap());
    assert!(got.parts.is_some());
    assert_eq!(got.result["value"], value);
    db.storage.close().await.unwrap();
}

/// A team row survives the round trip in the shape 1.0 gives it.
#[tokio::test]
async fn a_streamed_entity_decodes_as_the_stored_domain_value() {
    let text = "n".repeat(MAX_FRAME_BYTES);
    let stored = row("team", "r1", &text);
    let db = db(vec![stored.clone()]).await;
    let request = request("team.get", json!({"id": "r1"}), 7);
    let got = answer(&get_as(&db.storage, &me(), &request, SEQ).await.unwrap());
    let team: Team = serde_json::from_value(got.result).unwrap();
    assert_eq!(Entity::Team(Box::new(team)), stored);
    db.storage.close().await.unwrap();
}

// -- goal.progress and team.for_agent ---------------------------------------

/// The progress note of `goal`.
fn note(goal: &str, text: &str) -> Entity {
    context_row(&format!("{goal}-progress"), text.into())
}

async fn progress<S: Storage + ?Sized>(storage: &S, goal: &str) -> Result<ReadReply, ErrorBody> {
    let request = request("goal.progress", json!({"id": goal}), 7);
    get_as(storage, &me(), &request, SEQ).await
}

/// `goal.progress` is the live note or `null`, as protocol 2 answers it: the
/// goal itself is not looked up.
#[tokio::test]
async fn goal_progress_returns_the_live_note_or_null() {
    let mut old = note("goal_2", "stale");
    let Entity::Context(entry) = &mut old else {
        unreachable!("a context row")
    };
    entry.expires_at = Some("2000-01-01T00:00:00.000Z".into());
    let db = db(vec![note("goal_1", "half way"), old]).await;
    for (goal, expected) in [
        ("goal_1", json!("half way")),
        ("goal_2", Value::Null),
        ("goal_3", Value::Null),
    ] {
        let got = answer(&progress(&db.storage, goal).await.unwrap());
        assert_eq!(got.result, expected, "{goal}");
    }
    db.storage.close().await.unwrap();
}

/// The frame bound is on the encoded note, and over it the note goes in parts.
#[tokio::test]
async fn goal_progress_is_one_frame_up_to_the_bound_on_encoded_bytes() {
    const PROBE: usize = 70_000;
    for (special, width) in [("a", 1), ("\"", 2), ("\u{1}", 6), ("é", 2), ("𝄞", 4)] {
        let db = db(vec![note("goal_0", &"a".repeat(PROBE))]).await;
        let read = async |goal: &str| answer(&progress(&db.storage, goal).await.unwrap());
        let room = PROBE + MAX_FRAME_BYTES - one_line(&read("goal_0").await);
        for (goal, encoded) in [("goal_1", room - 1), ("goal_2", room), ("goal_3", room + 1)] {
            let text = special.repeat(encoded / width) + &"a".repeat(encoded % width);
            create(&db.storage, vec![note(goal, &text)]).await;
            let got = read(goal).await;
            assert_eq!(got.result, json!(text), "{special:?} {goal}");
            assert_eq!(got.parts.is_some(), encoded > room, "{special:?} {goal}");
            if encoded == room {
                assert_eq!(one_line(&got), MAX_FRAME_BYTES, "{special:?}");
            }
        }
        // The note of `goal_2` is at the bound, so one more digit of
        // `commit_seq` or of the request id sends it in parts.
        for (request_id, commit_seq) in [(7, 10), (10, SEQ)] {
            let request = request("goal.progress", json!({"id": "goal_2"}), request_id);
            let got = answer(
                &get_as(&db.storage, &me(), &request, commit_seq)
                    .await
                    .unwrap(),
            );
            assert!(
                got.parts.is_some(),
                "{special:?}: request {request_id}, commit_seq {commit_seq}"
            );
        }
        db.storage.close().await.unwrap();
    }
}

/// A note whose body is at the ceiling, or one byte under it, is answered whole.
/// One encoded byte more, in as many stored bytes, is refused by the goal's
/// name.
#[tokio::test]
async fn goal_progress_over_the_ceiling_is_refused_by_name() {
    // Two quotes around the control characters and four bytes of text.
    let value = |tail: &str| "\u{1}".repeat((CEILING - 2) / 6) + tail;
    let (exact, over) = (value("aaaa"), value("aaa\""));
    assert_eq!(exact.len(), over.len());
    assert_eq!(serde_json::to_string(&exact).unwrap().len(), CEILING);
    assert_eq!(serde_json::to_string(&over).unwrap().len(), CEILING + 1);

    let db = db(vec![note("goal_1", &exact), note("goal_2", &over)]).await;
    let under = value("aaa");
    assert_eq!(serde_json::to_string(&under).unwrap().len(), CEILING - 1);
    create(&db.storage, vec![note("goal_0", &under)]).await;
    let got = answer(&progress(&db.storage, "goal_0").await.unwrap());
    assert!(got.parts.is_some());
    assert!(
        got.result.as_str() == Some(under.as_str()),
        "the note under the ceiling is not whole"
    );

    let got = answer(&progress(&db.storage, "goal_1").await.unwrap());
    assert!(got.parts.is_some());
    // `assert_eq!` would print the note.
    assert!(
        got.result.as_str() == Some(exact.as_str()),
        "the note is not whole"
    );

    let Err(error) = progress(&db.storage, "goal_2").await else {
        panic!("a note was answered over the ceiling");
    };
    assert_eq!(
        (
            error.code,
            error.exit_code,
            error.execution,
            error.message.as_str()
        ),
        (
            ErrorCode::General,
            1,
            Execution::NotExecuted,
            "goal goal_2: the result is more than the 100663296-byte local transport bound"
        )
    );
    db.storage.close().await.unwrap();
}

fn team_value(
    id: &str,
    created_at: &str,
    status: &str,
    members: &[&str],
    description: &str,
) -> Value {
    let members: Vec<Value> = members
        .iter()
        .map(|agent| json!({"agent_id": agent, "role": "member", "joined_at": AT}))
        .collect();
    json!({
        "id": id, "name": id, "description": description, "status": status,
        "members": members, "task_pool": [], "lead_agent_id": "agt_0",
        "created_at": created_at, "updated_at": AT, "config": {"auto_claim": false},
    })
}

fn team(id: &str, created_at: &str, status: &str, members: &[&str]) -> Entity {
    entity("team", team_value(id, created_at, status, members, "d"))
}

async fn team_for<S: Storage + ?Sized>(storage: &S, agent: &str) -> Result<ReadReply, ErrorBody> {
    let request = request("team.for_agent", json!({"agent_id": agent}), 7);
    get_as(storage, &me(), &request, SEQ).await
}

/// `team.for_agent` answers the first active team with the agent in the team
/// list's default order, creation text then id, on SQLite and on the file
/// reference.
#[tokio::test]
async fn team_for_agent_takes_the_first_active_team_in_list_order() {
    const EARLY: &str = "2026-01-09T00:00:00.000Z";
    const LATE: &str = "2026-01-11T00:00:00.000Z";
    let rows = vec![
        // Stored first and first by id, but created later.
        team("tm_a", LATE, "active", &["agt_1", "agt_2"]),
        team("tm_c", EARLY, "active", &["agt_1"]),
        team("tm_b", EARLY, "active", &["agt_0", "agt_1"]),
        // Earlier than every other, but not active.
        team("tm_d", "2026-01-08T00:00:00.000Z", "disbanded", &["agt_1"]),
        team("tm_e", EARLY, "paused", &["agt_3"]),
    ];
    let root = tempfile::tempdir().unwrap();
    let file = FileStorage::new(root.path());
    let db = db(Vec::new()).await;
    for storage in [&db.storage as &dyn Storage, &file] {
        // With no team stored, the one page is empty and has no cursor.
        let got = answer(&team_for(storage, "agt_1").await.unwrap());
        assert_eq!(got.result, Value::Null, "no teams");
        create(storage, rows.clone()).await;
        storage
            .transaction(me(), Lane::Entities, |unit| {
                let row = unit.get(EntityKind::Team, "tm_b")?.unwrap();
                unit.update(row.entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        for (agent, expected) in [("agt_1", "tm_b"), ("agt_2", "tm_a")] {
            let got = answer(&team_for(storage, agent).await.unwrap());
            assert_eq!(got.result["id"], expected, "{agent}");
            let revision = if expected == "tm_b" { 2 } else { 1 };
            assert_eq!(got.result["revision"], revision, "{agent}");
        }
        for agent in ["agt_3", "agt_9"] {
            let got = answer(&team_for(storage, agent).await.unwrap());
            assert_eq!(got.result, Value::Null, "{agent}");
        }
    }
    db.storage.close().await.unwrap();
}

/// A team past the first page of the walk is found, from one snapshot.
#[tokio::test]
async fn team_for_agent_walks_every_page_of_one_snapshot() {
    let mut rows: Vec<Entity> = (0..1000)
        .map(|n| team(&format!("tm_{n:04}"), AT, "active", &[]))
        .collect();
    rows.push(team("tm_9999", AT, "active", &["agt_1"]));
    let storage = Counting::new();
    storage
        .inner
        .transaction(me(), Lane::Entities, move |unit| {
            for row in rows {
                unit.create(row)?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let got = answer(&team_for(&*storage, "agt_1").await.unwrap());
    assert_eq!(got.result["id"], "tm_9999");
    assert_eq!(storage.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// The frame bound is on the encoded team, and over it the team goes in parts.
#[tokio::test]
async fn team_for_agent_is_one_frame_up_to_the_bound_on_encoded_bytes() {
    const PROBE: usize = 70_000;
    // Each team has an agent of its own; every id has the same width.
    let team_of_agent = |n: usize, description: &str| {
        let (id, agent) = (format!("tm_{n}"), format!("agt_{n}"));
        let value = team_value(&id, AT, "active", &[agent.as_str()], description);
        entity("team", value)
    };
    for (special, width) in [("a", 1), ("\"", 2), ("\u{1}", 6), ("é", 2), ("𝄞", 4)] {
        let db = db(vec![team_of_agent(0, &"a".repeat(PROBE))]).await;
        let read = async |n: usize, request_id: u64, commit_seq: u64| {
            let args = json!({"agent_id": format!("agt_{n}")});
            let request = request("team.for_agent", args, request_id);
            answer(
                &get_as(&db.storage, &me(), &request, commit_seq)
                    .await
                    .unwrap(),
            )
        };
        let room = PROBE + MAX_FRAME_BYTES - one_line(&read(0, 7, SEQ).await);
        for (n, encoded) in [(1, room - 1), (2, room), (3, room + 1)] {
            let text = special.repeat(encoded / width) + &"a".repeat(encoded % width);
            create(&db.storage, vec![team_of_agent(n, &text)]).await;
            let got = read(n, 7, SEQ).await;
            assert_eq!(got.parts.is_some(), encoded > room, "{special:?} tm_{n}");
            if encoded <= room {
                let short = room - encoded;
                assert_eq!(one_line(&got), MAX_FRAME_BYTES - short, "{special:?}");
            }
            assert_eq!(got.result["id"], format!("tm_{n}"), "{special:?}");
            assert!(
                got.result["description"].as_str() == Some(text.as_str()),
                "{special:?} tm_{n}: not whole"
            );
        }
        // The digits of `commit_seq` and of the request id count.
        assert!(
            read(2, 7, 10).await.parts.is_some(),
            "{special:?} commit_seq 10"
        );
        assert!(
            read(2, 10, SEQ).await.parts.is_some(),
            "{special:?} request id 10"
        );
        db.storage.close().await.unwrap();
    }
}

/// The team found has the same ceiling, and its refusal names that team, not
/// the agent asked about.
#[tokio::test]
async fn team_for_agent_over_the_ceiling_is_refused_by_the_team_name() {
    let mut empty = team_value("tm_1", AT, "active", &["agt_1"], "");
    empty["revision"] = json!(1);
    // Control characters are six bytes each; ASCII takes the remainder.
    let room = CEILING - serde_json::to_string(&empty).unwrap().len();
    let (controls, rest) = (room / 6 - 1, room % 6 + 6);
    let exact = "\u{1}".repeat(controls) + &"a".repeat(rest);
    let over = "\u{1}".repeat(controls) + &"a".repeat(rest - 1) + "\"";
    assert_eq!(exact.len(), over.len());

    let db = db(vec![
        entity("team", team_value("tm_1", AT, "active", &["agt_1"], &exact)),
        entity("team", team_value("tm_2", AT, "active", &["agt_2"], &over)),
    ])
    .await;
    // One byte under the ceiling, in a scope of its own to free it early.
    {
        let under = "\u{1}".repeat(controls) + &"a".repeat(rest - 1);
        let row = team_value("tm_3", AT, "active", &["agt_3"], &under);
        create(&db.storage, vec![entity("team", row)]).await;
        let got = answer(&team_for(&db.storage, "agt_3").await.unwrap());
        assert!(got.parts.is_some());
        assert_eq!(got.result["id"], "tm_3");
        assert_eq!(
            serde_json::to_string(&got.result).unwrap().len(),
            CEILING - 1
        );
        assert!(
            got.result["description"].as_str() == Some(under.as_str()),
            "the team under the ceiling is not whole"
        );
    }
    let got = answer(&team_for(&db.storage, "agt_1").await.unwrap());
    assert!(got.parts.is_some());
    assert_eq!(got.result["id"], "tm_1");
    assert!(
        got.result["description"].as_str() == Some(exact.as_str()),
        "the team is not whole"
    );

    let Err(error) = team_for(&db.storage, "agt_2").await else {
        panic!("a team was answered over the ceiling");
    };
    assert_eq!(
        (
            error.code,
            error.exit_code,
            error.execution,
            error.message.as_str()
        ),
        (
            ErrorCode::General,
            1,
            Execution::NotExecuted,
            "team tm_2: the result is more than the 100663296-byte local transport bound"
        )
    );
    db.storage.close().await.unwrap();
}

// -- task.definition.get and agent.definition.get ---------------------------

/// Each definition get, its row family and the free-text field of the row.
const DEFINITIONS: [(&str, &str, &str); 2] = [
    ("task.definition.get", "task", "description"),
    ("agent.definition.get", "agent", "role"),
];

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The authored fields a definition result carries. It has no member but the
/// document and the digest of the document's bytes.
fn authored(result: &Value) -> Value {
    let members: Vec<_> = result.as_object().unwrap().keys().collect();
    assert_eq!(members, ["document", "digest"]);
    let document = result["document"].as_str().unwrap();
    assert!(
        result["digest"] == sha256_hex(document.as_bytes()),
        "the digest is not that of the document"
    );
    serde_json::from_str(document).unwrap()
}

/// The document is the authored projection of protocol 2 and nothing else: no
/// revision, no runtime field and no host capability. A change of runtime fields
/// moves the revision and leaves the digest, on SQLite and on the file
/// reference.
#[tokio::test]
async fn definition_gets_return_the_authored_fields_and_the_apply_digest() {
    let task = entity(
        "task",
        json!({
            "id": "tsk_1", "title": "T \"q\"", "description": "line\nnext", "status": "todo",
            "priority": 3, "labels": ["b", "a", "b"], "created_at": AT, "updated_at": AT,
            "attempts": 2, "max_attempts": 3, "feedback": "again", "goalId": "goal_0",
        }),
    );
    // The names of `env` are not in sorted order.
    let agent = entity(
        "agent",
        json!({
            "id": "agt_1", "name": "worker", "adapter": "shell", "role": "reviews",
            "config": {
                "model": "m-1", "env": {"ZED": "1", "ALPHA": "2"}, "system_prompt": "s",
                "skills": ["b", "a"],
            },
            "status": "running", "autonomous": true, "capabilities": ["stored-capability"],
            "stats": {"tasks_completed":1, "tasks_failed":2, "total_runs":3, "total_runtime_ms":4},
        }),
    );
    // No role, so the document has no `role` member.
    let plain = entity(
        "agent",
        json!({
            "id": "agt_2", "name": "plain", "adapter": "shell", "config": {}, "status": "idle",
            "stats": {"tasks_completed":0, "tasks_failed":0, "total_runs":0, "total_runtime_ms":0},
        }),
    );
    let cases = [
        (
            "task.definition.get",
            "tsk_1",
            r#"{"title":"T \"q\"","description":"line\nnext","priority":3,"labels":["b","a","b"]}"#,
        ),
        (
            "agent.definition.get",
            "agt_1",
            r#"{"name":"worker","adapter":"shell","config":{"model":"m-1","env":{"ZED":"1","ALPHA":"2"},"system_prompt":"s","skills":["b","a"]},"role":"reviews"}"#,
        ),
        (
            "agent.definition.get",
            "agt_2",
            r#"{"name":"plain","adapter":"shell","config":{}}"#,
        ),
    ];
    let root = tempfile::tempdir().unwrap();
    let file = FileStorage::new(root.path());
    let db = db(Vec::new()).await;
    for storage in [&db.storage as &dyn Storage, &file] {
        create(storage, vec![task.clone(), agent.clone(), plain.clone()]).await;
        let read = async |op: &str, id: &str| {
            let request = request(op, json!({"id": id}), 7);
            answer(&get_as(storage, &me(), &request, SEQ).await.unwrap()).result
        };
        for (op, id, document) in cases {
            let expected = json!({"document": document, "digest": sha256_hex(document.as_bytes())});
            assert_eq!(read(op, id).await, expected, "{op} {id}");
        }

        let revisions = storage
            .transaction(me(), Lane::Entities, |unit| {
                let mut row = unit.get(EntityKind::Task, "tsk_1")?.unwrap();
                let Entity::Task(task) = &mut row.entity else {
                    unreachable!("a task row")
                };
                task.attempts += 1;
                let task = unit.update(row.entity, row.revision)?.revision.get();
                let mut row = unit.get(EntityKind::Agent, "agt_1")?.unwrap();
                let Entity::Agent(agent) = &mut row.entity else {
                    unreachable!("an agent row")
                };
                agent.stats.total_runs += 1;
                Ok([task, unit.update(row.entity, row.revision)?.revision.get()])
            })
            .await
            .unwrap();
        assert_eq!(revisions, [2, 2]);
        for (op, id, document) in cases {
            assert_eq!(read(op, id).await["document"], document, "{op} {id}");
        }

        storage
            .transaction(me(), Lane::Entities, |unit| {
                let mut row = unit.get(EntityKind::Task, "tsk_1")?.unwrap();
                let Entity::Task(task) = &mut row.entity else {
                    unreachable!("a task row")
                };
                task.title = "renamed".into();
                unit.update(row.entity, row.revision)?;
                let mut row = unit.get(EntityKind::Agent, "agt_1")?.unwrap();
                let Entity::Agent(agent) = &mut row.entity else {
                    unreachable!("an agent row")
                };
                agent.role = Some("audits".into());
                unit.update(row.entity, row.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        for ((op, id, before), (field, value)) in cases
            .into_iter()
            .zip([("title", "renamed"), ("role", "audits")])
        {
            // `authored` checks that the digest follows the new document.
            let result = read(op, id).await;
            assert!(result["document"] != before, "{op} {id}");
            assert_eq!(authored(&result)[field], value, "{op} {id}");
        }
    }
    db.storage.close().await.unwrap();
}

/// A row that is not stored, one of the other family among them, is not found.
/// Each answer comes from one snapshot.
#[tokio::test]
async fn definition_gets_read_one_snapshot_and_find_no_missing_row() {
    let storage = Counting::new();
    create(
        &*storage,
        vec![row("task", "tsk_1", "d"), row("agent", "agt_1", "r")],
    )
    .await;
    let cases = [
        ("task.definition.get", "tsk_1", None),
        (
            "task.definition.get",
            "agt_1",
            Some("Task not found: agt_1"),
        ),
        ("agent.definition.get", "agt_1", None),
        (
            "agent.definition.get",
            "tsk_1",
            Some("Agent not found: tsk_1"),
        ),
    ];
    for (n, (op, id, missing)) in cases.into_iter().enumerate() {
        let request = request(op, json!({"id": id}), 7);
        let reply = get_as(&*storage, &me(), &request, SEQ).await;
        assert_eq!(
            storage.reads.load(std::sync::atomic::Ordering::SeqCst),
            n + 1,
            "{op} {id}"
        );
        let Some(message) = missing else {
            authored(&answer(&reply.expect("the requested definition exists")).result);
            continue;
        };
        let error = reply.expect_err("the requested definition is missing");
        assert_eq!(
            (error.code, error.execution, error.message.as_str()),
            (ErrorCode::NotFound, Execution::NotExecuted, message),
            "{op} {id}"
        );
    }
}

/// The frame bound is on the encoded definition. The document is JSON text, so
/// what it escapes is escaped a second time on the wire.
#[tokio::test]
async fn definition_gets_are_one_frame_up_to_the_bound_on_encoded_bytes() {
    const PROBE: usize = 70_000;
    for (op, family, field) in DEFINITIONS {
        // Each character and the bytes it takes in the frame.
        for (special, width) in [
            ("a", 1),
            ("\"", 4),
            ("\\", 4),
            ("\n", 3),
            ("\u{1}", 7),
            ("é", 2),
            ("𝄞", 4),
        ] {
            let db = db(vec![row(family, "r0", &"a".repeat(PROBE))]).await;
            let read = async |id: &str, request_id: u64, commit_seq: u64| {
                let request = request(op, json!({"id": id}), request_id);
                answer(
                    &get_as(&db.storage, &me(), &request, commit_seq)
                        .await
                        .unwrap(),
                )
            };
            let room = PROBE + MAX_FRAME_BYTES - one_line(&read("r0", 7, SEQ).await);
            for (id, encoded) in [("r1", room - 1), ("r2", room), ("r3", room + 1)] {
                let text = special.repeat(encoded / width) + &"a".repeat(encoded % width);
                create(&db.storage, vec![row(family, id, &text)]).await;
                let got = read(id, 7, SEQ).await;
                assert_eq!(got.parts.is_some(), encoded > room, "{op} {special:?} {id}");
                if encoded <= room {
                    let short = room - encoded;
                    assert_eq!(one_line(&got), MAX_FRAME_BYTES - short, "{op} {special:?}");
                }
                assert!(
                    authored(&got.result)[field] == text,
                    "{op} {special:?} {id}: not whole"
                );
            }
            // The digits of `commit_seq` and of the request id count.
            assert!(
                read("r2", 7, 10).await.parts.is_some(),
                "{op} commit_seq 10"
            );
            assert!(
                read("r2", 10, SEQ).await.parts.is_some(),
                "{op} request id 10"
            );
            db.storage.close().await.unwrap();
        }
    }
}

/// A definition whose body is at the ceiling, or one byte under it, is answered
/// whole. One encoded byte more, in fewer stored bytes, is refused by the row's
/// name.
async fn check_definition_ceiling(op: &str, family: &str, field: &str) {
    let db = db(vec![row(family, "r0", "a")]).await;
    let read = async |id: &str| {
        let request = request(op, json!({"id": id}), 7);
        get_as(&db.storage, &me(), &request, SEQ).await
    };
    // The bytes of the body around the text, for any id of two characters.
    let probe = answer(&read("r0").await.unwrap());
    let room = CEILING - (serde_json::to_string(&probe.result).unwrap().len() - 1);
    // A control character is seven bytes of the body; ASCII takes the remainder.
    let (controls, rest) = (room / 7 - 1, room % 7 + 7);
    let value = |tail: String| "\u{1}".repeat(controls) + &tail;
    let under = value("a".repeat(rest - 1));
    let exact = value("a".repeat(rest));
    // A quote is four bytes of the body, so this is one byte more than `exact`.
    let over = value("a".repeat(rest - 3) + "\"");
    assert!(over.len() < exact.len());
    create(
        &db.storage,
        vec![
            row(family, "r1", &under),
            row(family, "r2", &exact),
            row(family, "r3", &over),
        ],
    )
    .await;
    for (id, text) in [("r1", &under), ("r2", &exact)] {
        let got = answer(&read(id).await.unwrap());
        assert!(got.parts.is_some(), "{op} {id}");
        // `assert_eq!` would print the text.
        assert!(
            authored(&got.result)[field].as_str() == Some(text.as_str()),
            "{op} {id}: not whole"
        );
    }
    let Err(error) = read("r3").await else {
        panic!("{op} was answered over the ceiling");
    };
    let message =
        format!("{family} r3: the result is more than the 100663296-byte local transport bound");
    assert_eq!(
        (
            error.code,
            error.exit_code,
            error.execution,
            error.message.as_str()
        ),
        (
            ErrorCode::General,
            1,
            Execution::NotExecuted,
            message.as_str()
        )
    );
    db.storage.close().await.unwrap();
}

#[tokio::test]
async fn task_definition_over_the_ceiling_is_refused_by_the_task_name() {
    check_definition_ceiling("task.definition.get", "task", "description").await;
}

#[tokio::test]
async fn agent_definition_over_the_ceiling_is_refused_by_the_agent_name() {
    check_definition_ceiling("agent.definition.get", "agent", "role").await;
}
