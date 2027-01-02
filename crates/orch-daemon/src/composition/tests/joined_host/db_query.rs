//! Framed query proofs for the dormant composer. Each ignored test needs its
//! own hosted process because the daemon query budget is process-global.

use super::*;
use crate::ops::protocol3::available_query_bytes;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use orch_core::store::{Lane, StorageExt};
use orch_proto::frame::{MAX_FRAME_BYTES, limits::MAX_CHUNK_BYTES};
use sha2::{Digest, Sha256};

const FULL_BUDGET: usize = 64 * 1024 * 1024;
const DESCRIPTION_BYTES: usize = 60_000;
const OTHER_PROJECT: &str = "invented-query-other";
const TASK: &str = "tsk_s1_wide";
const OTHER_TASK: &str = "tsk_s1_other";

async fn seed(fixture: &Fixture, served: &str, description: &str) {
    let data = DataDir::acquire(&fixture.data, &fixture.holder).expect("the directory is free");
    let data = Arc::new(data);
    let storage = SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
        .expect("open invented query storage");
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("open the invented database")
        .execute(
            "INSERT INTO projects (project_id, id, name, status, created_at, revision)
             VALUES (?1, ?1, 'invented other project', 'active', 0, 1)",
            [OTHER_PROJECT],
        )
        .expect("install the other invented project's row");
    for (project, id, text) in [
        (served, TASK, description),
        (OTHER_PROJECT, OTHER_TASK, "another project's row"),
    ] {
        let caller = Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        };
        let task = serde_json::from_value(json!({
            "id": id,
            "title": "Invented query task",
            "description": text,
            "status": "todo",
            "priority": 2,
            "created_at": "2026-01-01T00:00:00.000Z",
            "updated_at": "2026-01-01T00:00:00.000Z",
            "attempts": 0,
            "max_attempts": 3
        }))
        .expect("decode the invented task");
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                unit.create(Entity::Task(Box::new(task)))
            })
            .await
            .expect("store the invented task");
    }
    storage.close().await.expect("close query fixture storage");
}

type TaskRows = Vec<(String, String, String, String, i64, i64)>;

fn state(fixture: &Fixture) -> (TaskRows, (i64, i64, i64, i64)) {
    database(fixture, |db| {
        let mut statement = db
            .prepare(
                "SELECT project_id, id, description, status, attempts, revision
                   FROM tasks ORDER BY project_id, id",
            )
            .expect("prepare the durable task inspection");
        let tasks = statement
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            })
            .expect("inspect both projects' tasks")
            .collect::<std::result::Result<_, _>>()
            .expect("read the durable task rows");
        let work = db
            .query_row(
                "SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM leases),
                        (SELECT count(*) FROM retry_queue), (SELECT count(*) FROM intents)",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .expect("inspect durable work across both projects");
        (tasks, work)
    })
}

struct QueryFixture {
    fixture: Fixture,
    launched: PathBuf,
    description: String,
    tasks: TaskRows,
}

impl QueryFixture {
    async fn new() -> Self {
        let fixture = Fixture::new();
        let launched = fixture.mark_launches();
        let description = "0123456789".repeat(DESCRIPTION_BYTES / 10);
        let served = wire_owner(&fixture, fixture.config().euid).project;
        seed(&fixture, &served, &description).await;
        let (tasks, work) = state(&fixture);
        assert_eq!(tasks.len(), 2);
        assert_eq!(work, (0, 0, 0, 0));
        Self {
            fixture,
            launched,
            description,
            tasks,
        }
    }

    async fn start(&self) -> Startup {
        start(
            &self.fixture,
            Arc::new(StopControl::new()),
            Some(false),
            self.fixture.config().euid,
        )
        .await
        .0
    }

    async fn session(&self, startup: &Startup) -> BufReader<tokio::io::DuplexStream> {
        let config = self.fixture.config();
        // The small buffer cannot hold a result part. A reader can leave a
        // response pending without depending on kernel socket buffer sizes.
        let mut client = dial(startup, &config, 4096);
        send_hello(&mut client, joined_hello(&config)).await;
        ready(&mut client).await;
        client
    }

    async fn stop_and_check(self, mut startup: Startup) {
        startup.request_stop(Instant::now());
        assert_clean(within(startup.wait_stopped()).await);
        self.fixture.released().await;
        assert_eq!(state(&self.fixture), (self.tasks, (0, 0, 0, 0)));
        assert_eq!(saved_row(&self.fixture).as_deref(), Some("off:1"));
        assert!(!self.launched.try_exists().expect("read the launch marker"));
    }

    fn expected_result(&self, rows: usize) -> String {
        // Encode the expected body independently of the server's query
        // encoder and chunker. The invented description is ASCII digits.
        let row = format!(r#"[{{"type":"text","value":"{}"}}]"#, self.description);
        let mut body = String::from(r#"{"columns":["description"],"rows":["#);
        for index in 0..rows {
            if index != 0 {
                body.push(',');
            }
            body.push_str(&row);
        }
        body.push_str("]}");
        body
    }
}

fn wide_query(copies: usize) -> Value {
    let terms = vec!["SELECT 1"; copies].join(" UNION ALL ");
    json!({
        "statement": format!(
            "SELECT description FROM diag_tasks, ({terms}), ({terms}), ({terms}) WHERE id = '{TASK}'"
        ),
        "limit": copies.pow(3)
    })
}

async fn wait_for_budget(expected: usize) {
    let deadline = std::time::Instant::now() + PROOF_BOUND;
    loop {
        let observed = available_query_bytes();
        if observed == expected {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "expected {expected} available query bytes, observed {observed}"
        );
        tokio::task::yield_now().await;
    }
}

fn assert_refused(reply: &Value, code: &str, message: &str) {
    assert_eq!(reply["err"]["code"], code, "{reply}");
    assert_eq!(reply["err"]["message"], message, "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert!(reply.get("ok").is_none(), "{reply}");
    assert!(reply.get("part").is_none(), "{reply}");
}

// S1-1 and S1-2 share a result. The byte-limit case runs in another process.
#[tokio::test]
#[ignore = "hosted only in a process dedicated to this test"]
async fn streamed_query_reassembles_exactly_and_returns_the_full_budget() {
    assert_eq!(available_query_bytes(), FULL_BUDGET);
    let fixture = QueryFixture::new().await;
    let startup = fixture.start().await;
    let mut client = fixture.session(&startup).await;
    let expected = fixture.expected_result(125);
    assert!(expected.len() > MAX_FRAME_BYTES);

    send_request(&mut client, 1, "db.query", wide_query(5)).await;
    let mut received = Vec::with_capacity(expected.len());
    for (index, expected_part) in expected.as_bytes().chunks(MAX_CHUNK_BYTES).enumerate() {
        let reply = frame(&mut client, 1).await;
        assert_eq!(reply["part"]["n"], index);
        assert_eq!(reply["part"]["kind"], "result_chunk");
        assert!(reply.get("ok").is_none());
        assert!(reply.get("err").is_none());
        let bytes = STANDARD
            .decode(reply["part"]["data"].as_str().expect("base64 result part"))
            .expect("valid base64 result part");
        assert!(bytes == expected_part, "result part {index} differs");
        received.extend(bytes);
    }

    let terminal = frame(&mut client, 1).await;
    let digest = format!("{:x}", Sha256::digest(&received));
    assert_eq!(
        terminal["ok"],
        json!({"streamed": true, "encoding": "json_utf8", "bytes": expected.len(), "sha256": digest})
    );
    assert!(terminal.get("part").is_none(), "{terminal}");
    assert!(terminal.get("err").is_none(), "{terminal}");
    let result: Value = serde_json::from_slice(&received).expect("reassembled query JSON");
    assert_eq!(result["rows"].as_array().expect("query rows").len(), 125);
    wait_for_budget(FULL_BUDGET).await;

    drop(client);
    fixture.stop_and_check(startup).await;
}

#[tokio::test]
#[ignore = "hosted only in a process dedicated to this test"]
async fn query_over_the_byte_limit_returns_no_result_and_restores_the_full_budget() {
    assert_eq!(available_query_bytes(), FULL_BUDGET);
    let fixture = QueryFixture::new().await;
    let startup = fixture.start().await;
    let mut client = fixture.session(&startup).await;

    let reply = ask(&mut client, 1, "db.query", wide_query(8)).await;
    assert_refused(
        &reply,
        "quota_exceeded",
        "db.query gave no result: byte_limit",
    );
    wait_for_budget(FULL_BUDGET).await;

    // The next frame must answer this new request, with no leftover result
    // parts or second terminal frame for the rejected one.
    let status = ask(&mut client, 2, "db.status", json!({})).await;
    assert_eq!(status["ok"]["tasks"], 1, "{status}");
    drop(client);
    fixture.stop_and_check(startup).await;
}

// Separate SR-2 evidence. This checks backpressure in invented sessions only.
#[tokio::test]
#[ignore = "hosted only in a process dedicated to this test"]
async fn stalled_query_sessions_refuse_another_query_until_one_disconnects() {
    assert_eq!(available_query_bytes(), FULL_BUDGET);
    let fixture = QueryFixture::new().await;
    let startup = fixture.start().await;
    let retained = fixture.expected_result(216).len();
    assert!(retained >= 12 * 1024 * 1024);

    // Keep the transport's write timeout from closing an earlier session
    // while SQLite encodes a later result. The clock is local to this runtime,
    // and SQLite still enforces its real-time query deadline.
    tokio::time::pause();
    let mut stalled = Vec::new();
    for count in 1..=4 {
        let mut client = fixture.session(&startup).await;
        send_request(&mut client, 1, "db.query", wide_query(6)).await;
        let first = frame(&mut client, 1).await;
        assert_eq!(first["part"]["n"], 0);
        assert_eq!(first["part"]["kind"], "result_chunk");
        stalled.push(client);
        assert_eq!(available_query_bytes(), FULL_BUDGET - count * retained);
    }

    let mut other = fixture.session(&startup).await;
    let query = json!({"statement": "SELECT 1", "limit": 1});
    let reply = ask(&mut other, 1, "db.query", query.clone()).await;
    assert_refused(
        &reply,
        "overloaded",
        "db.query gave no result: too many result bytes are waiting for delivery",
    );
    assert_eq!(available_query_bytes(), FULL_BUDGET - 4 * retained);

    drop(stalled.pop().expect("one stalled session to disconnect"));
    wait_for_budget(FULL_BUDGET - 3 * retained).await;
    let reply = ask(&mut other, 2, "db.query", query).await;
    assert_eq!(
        reply["ok"]["rows"],
        json!([[{"type":"integer","value":"1"}]])
    );
    wait_for_budget(FULL_BUDGET - 3 * retained).await;

    drop((other, stalled));
    wait_for_budget(FULL_BUDGET).await;
    tokio::time::resume();
    fixture.stop_and_check(startup).await;
}
