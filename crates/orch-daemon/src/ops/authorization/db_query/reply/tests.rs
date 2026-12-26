//! The reply on a real database of invented rows. What a statement may read is
//! proved where it runs, in `orch-infra`; here, who is answered and in what form.

use std::cell::Cell;
use std::sync::Arc;
use std::time::{Duration, Instant};

use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::response::OkFrame3;
use serde_json::{Value, json};

use super::super::DbQueryBinding;
use super::DbQuery;
use crate::ops::OpContext;
use crate::ops::authorization::session::Authenticated;
use crate::ops::authorization::tests::{PROJECT, session, task, worker};

const BOUND: Duration = Duration::from_secs(30);

struct Fixture {
    storage: SqliteStorage,
    _root: tempfile::TempDir,
}

fn fixture() -> Fixture {
    let root = tempfile::tempdir().expect("a temporary data root");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = DataDir::acquire(&root.path().join("data"), &holder).expect("a free data directory");
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .expect("the fixture database opens");
    Fixture {
        storage,
        _root: root,
    }
}

async fn add_task(storage: &SqliteStorage, id: &str, description: String) {
    let row = serde_json::from_value(json!({
        "id": id,
        "title": "Synthetic query task",
        "description": description,
        "status": "todo",
        "priority": 2,
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0,
        "max_attempts": 3
    }))
    .expect("the literal fixture row is a valid task");
    let owner = Caller {
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
        project: PROJECT.into(),
    };
    storage
        .transaction(owner, Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(row)))
        })
        .await
        .expect("the fixture task is stored");
}

fn query(statement: &str, limit: Option<u32>) -> DbQuery {
    DbQuery {
        id: RequestId(23.try_into().expect("a request id")),
        statement: statement.to_owned(),
        limit,
    }
}

async fn ask(
    storage: &SqliteStorage,
    mode: SessionMode,
    query: DbQuery,
    deadline: Instant,
) -> Result<OkFrame3, ErrorBody> {
    let connection = session(CallerKind::Cli, mode);
    let binding = DbQueryBinding::local_owner(&connection, PROJECT);
    tokio::time::timeout(
        BOUND,
        binding.reply(PROJECT, &connection, query, storage, deadline, || 41),
    )
    .await
    .expect("the reply ends")
}

async fn answer(storage: &SqliteStorage, statement: &str) -> Result<OkFrame3, ErrorBody> {
    ask(
        storage,
        SessionMode::Normal,
        query(statement, None),
        Instant::now() + BOUND,
    )
    .await
}

#[tokio::test]
async fn the_local_owner_gets_typed_cells_in_the_order_of_the_statement() {
    let Fixture { storage, _root } = fixture();
    add_task(&storage, "tsk_first", "text".into()).await;

    for mode in [SessionMode::Normal, SessionMode::ReadOnly] {
        let frame = ask(
            &storage,
            mode,
            query(
                "SELECT id, id, priority, 9223372036854775807 AS large, 0.5 AS half, goal_id \
                 FROM diag_tasks",
                Some(1),
            ),
            Instant::now() + BOUND,
        )
        .await
        .expect("the local owner is answered");
        assert_eq!(frame.id, query("", None).id);
        assert_eq!(frame.commit_seq, 41);
        assert!(!frame.replayed && !frame.result_truncated);
        assert_eq!(
            serde_json::from_str::<Value>(frame.ok.get()).expect("the body is JSON"),
            json!({
                "columns": ["id", "id", "priority", "large", "half", "goal_id"],
                "rows": [[
                    {"type": "text", "value": "tsk_first"},
                    {"type": "text", "value": "tsk_first"},
                    {"type": "integer", "value": "2"},
                    {"type": "integer", "value": "9223372036854775807"},
                    {"type": "real", "value": 0.5},
                    {"type": "null"}
                ]]
            })
        );
    }
    let empty = answer(&storage, "SELECT id FROM diag_tasks WHERE id = 'none'")
        .await
        .expect("no row is a result");
    assert_eq!(empty.ok.get(), r#"{"columns":["id"],"rows":[]}"#);
    storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn a_statement_without_a_result_says_why_by_name() {
    use ErrorCode::{InvalidArguments, NotPermitted, QuotaExceeded};
    let Fixture { storage, _root } = fixture();
    // 512 rows of 60,000 bytes are more than the 16 MiB of a result.
    add_task(&storage, "tsk_wide", "w".repeat(60_000)).await;
    let eight = ["SELECT 1"; 8].join(" UNION ALL ");
    let wide = format!("SELECT description FROM diag_tasks, ({eight}), ({eight}), ({eight})");
    let long = format!("SELECT '{}'", "x".repeat(16 * 1024));

    for (statement, limit, code, name) in [
        ("SELECT * FROM tasks", None, NotPermitted, "not_permitted"),
        (
            "SELECT * FROM identity_tokens",
            None,
            NotPermitted,
            "not_permitted",
        ),
        ("DELETE FROM tasks", None, NotPermitted, "not_permitted"),
        ("SELECT", None, InvalidArguments, "invalid_statement"),
        (
            "SELECT 1; SELECT 2",
            None,
            InvalidArguments,
            "not_one_statement",
        ),
        (long.as_str(), None, InvalidArguments, "statement_too_long"),
        ("SELECT 1", Some(0), InvalidArguments, "invalid_limit"),
        (
            "SELECT 1 UNION ALL SELECT 2",
            Some(1),
            QuotaExceeded,
            "row_limit",
        ),
        ("SELECT x'00'", None, InvalidArguments, "unsupported_blob"),
        ("SELECT 1e999", None, InvalidArguments, "non_finite_real"),
        (
            "SELECT CAST(x'ff' AS TEXT)",
            None,
            InvalidArguments,
            "invalid_utf8",
        ),
    ] {
        let error = ask(
            &storage,
            SessionMode::Normal,
            query(statement, limit),
            Instant::now() + BOUND,
        )
        .await
        .expect_err(statement);
        assert_eq!(error.execution, Execution::NotExecuted, "{statement}");
        assert_eq!(error.code, code, "{statement}");
        assert_eq!(
            error.message.as_str(),
            format!("db.query gave no result: {name}"),
            "{statement}"
        );
    }

    let error = answer(&storage, &wide).await.expect_err("too wide");
    assert_eq!(
        (error.code, error.message.as_str()),
        (QuotaExceeded, "db.query gave no result: byte_limit")
    );
    let error = ask(
        &storage,
        SessionMode::Normal,
        query("SELECT 1", None),
        Instant::now(),
    )
    .await
    .expect_err("no time left");
    assert_eq!(
        (error.code, error.message.as_str()),
        (QuotaExceeded, "db.query gave no result: timeout")
    );
    storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn a_result_larger_than_a_frame_is_one_body_for_the_transport_to_split() {
    let Fixture { storage, _root } = fixture();
    add_task(&storage, "tsk_wide", "w".repeat(60_000)).await;
    let five = ["SELECT 1"; 5].join(" UNION ALL ");
    let statement = format!("SELECT description FROM diag_tasks, ({five}), ({five}), ({five})");

    let frame = answer(&storage, &statement).await.expect("7.5 MB fit");

    assert!(frame.ok.get().len() > MAX_FRAME_BYTES);
    assert!(!frame.result_truncated);
    let body: Value = serde_json::from_str(frame.ok.get()).expect("the body is whole JSON");
    let rows = body["rows"].as_array().expect("the rows");
    assert_eq!(rows.len(), 125);
    storage.close().await.expect("the storage closes");
}

/// Closed storage answers every access with a storage error, so a call that is
/// refused as not permitted asked it for nothing.
#[tokio::test]
async fn a_refused_call_takes_no_ordinal_and_reaches_no_storage() {
    let Fixture { storage, _root } = fixture();
    storage.close().await.expect("the storage closes");

    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let another = session(CallerKind::Cli, SessionMode::Normal);
    let bound = DbQueryBinding::local_owner(&cli, PROJECT);
    let elsewhere = DbQueryBinding::local_owner(&cli, "other");
    let mut retired = DbQueryBinding::local_owner(&cli, PROJECT);
    retired.retire();
    let injected = |caller: Caller| DbQueryBinding {
        authenticated: Some(Authenticated {
            session_id: cli.session_id,
            caller,
            lease: None,
        }),
    };
    let (worker, task) = (injected(worker()), injected(task()));
    let kinds = [
        CallerKind::Tui,
        CallerKind::Web,
        CallerKind::Agent,
        CallerKind::Mcp,
    ]
    .map(|kind| {
        let connection: OpContext = session(kind, SessionMode::Normal);
        let binding = DbQueryBinding::local_owner(&connection, PROJECT);
        (connection, binding)
    });
    let mut calls = vec![
        ("retired", &retired, PROJECT, &cli),
        ("another served project", &bound, "other", &cli),
        ("bound to another project", &elsewhere, PROJECT, &cli),
        ("another connection", &bound, PROJECT, &another),
        ("a worker", &worker, PROJECT, &cli),
        ("a task", &task, PROJECT, &cli),
    ];
    for (connection, binding) in &kinds {
        calls.push(("not the command line", binding, PROJECT, connection));
    }

    let taken = Cell::new(0);
    let commit_seq = || {
        taken.set(taken.get() + 1);
        0
    };
    for (what, binding, project, connection) in calls {
        let error = binding
            .reply(
                project,
                connection,
                query("SELECT 1", None),
                &storage,
                Instant::now() + BOUND,
                commit_seq,
            )
            .await
            .expect_err(what);
        assert_eq!(error.code, ErrorCode::NotPermitted, "{what}");
        assert_eq!(error.execution, Execution::NotExecuted, "{what}");
        assert_eq!(taken.get(), 0, "{what}");
    }

    // The admitted call does reach the closed storage, and counts.
    let error = bound
        .reply(
            PROJECT,
            &cli,
            query("SELECT 1", None),
            &storage,
            Instant::now() + BOUND,
            commit_seq,
        )
        .await
        .expect_err("the storage is closed");
    assert_ne!(error.code, ErrorCode::NotPermitted);
    assert_eq!(taken.get(), 1);
}
