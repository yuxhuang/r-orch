//! `db.status`, `db.verify`, `db.query` and `db.prune` for one connection over
//! one SQLite store of invented rows (T22, R52–R54, R62, R72–R74, R79).
//!
//! The four bindings hold the record of the same connection and reach the same
//! store. Nothing here is registered or reachable by a connection: there is no
//! dispatcher route and no socket, so this is not the served proof of #1077.

use std::cell::Cell;
use std::future::pending;
use std::time::Instant;

use orch_core::store::{Caller, Entity, Lane, StorageExt};
use orch_domain::RunStatus;
use orch_engine::maintenance::prune::Retention;
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, VerifyOptions, VerifyStop,
    migrations::SCHEMA_VERSION, open_connection,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::OpClass;
use orch_proto::v3::db_status::{DbStatusArgs, DbStatusFrame, DbStatusRequest};
use orch_proto::v3::db_verify::{DbVerifyArgs, DbVerifyFrame, DbVerifyResult};
use serde_json::{Value, json};

use super::{PROJECT, assert_refused, owner, session, task, worker};
use crate::ops::OpContext;
use crate::ops::authorization::db_prune::DbPruneBinding;
use crate::ops::authorization::db_prune::reply::tests::{
    BOUND, DAY, FINISH, Fixture, dry, real, reply,
};
use crate::ops::authorization::db_prune::reply::{PruneArgs, PruneReply, ServedPrune};
use crate::ops::authorization::db_query::DbQueryBinding;
use crate::ops::authorization::db_query::reply::DbQuery;
use crate::ops::authorization::db_status::DbStatusBinding;
use crate::ops::authorization::db_status::reply::tests::StatusReply;
use crate::ops::authorization::db_verify::DbVerifyBinding;
use crate::ops::authorization::db_verify::reply::VerifyLimits;
use crate::ops::authorization::session::{Authenticated, Served, enter};
use crate::ops::authorization::{DaemonOperation, Subject};

const ROWS_PER_WALK: u64 = 1024;
/// When the prunes of these tests run: every finished run is past both ages.
const LATER: i64 = FINISH + 400 * DAY;

/// One connection and what the daemon would bind to it for the four operations.
struct Connection {
    context: OpContext,
    status: DbStatusBinding,
    verify: DbVerifyBinding,
    query: DbQueryBinding,
    prune: DbPruneBinding,
    /// Commit ordinals taken. A refused read takes none.
    ordinals: Cell<u64>,
}

impl Connection {
    fn open(kind: CallerKind, mode: SessionMode) -> Self {
        Self::bound_to(PROJECT, session(kind, mode))
    }

    fn cli() -> Self {
        Self::open(CallerKind::Cli, SessionMode::Normal)
    }

    fn bound_to(project: &str, context: OpContext) -> Self {
        Self {
            status: DbStatusBinding::local_owner(&context, project),
            verify: DbVerifyBinding::local_owner(&context, project),
            query: DbQueryBinding::local_owner(&context, project),
            prune: DbPruneBinding::local_owner(&context, project),
            context,
            ordinals: Cell::new(0),
        }
    }

    fn retire(&mut self) {
        self.status.retire();
        self.verify.retire();
        self.query.retire();
        self.prune.retire();
    }

    fn request(&self, class: OpClass) -> OpContext {
        self.context
            .for_request(RequestId(23.try_into().expect("a request id")), class, None)
    }

    fn ordinal(&self) -> u64 {
        self.ordinals.set(self.ordinals.get() + 1);
        self.ordinals.get()
    }

    async fn status(
        &self,
        served: &str,
        storage: &SqliteStorage,
        options: VerifyOptions,
    ) -> Result<StatusReply, ErrorBody> {
        let context = self.request(OpClass::Read);
        let frame = DbStatusFrame {
            id: RequestId(23.try_into().expect("a request id")),
            req: DbStatusRequest::Status(DbStatusArgs {}),
        };
        tokio::time::timeout(
            BOUND,
            self.status
                .reply_combined(served, &context, frame, storage, options, || self.ordinal()),
        )
        .await
        .expect("db.status ends")
    }

    async fn verify(
        &self,
        served: &str,
        storage: &SqliteStorage,
        args: DbVerifyArgs,
        rows_per_walk: u64,
    ) -> Result<Value, ErrorBody> {
        let context = self.request(OpClass::Read);
        let line = json!({"id": 23, "req": {"op": "db.verify", "args": args}}).to_string();
        let frame =
            DbVerifyFrame::decode(line.as_bytes()).expect("the fixture line is the request");
        let limits = VerifyLimits {
            deadline: Instant::now() + BOUND,
            rows_per_walk,
        };
        let frame = tokio::time::timeout(
            BOUND,
            self.verify
                .reply_standalone(served, &context, frame, storage, limits, || self.ordinal()),
        )
        .await
        .expect("db.verify ends")?;
        Ok(serde_json::from_str(frame.ok.get()).expect("the verification body is JSON"))
    }

    async fn query(
        &self,
        served: &str,
        storage: &SqliteStorage,
        statement: &str,
        limit: Option<u32>,
    ) -> Result<Value, ErrorBody> {
        let context = self.request(OpClass::Read);
        let query = DbQuery {
            id: RequestId(23.try_into().expect("a request id")),
            statement: statement.to_owned(),
            limit,
        };
        let deadline = Instant::now() + BOUND;
        let frame = tokio::time::timeout(
            BOUND,
            self.query
                .reply(served, &context, query, storage, deadline, || {
                    self.ordinal()
                }),
        )
        .await
        .expect("db.query ends")?;
        Ok(serde_json::from_str(frame.ok.get()).expect("the query body is JSON"))
    }

    /// The prune of a served runtime whose current tick published the default
    /// retention, so that only authorization stands between a call and events.
    async fn prune(
        &self,
        served: &str,
        storage: &SqliteStorage,
        args: PruneArgs,
    ) -> Result<PruneReply, ErrorBody> {
        let context = self.request(OpClass::Destructive);
        let mut runtime = ServedPrune::new(served, storage);
        assert!(runtime.advance(1));
        assert!(runtime.publish(1, Retention::default()));
        tokio::time::timeout(BOUND, self.prune.run(&runtime, &context, args, pending()))
            .await
            .expect("db.prune ends")
    }
}

fn options(blobs: bool, rows_per_walk: u64) -> VerifyOptions {
    VerifyOptions {
        quick: false,
        blobs,
        deadline: Instant::now() + BOUND,
        rows_per_walk,
    }
}

fn walk(blobs: bool) -> DbVerifyArgs {
    DbVerifyArgs {
        quick: false,
        blobs,
    }
}

async fn add_task(fixture: &Fixture, project: &str, id: &str) {
    let row = serde_json::from_value(json!({
        "id": id,
        "title": "Synthetic combined task",
        "description": "",
        "status": "todo",
        "priority": 2,
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0,
        "max_attempts": 3
    }))
    .expect("the literal fixture row is a valid task");
    fixture
        .storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(row)))
        })
        .await
        .expect("the fixture task is stored");
}

/// The served project has two tasks and two finished runs with 3 and 2 events.
/// Another project has one of each, with 4 events. All are past retention.
async fn store() -> Fixture {
    let fixture = Fixture::new();
    add_task(&fixture, PROJECT, "tsk_one").await;
    add_task(&fixture, PROJECT, "tsk_two").await;
    add_task(&fixture, "other", "tsk_foreign").await;
    fixture.run(PROJECT, "ok", RunStatus::Succeeded, 3).await;
    fixture.run(PROJECT, "bad", RunStatus::Failed, 2).await;
    fixture
        .run("other", "foreign", RunStatus::Succeeded, 4)
        .await;
    fixture.at(LATER);
    fixture
}

/// Names that no blob has: each is one finding of a walk with `blobs`.
fn plant_stray_blob_names(fixture: &Fixture, count: usize) {
    let database = fixture.data.database_path();
    let shards = database
        .parent()
        .expect("the database is in the data directory")
        .join("blobs")
        .join("sha256");
    for index in 0..count {
        std::fs::write(shards.join(format!("stray-{index:03}")), b"")
            .expect("a stray name is planted");
    }
}

/// The typed result borrows from the text, so it is not decoded from a `Value`.
fn result_of(verified: &Value) -> DbVerifyResult {
    serde_json::from_str(&verified.to_string()).expect("a verification result")
}

fn text(value: &str) -> Value {
    json!({"type": "text", "value": value})
}

fn integer(value: i64) -> Value {
    json!({"type": "integer", "value": value.to_string()})
}

fn body(status: StatusReply) -> Value {
    let frame = status.status.expect("a status");
    serde_json::from_str(frame.ok.get()).expect("the status body is JSON")
}

async fn rows(connection: &Connection, storage: &SqliteStorage, statement: &str) -> Value {
    connection
        .query(PROJECT, storage, statement, None)
        .await
        .expect(statement)["rows"]
        .take()
}

// The views show every stored row, of every project (R74 names no narrowing), so
// a statement that is compared with the served project's facts names it.
const EVENTS_BY_RUN: &str = "SELECT run_id, count(*) FROM diag_run_events \
    WHERE project_id = 'project' GROUP BY run_id ORDER BY run_id";

#[tokio::test]
async fn the_owners_connection_reads_the_same_facts_through_all_four() {
    let fixture = store().await;
    let storage = &fixture.storage;
    let owner = Connection::cli();
    let before = fixture.contents();

    let status = owner
        .status(PROJECT, storage, options(false, ROWS_PER_WALK))
        .await
        .expect("the owner is admitted");
    assert_eq!(status.verification.findings(), []);
    let status = body(status);
    let verified = owner
        .verify(PROJECT, storage, walk(false), ROWS_PER_WALK)
        .await
        .expect("the owner is admitted");
    assert_eq!(verified["findings"], json!([]));
    let report = result_of(&verified);
    // Unbuilt checks: neither reply may say that the database is healthy.
    assert!(!report.is_clean_for(walk(false)));
    assert_eq!(status["completeness"], "incomplete");

    assert_eq!(status["tasks"], 2);
    assert_eq!(
        rows(
            &owner,
            storage,
            "SELECT count(*) FROM diag_tasks WHERE project_id = 'project'"
        )
        .await,
        json!([[integer(2)]])
    );
    assert_eq!(status["schema_version"], SCHEMA_VERSION);
    assert_eq!(
        rows(
            &owner,
            storage,
            "SELECT max(version) FROM diag_schema_migrations"
        )
        .await,
        json!([[integer(SCHEMA_VERSION.try_into().expect("a small version"))]])
    );

    assert_eq!(
        owner.prune(PROJECT, storage, dry(None)).await.unwrap(),
        reply(2, 5, &[])
    );
    assert_eq!(
        rows(&owner, storage, EVENTS_BY_RUN).await,
        json!([[text("bad"), integer(2)], [text("ok"), integer(3)]])
    );
    assert_eq!(fixture.contents(), before, "a read changed the database");
}

#[tokio::test]
async fn a_read_only_connection_is_answered_by_the_three_reads_and_refused_by_prune() {
    let fixture = store().await;
    let storage = &fixture.storage;
    let reader = Connection::open(CallerKind::Cli, SessionMode::ReadOnly);
    let before = fixture.contents();

    let status = reader
        .status(PROJECT, storage, options(false, ROWS_PER_WALK))
        .await
        .expect("a read-only owner reads status");
    assert_eq!(body(status)["tasks"], 2);
    reader
        .verify(PROJECT, storage, walk(false), ROWS_PER_WALK)
        .await
        .expect("a read-only owner verifies");
    assert_eq!(
        rows(&reader, storage, EVENTS_BY_RUN).await,
        json!([[text("bad"), integer(2)], [text("ok"), integer(3)]])
    );
    for args in [dry(None), real(None)] {
        assert_refused(reader.prune(PROJECT, storage, args).await);
    }
    assert_eq!(fixture.contents(), before);
}

/// All four refuse, take no commit ordinal and leave every row in place.
async fn assert_refused_by_all(
    what: &str,
    connection: &Connection,
    served: &str,
    fixture: &Fixture,
) {
    let storage = &fixture.storage;
    let before = fixture.contents();
    let taken = connection.ordinals.get();
    let status = connection
        .status(served, storage, options(false, ROWS_PER_WALK))
        .await;
    let errors = [
        status.map(|_| ()).expect_err(what),
        connection
            .verify(served, storage, walk(false), ROWS_PER_WALK)
            .await
            .map(|_| ())
            .expect_err(what),
        connection
            .query(served, storage, "SELECT id FROM diag_tasks", None)
            .await
            .map(|_| ())
            .expect_err(what),
        connection
            .prune(served, storage, dry(None))
            .await
            .map(|_| ())
            .expect_err(what),
        connection
            .prune(served, storage, real(None))
            .await
            .map(|_| ())
            .expect_err(what),
    ];
    for error in errors {
        assert_eq!(error.code, ErrorCode::NotPermitted, "{what}");
        assert_eq!(error.execution, Execution::NotExecuted, "{what}");
    }
    assert_eq!(connection.ordinals.get(), taken, "{what} took an ordinal");
    assert_eq!(fixture.contents(), before, "{what} changed the database");
}

#[tokio::test]
async fn a_refused_connection_gets_nothing_from_any_of_the_four_over_eligible_data() {
    let fixture = store().await;

    for kind in [
        CallerKind::Tui,
        CallerKind::Web,
        CallerKind::Mcp,
        CallerKind::Agent,
    ] {
        let connection = Connection::open(kind, SessionMode::AllowDestructive);
        assert_refused_by_all(&format!("{kind:?}"), &connection, PROJECT, &fixture).await;
    }
    assert_refused_by_all(
        "another served project",
        &Connection::cli(),
        "other",
        &fixture,
    )
    .await;
    let elsewhere = Connection::bound_to("other", session(CallerKind::Cli, SessionMode::Normal));
    assert_refused_by_all("bindings of another project", &elsewhere, PROJECT, &fixture).await;
    let mut moved = Connection::cli();
    moved.context = session(CallerKind::Cli, SessionMode::Normal);
    assert_refused_by_all("another connection's bindings", &moved, PROJECT, &fixture).await;

    // The same connection, answered before it is retired and not after.
    let mut owner = Connection::cli();
    assert_eq!(
        owner
            .prune(PROJECT, &fixture.storage, dry(None))
            .await
            .unwrap(),
        reply(2, 5, &[])
    );
    owner.retire();
    assert_refused_by_all("a retired connection", &owner, PROJECT, &fixture).await;

    // The data was there to take all along.
    assert_eq!(
        Connection::cli()
            .prune(PROJECT, &fixture.storage, real(None))
            .await
            .unwrap(),
        reply(2, 5, &[])
    );
}

/// The read bindings make no worker or task record, so the entry that all four
/// call is asked directly; prune is also run with such a record.
#[tokio::test]
async fn a_worker_or_task_record_is_refused_for_each_of_the_four_operations() {
    let fixture = store().await;
    let before = fixture.contents();
    let context = session(CallerKind::Cli, SessionMode::Normal);
    let served = Served {
        project: PROJECT,
        lease: None,
        now_ms: 0,
    };

    for (what, caller) in [("worker", worker()), ("task", task())] {
        let record = |caller: Caller| Authenticated {
            session_id: context.session_id,
            caller,
            lease: None,
        };
        let authenticated = record(caller.clone());
        for operation in [
            DaemonOperation::ReadDbStatus,
            DaemonOperation::ReadDbVerify,
            DaemonOperation::ReadDbQuery,
            DaemonOperation::PruneEvents,
        ] {
            let mut opened = false;
            let result = enter(
                &served,
                &context,
                Some(&authenticated),
                Subject::Daemon(operation),
                |_| opened = true,
            );
            assert!(!opened, "{what} reached {operation:?}");
            assert_refused(result);
        }
        let mut connection = Connection::cli();
        connection.context = context.clone();
        connection.prune = DbPruneBinding::injected(record(caller));
        assert_refused(
            connection
                .prune(PROJECT, &fixture.storage, real(None))
                .await,
        );
    }
    assert_eq!(fixture.contents(), before);
}

#[tokio::test]
async fn a_statement_outside_one_read_of_the_views_is_refused_and_changes_nothing() {
    use ErrorCode::{InvalidArguments, NotPermitted, QuotaExceeded};

    let fixture = store().await;
    let storage = &fixture.storage;
    let owner = Connection::cli();
    let before = fixture.contents();

    for (statement, limit, code, name) in [
        (
            "SELECT * FROM run_events",
            None,
            NotPermitted,
            "not_permitted",
        ),
        (
            "SELECT * FROM main.run_events",
            None,
            NotPermitted,
            "not_permitted",
        ),
        (
            "DELETE FROM run_events",
            None,
            NotPermitted,
            "not_permitted",
        ),
        ("DROP VIEW diag_tasks", None, NotPermitted, "not_permitted"),
        (
            "DELETE FROM diag_run_events",
            None,
            InvalidArguments,
            "invalid_statement",
        ),
        (
            "PRAGMA journal_mode = DELETE",
            None,
            NotPermitted,
            "not_permitted",
        ),
        (
            "ATTACH ':memory:' AS extra",
            None,
            NotPermitted,
            "not_permitted",
        ),
        (
            "SELECT 1; SELECT 2",
            None,
            InvalidArguments,
            "not_one_statement",
        ),
        // A second statement that writes is refused for the write.
        (
            "SELECT 1; DELETE FROM run_events",
            None,
            NotPermitted,
            "not_permitted",
        ),
        (
            "SELECT seq FROM diag_run_events",
            Some(4),
            QuotaExceeded,
            "row_limit",
        ),
    ] {
        let error = owner
            .query(PROJECT, storage, statement, limit)
            .await
            .expect_err(statement);
        assert_eq!(error.code, code, "{statement}");
        assert_eq!(error.execution, Execution::NotExecuted, "{statement}");
        assert_eq!(
            error.message.as_str(),
            format!("db.query gave no result: {name}"),
            "{statement}"
        );
    }
    assert_eq!(fixture.contents(), before);
    // The views are the query connection's own: none is in the stored schema.
    let views: i64 = open_connection(&fixture.data, ConnectionRole::Reader, Synchronous::Normal)
        .expect("a reader")
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE type = 'view'",
            [],
            |row| row.get(0),
        )
        .expect("the schema is readable");
    assert_eq!(views, 0);
}

#[tokio::test]
async fn status_and_verify_report_the_same_bounded_faults_and_never_clean() {
    let fixture = store().await;
    let storage = &fixture.storage;
    let owner = Connection::cli();
    let writer = open_connection(&fixture.data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("a writer");
    let duplicated = writer
        .execute(
            "UPDATE tasks SET position = 1 WHERE project_id = ?1",
            [PROJECT],
        )
        .expect("the position fault is stored");
    assert_eq!(duplicated, 2);
    plant_stray_blob_names(&fixture, 101);

    // Blobs walked or not, rows per walk; findings kept and why the walk ended.
    for (blobs, rows_per_walk, kept, stop, wire) in [
        (
            false,
            ROWS_PER_WALK,
            1,
            VerifyStop::ChecksMissing,
            "read_failed",
        ),
        (
            true,
            ROWS_PER_WALK,
            100,
            VerifyStop::FindingLimit,
            "finding_limit",
        ),
        (true, 0, 0, VerifyStop::RowLimit, "row_limit"),
    ] {
        let case = format!("blobs {blobs}, {rows_per_walk} rows per walk");
        let status = owner
            .status(PROJECT, storage, options(blobs, rows_per_walk))
            .await
            .expect("the owner is admitted");
        let verified = owner
            .verify(PROJECT, storage, walk(blobs), rows_per_walk)
            .await
            .expect("the owner is admitted");

        let findings = serde_json::to_value(status.verification.findings()).expect("JSON");
        assert_eq!(verified["findings"], findings, "{case}");
        assert_eq!(status.verification.findings().len(), kept, "{case}");
        assert_eq!(status.verification.stop(), Some(stop), "{case}");
        assert_eq!(verified["stop"], wire, "{case}");
        assert!(findings.to_string().len() <= 64 * 1024, "{case}");
        if kept > 0 {
            assert_eq!(
                findings[0],
                json!({"kind": "duplicate_position", "table": "tasks", "position": 1}),
                "{case}"
            );
        }
        // Findings neither withhold the status nor turn into a health claim.
        let status = body(status);
        assert_eq!(status["tasks"], 2, "{case}");
        assert_eq!(status["completeness"], "incomplete", "{case}");
        let report = result_of(&verified);
        assert!(!report.is_clean_for(walk(blobs)), "{case}");
    }
}

#[tokio::test]
async fn a_committed_prune_is_read_back_after_reopening_and_a_stored_fault_stays_reported() {
    const PRUNE_COLUMNS: &str = "SELECT id, events_pruned_count, events_pruned_at \
        FROM diag_runs WHERE project_id = 'project' ORDER BY id";
    const RESULTS: &str = "SELECT run_id, summary FROM diag_results \
        WHERE project_id = 'project' ORDER BY run_id";

    let mut fixture = store().await;
    plant_stray_blob_names(&fixture, 1);
    let owner = Connection::cli();
    let fault = json!([{"kind": "stray_blob_name"}]);
    let verified = owner
        .verify(PROJECT, &fixture.storage, walk(true), ROWS_PER_WALK)
        .await
        .expect("the owner is admitted");
    assert_eq!(verified["findings"], fault);
    let results = rows(&owner, &fixture.storage, RESULTS).await;

    let previewed = owner.prune(PROJECT, &fixture.storage, dry(None)).await;
    let committed = owner.prune(PROJECT, &fixture.storage, real(None)).await;
    assert_eq!(committed.unwrap(), previewed.unwrap());

    let stamped = json!([
        [text("bad"), integer(2), integer(LATER)],
        [text("ok"), integer(3), integer(LATER)]
    ]);
    assert_eq!(
        rows(&owner, &fixture.storage, EVENTS_BY_RUN).await,
        json!([])
    );
    assert_eq!(rows(&owner, &fixture.storage, PRUNE_COLUMNS).await, stamped);
    assert_eq!(rows(&owner, &fixture.storage, RESULTS).await, results);
    assert_eq!(fixture.events("other", "foreign"), 4);

    fixture.storage.close().await.expect("the storage closes");
    let options_of_reopening = StorageOptions {
        clock: fixture.clock.clone(),
        ..StorageOptions::default()
    };
    fixture.storage = SqliteStorage::open(fixture.data.clone(), options_of_reopening)
        .expect("the database reopens");
    let storage = &fixture.storage;
    let reopened = Connection::cli();

    assert_eq!(rows(&reopened, storage, EVENTS_BY_RUN).await, json!([]));
    assert_eq!(rows(&reopened, storage, PRUNE_COLUMNS).await, stamped);
    assert_eq!(rows(&reopened, storage, RESULTS).await, results);
    assert_eq!(
        reopened.prune(PROJECT, storage, dry(None)).await.unwrap(),
        reply(0, 0, &[])
    );
    let status = reopened
        .status(PROJECT, storage, options(true, ROWS_PER_WALK))
        .await
        .expect("the owner is admitted");
    assert_eq!(
        serde_json::to_value(status.verification.findings()).expect("JSON"),
        fault
    );
    assert_eq!(body(status)["tasks"], 2);
    let verified = reopened
        .verify(PROJECT, storage, walk(true), ROWS_PER_WALK)
        .await
        .expect("the owner is admitted");
    assert_eq!(verified["findings"], fault);
}
