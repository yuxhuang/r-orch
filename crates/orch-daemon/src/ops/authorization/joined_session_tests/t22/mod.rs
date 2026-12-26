//! T22 assertions for status and verification through the test-only session.

use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use orch_core::store::wal::WalStore;
use orch_core::store::{Caller, Entity, EntityKind, Lane, Record, Storage, StorageExt};
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{
    SqliteStorage, StorageOptions, VerifiedFacts, VerifyCheck, VerifyOptions, VerifyStop,
    migrations::SHIPPED_STEPS,
};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
use orch_proto::handshake::{Caller as WireCaller, CallerKind, Hello, SessionMode};
use orch_proto::ndjson;
use orch_proto::path::WirePath;
use orch_proto::v3::db_status::{DbStatusArgs, DbStatusFrame, DbStatusRequest, DbStatusResult};
use serde_json::{Value, json};
use tokio::net::UnixStream;
use tokio::sync::oneshot;

use super::{
    DbStatus, Origin, ReadProbe, ServedProject, connection, db_status, exchange_status, holder,
    open_session, seed, start, status_result, stop_and_reopen, within,
};

const FIXTURE_TASK: &str = "tsk_session";
const ADDITIONAL_TASK: &str = "tsk_status_scope";

fn reopen_storage(data: &Path) -> SqliteStorage {
    let dir =
        Arc::new(DataDir::acquire(data, &holder()).expect("no one else holds the data directory"));
    SqliteStorage::open(dir, StorageOptions::default()).expect("the fixture database opens")
}

async fn task_record(storage: &SqliteStorage, caller: &Caller, id: &str) -> Record {
    storage
        .read(caller.clone())
        .await
        .expect("a read snapshot of the fixture database opens")
        .get(EntityKind::Task, id)
        .await
        .expect("the task read succeeds")
        .expect("the seeded task is readable")
}

async fn exercise_status_facts() {
    let temp = tempfile::tempdir().expect("a temporary project root");
    let root = temp.path();
    std::fs::create_dir(root.join(".orchestry")).expect("the project marker directory is created");
    let served = ServedProject::from_root(root);
    let data = root.join("data");

    let (other, _) = seed(&data, "synthetic-status-other").await;
    assert_ne!(other.project, served.key);
    let served_caller = Caller {
        project: served.key.clone(),
        ..other.clone()
    };
    let fixture = reopen_storage(&data);
    let foreign_task = task_record(&fixture, &other, FIXTURE_TASK).await;
    let Entity::Task(mut additional) = foreign_task.entity.clone() else {
        panic!("the fixture must contain a task");
    };
    additional.id = ADDITIONAL_TASK.into();
    additional.title = "Synthetic second status task".into();
    let additional_task = fixture
        .transaction(served_caller.clone(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(additional))
        })
        .await
        .expect("the second fixture task is stored");
    fixture.close().await.expect("the fixture storage closes");
    drop(fixture);

    // start seeds one more task in the served project. The wire count must be
    // two, with three tasks in the database and one sharing an ID across scopes.
    let runtime = start(root, &data, &served).await;
    let served_position = served
        .seeded_task_position
        .get()
        .expect("start seeded the served task");
    let mut hello = Hello::session(
        WirePath::new(root).expect("the fixture root is a valid wire path"),
        served.directory,
        &WireCaller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        SessionMode::Normal,
    );
    hello.protocol = orch_proto::v3::PROTOCOL;
    let request = DbStatusFrame {
        id: RequestId(17.try_into().expect("seventeen is a valid request ID")),
        req: DbStatusRequest::Status(DbStatusArgs {}),
    };
    let payload = ndjson::encode(&request, MAX_FRAME_BYTES).expect("the status request encodes");
    let probe = ReadProbe::default();
    let (status, reply) = exchange_status(root, &served, &runtime, &probe, hello, &payload).await;
    let status = status.expect("the status request is served");
    let reply = reply.expect("one bounded status reply");
    assert_eq!(reply.id, request.id);
    assert_eq!(probe.factories.get(), 1);
    assert_eq!(probe.read_calls.get(), 1);
    assert_eq!(status.tasks, 2);
    assert_eq!(status.oldest_read, None);
    use db_status::Missing;
    assert_eq!(
        status.missing,
        [
            Missing::DatabasePath,
            Missing::Sizes,
            Missing::Generation,
            Missing::FreeSpaceAndFloor,
            Missing::OtherRowCounts,
            Missing::MaintenanceJobRuns,
            Missing::ImportRecord,
            Missing::LegacyChanges,
        ]
    );
    let mut body: Value = serde_json::from_str(reply.ok.get()).expect("the reply body is JSON");
    let backlog = body
        .as_object_mut()
        .expect("the reply body is a JSON object")
        .remove("wal_backlog_bytes")
        .expect("the WAL backlog member is required");
    assert_eq!(backlog, json!(status.wal_backlog_bytes));
    assert_eq!(
        body,
        json!({
            "completeness": "incomplete",
            "tasks": 2,
            "schema_version": SHIPPED_STEPS.len(),
            "journal_mode": "wal",
            "writer_sync": "normal",
            "oldest_read_ms": null,
            "missing": [
                "database_path", "sizes", "generation", "free_space_and_floor",
                "other_row_counts", "maintenance_job_runs", "import_record", "legacy_changes"
            ]
        })
    );
    stop_and_reopen(runtime, &data).await;

    let reopened = reopen_storage(&data);
    assert_eq!(
        task_record(&reopened, &served_caller, ADDITIONAL_TASK).await,
        additional_task
    );
    assert_eq!(
        task_record(&reopened, &other, FIXTURE_TASK).await,
        foreign_task
    );
    let served_task = task_record(&reopened, &served_caller, FIXTURE_TASK).await;
    assert_eq!(served_task.entity, foreign_task.entity);
    assert_eq!(served_task.revision, foreign_task.revision);
    assert_eq!(served_task.position, served_position);
    assert!(served_task.position > additional_task.position);
    reopened.close().await.expect("the reopened storage closes");
}

#[test]
fn joined_status_reports_scoped_facts_and_preserves_the_seeded_records() {
    within(exercise_status_facts);
}

async fn exercise_verified_status_snapshot() {
    const INSERTED_TASK: &str = "tsk_status_committed";
    const WRITE_BOUND: Duration = Duration::from_secs(10);

    let temp = tempfile::tempdir().expect("a temporary project root");
    let root = temp.path();
    std::fs::create_dir(root.join(".orchestry")).expect("the project marker directory is created");
    let served = ServedProject::from_root(root);
    let data = root.join("data");
    let (foreign, _) = seed(&data, "synthetic-status-other").await;
    let (owner, served_position) = seed(&data, &served.key).await;
    assert_ne!(owner.project, foreign.project);

    let fixture = reopen_storage(&data);
    let served_task = task_record(&fixture, &owner, FIXTURE_TASK).await;
    assert_eq!(served_task.position, served_position);
    let foreign_task = task_record(&fixture, &foreign, FIXTURE_TASK).await;
    let Entity::Task(mut second) = served_task.entity.clone() else {
        panic!("the served fixture must contain a task");
    };
    second.id = ADDITIONAL_TASK.into();
    second.title = "Synthetic second status task".into();
    let mut third = second.clone();
    third.id = INSERTED_TASK.into();
    third.title = "Synthetic task committed after verification".into();
    let second_task = fixture
        .transaction(owner.clone(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(second))
        })
        .await
        .expect("the second task commits before verification");
    fixture.close().await.expect("the fixture storage closes");
    drop(fixture);

    let storage = reopen_storage(&data);
    assert_eq!(
        storage
            .wal_backlog(owner.clone())
            .expect("the WAL backlog is readable")
            .oldest_read,
        None
    );
    let (walked, entered) = oneshot::channel();
    let (committed, release) = mpsc::sync_channel(1);
    storage.before_next_verified_facts(move || {
        walked.send(()).expect("the fixture writer is waiting");
        release
            .recv_timeout(WRITE_BOUND)
            .expect("the writer confirms the commit before status SQL");
    });

    let (_client, server) = UnixStream::pair().expect("a private socket pair");
    let (peer, ctx) = connection(&server, CallerKind::Cli);
    let (_server, mut binding) =
        open_session(server, &served, served.directory, peer, Origin::Local, &ctx)
            .expect("the synthetic local owner session opens");
    let read = binding
        .admit(&served.key, &ctx, |authority| {
            storage.verified_status(
                authority.caller.clone(),
                authority.project,
                VerifyOptions {
                    quick: false,
                    blobs: false,
                    deadline: Instant::now() + super::BOUND,
                    rows_per_walk: 1024,
                },
            )
        })
        .expect("the status binding admits the local owner");
    let insert = async {
        tokio::time::timeout(super::BOUND, entered)
            .await
            .expect("the verification walk reaches the facts boundary")
            .expect("the facts hook signals the writer");
        assert!(
            storage
                .wal_backlog(owner.clone())
                .expect("the WAL backlog is readable")
                .oldest_read
                .is_some(),
            "the verification pin is registered before the write"
        );
        let record = storage
            .transaction(owner.clone(), Lane::Entities, move |unit| {
                unit.create(Entity::Task(third))
            })
            .await
            .expect("the third task commits while the reader is pinned");
        assert!(
            storage
                .wal_backlog(owner.clone())
                .expect("the WAL backlog is readable")
                .oldest_read
                .is_some(),
            "the verification pin is still registered after commit"
        );
        committed.send(()).expect("the facts hook is still waiting");
        record
    };
    let (during, third_task) = tokio::join!(read, insert);
    let during = during.expect("the real verification and facts read returns");
    binding.retire();

    let report = during.verification;
    assert_eq!(report.findings(), []);
    assert_eq!(report.stop(), Some(VerifyStop::ChecksMissing));
    // The report starts with all requested checks pending. This exact
    // remainder requires Integrity, ForeignKeys, Leases, LandingState and
    // Retries to have completed. Blob checks were not requested.
    use VerifyCheck::*;
    assert_eq!(
        report.pending(),
        [
            Positions,
            BlobRegistrations,
            TaskFoldIndexAndKeys,
            TaskRecordsAndOrphans,
            EntityRecordsAndOrphans,
        ]
    );
    let VerifiedFacts::Read(pinned) = during.facts else {
        panic!("the pinned facts were not read: {:?}", during.facts);
    };
    assert_eq!(pinned.status.tasks, 2, "status must use the verifier's pin");
    assert_eq!(
        storage
            .wal_backlog(owner.clone())
            .expect("the WAL backlog is readable")
            .oldest_read,
        None
    );
    assert_eq!(
        storage
            .database_status(owner.clone())
            .await
            .expect("the database status is readable")
            .tasks,
        3
    );
    assert_eq!(
        storage
            .database_status(foreign.clone())
            .await
            .expect("the database status is readable")
            .tasks,
        1
    );
    storage.close().await.expect("the joined storage stops");
    drop(storage);

    let reopened = reopen_storage(&data);
    for (caller, expected) in [
        (&owner, served_task),
        (&owner, second_task),
        (&owner, third_task),
        (&foreign, foreign_task),
    ] {
        let id = expected.entity.id();
        assert_eq!(
            task_record(&reopened, caller, id).await,
            expected,
            "reopened record for {} / {id}",
            caller.project
        );
    }
    assert_eq!(
        reopened
            .saved_dispatch(owner)
            .expect("the saved dispatch store opens")
            .load()
            .await
            .expect("the saved dispatch value loads"),
        Some(false)
    );
    reopened.close().await.expect("the reopened storage closes");
}

#[tokio::test]
async fn joined_verify_status_excludes_a_task_committed_between_the_walk_and_facts() {
    tokio::time::timeout(
        super::BOUND + Duration::from_secs(10),
        exercise_verified_status_snapshot(),
    )
    .await
    .expect("the synthetic joined verification finishes");
}

#[test]
fn status_wire_distinguishes_null_from_numeric_zero_and_requires_both_members() {
    for (backlog, oldest, expected_backlog, expected_oldest) in [
        (None, None, Value::Null, Value::Null),
        (Some(0), Some(0), json!(0), json!(0)),
        (Some(4096), Some(23), json!(4096), json!(23)),
    ] {
        let status = DbStatus {
            tasks: 0,
            schema_version: 11,
            journal_mode: "wal".into(),
            writer_sync: db_status::SyncMode::Normal,
            wal_backlog_bytes: backlog,
            oldest_read: oldest.map(Duration::from_millis),
            missing: &[],
        };
        let body = serde_json::to_value(status_result(&status).unwrap()).unwrap();
        assert_eq!(body.get("wal_backlog_bytes"), Some(&expected_backlog));
        assert_eq!(body.get("oldest_read_ms"), Some(&expected_oldest));
        assert_eq!(body.get("tasks"), Some(&json!(0)));
        let parsed: DbStatusResult = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(parsed.wal_backlog_bytes, backlog);
        assert_eq!(parsed.oldest_read_ms, oldest);
        for member in ["wal_backlog_bytes", "oldest_read_ms"] {
            let mut omitted = body.clone();
            omitted.as_object_mut().unwrap().remove(member);
            assert!(
                serde_json::from_value::<DbStatusResult>(omitted).is_err(),
                "omitting {member} must fail"
            );
        }
    }
}
