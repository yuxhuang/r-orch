use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use orch_core::store::wal::WalStore;
use orch_core::store::{Caller, Entity, Lane, Principal, Storage, StorageExt};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    SqliteStorage, StorageOptions, VerifyFinding, VerifyOptions, VerifyStop,
    migrations::SCHEMA_VERSION,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ndjson;
use orch_proto::v3::db_status::{DbStatusArgs, DbStatusFrame, DbStatusRequest};
use orch_proto::v3::response::OkFrame3;
use serde_json::{Value, json};

use super::super::DbStatusBinding;
use super::{StatusReply, not_read};
use crate::ops::OpContext;
use crate::ops::authorization::session::Authenticated;
use crate::ops::authorization::tests::{PROJECT, session, task, worker};

const BOUND: Duration = Duration::from_secs(30);

struct Fixture {
    storage: SqliteStorage,
    root: tempfile::TempDir,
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
    Fixture { storage, root }
}

fn local_owner(project: &str) -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
        project: project.into(),
    }
}

async fn add_task(storage: &SqliteStorage, project: &str, id: &str) {
    let row = serde_json::from_value(json!({
        "id": id,
        "title": "Synthetic status task",
        "description": "",
        "status": "todo",
        "priority": 2,
        "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z",
        "attempts": 0,
        "max_attempts": 3
    }))
    .expect("the literal fixture row is a valid task");
    storage
        .transaction(local_owner(project), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(row)))
        })
        .await
        .expect("the fixture task is stored");
}

/// Names that no blob has: each is one finding of a read with `blobs`.
fn plant_stray_blob_names(root: &Path, count: usize) {
    let shards = root.join("data").join("blobs").join("sha256");
    for index in 0..count {
        std::fs::write(shards.join(format!("stray-{index:03}")), b"")
            .expect("a stray name is planted");
    }
}

fn request() -> DbStatusFrame {
    DbStatusFrame {
        id: RequestId(17.try_into().expect("seventeen is a valid request ID")),
        req: DbStatusRequest::Status(DbStatusArgs {}),
    }
}

fn options(blobs: bool) -> VerifyOptions {
    VerifyOptions {
        quick: false,
        blobs,
        deadline: Instant::now() + BOUND,
        rows_per_walk: 1024,
    }
}

async fn ask(
    binding: &DbStatusBinding,
    connection: &OpContext,
    storage: &SqliteStorage,
    options: VerifyOptions,
    ordinal: &AtomicU64,
) -> Result<StatusReply, ErrorBody> {
    tokio::time::timeout(
        BOUND,
        binding.reply(PROJECT, connection, request(), storage, options, || {
            ordinal.load(Ordering::SeqCst)
        }),
    )
    .await
    .expect("the reply ends")
}

fn body(frame: &OkFrame3) -> Value {
    serde_json::from_str(frame.ok.get()).expect("the reply body is JSON")
}

#[tokio::test]
async fn a_commit_after_the_pin_is_in_no_part_of_the_reply() {
    let Fixture {
        storage,
        root: _root,
    } = fixture();
    add_task(&storage, PROJECT, "tsk_first").await;
    add_task(&storage, PROJECT, "tsk_second").await;
    add_task(&storage, "other", "tsk_foreign").await;
    let backlog = || {
        storage
            .wal_backlog(local_owner(PROJECT))
            .expect("the backlog is readable")
            .bytes
    };
    let before = backlog();
    assert!(before.is_some_and(|bytes| bytes > 0), "{before:?}");
    let ordinal = Arc::new(AtomicU64::new(41));
    let (writer, advanced) = (storage.clone(), ordinal.clone());
    let runtime = tokio::runtime::Handle::current();
    storage.before_next_verified_facts(move || {
        runtime.block_on(async {
            tokio::time::timeout(BOUND, add_task(&writer, PROJECT, "tsk_committed"))
                .await
                .expect("the writer answers while the reader is pinned");
        });
        advanced.store(42, Ordering::SeqCst);
    });
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let binding = DbStatusBinding::local_owner(&connection, PROJECT);

    let during = ask(&binding, &connection, &storage, options(false), &ordinal)
        .await
        .expect("the local owner is admitted");

    assert_eq!(ordinal.load(Ordering::SeqCst), 42, "the writer committed");
    assert_ne!(backlog(), before, "the commit grew the log");
    let frame = during.status.expect("a status");
    assert_eq!(frame.id, request().id);
    assert_eq!(frame.commit_seq, 41);
    assert!(!frame.replayed && !frame.result_truncated);
    assert_eq!(
        body(&frame),
        json!({
            "completeness": "incomplete",
            "tasks": 2,
            "schema_version": SCHEMA_VERSION,
            "journal_mode": "wal",
            "writer_sync": "normal",
            "wal_backlog_bytes": before,
            "oldest_read_ms": null,
            "missing": [
                "database_path", "sizes", "generation", "free_space_and_floor",
                "other_row_counts", "maintenance_job_runs", "import_record", "legacy_changes"
            ]
        })
    );
    assert_eq!(during.verification.findings(), []);
    assert_eq!(during.verification.stop(), Some(VerifyStop::ChecksMissing));

    // The next call sees the commit, and reports another read that is open.
    let held = storage
        .read(local_owner(PROJECT))
        .await
        .expect("a second read opens");
    let after = ask(&binding, &connection, &storage, options(false), &ordinal)
        .await
        .expect("the local owner is admitted again");
    drop(held);
    let frame = after.status.expect("a status");
    assert_eq!(frame.commit_seq, 42);
    assert_eq!(body(&frame)["tasks"], 3);
    assert!(body(&frame)["oldest_read_ms"].is_u64());
    storage.close().await.expect("the storage closes");
}

/// Closed storage answers every access with a storage error, so a call that is
/// refused as not permitted asked it for nothing.
#[tokio::test]
async fn a_refused_call_takes_no_ordinal_and_reaches_no_storage() {
    let Fixture {
        storage,
        root: _root,
    } = fixture();
    storage.close().await.expect("the storage closes");

    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let another = session(CallerKind::Cli, SessionMode::Normal);
    let bound = DbStatusBinding::local_owner(&cli, PROJECT);
    let elsewhere = DbStatusBinding::local_owner(&cli, "other");
    let mut retired = DbStatusBinding::local_owner(&cli, PROJECT);
    retired.retire();
    let injected = |caller: Caller| DbStatusBinding {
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
        let connection = session(kind, SessionMode::Normal);
        let binding = DbStatusBinding::local_owner(&connection, PROJECT);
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
                request(),
                &storage,
                options(false),
                commit_seq,
            )
            .await
            .expect_err(what);
        assert_eq!(error.code, ErrorCode::NotPermitted, "{what}");
        assert_eq!(error.execution, Execution::NotExecuted, "{what}");
        assert_eq!(taken.get(), 0, "{what}");
    }

    let error = bound
        .reply(
            PROJECT,
            &cli,
            request(),
            &storage,
            options(false),
            commit_seq,
        )
        .await
        .expect_err("closed storage answers no admitted call");
    assert_ne!(error.code, ErrorCode::NotPermitted);
    assert_eq!(taken.get(), 1);
}

#[tokio::test]
async fn the_findings_are_bounded_and_kept_beside_a_small_status() {
    for (planted, kept, stop) in [
        (1, 1, VerifyStop::ChecksMissing),
        (100, 100, VerifyStop::ChecksMissing),
        (101, 100, VerifyStop::FindingLimit),
    ] {
        let Fixture { storage, root } = fixture();
        add_task(&storage, PROJECT, "tsk_first").await;
        plant_stray_blob_names(root.path(), planted);
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let binding = DbStatusBinding::local_owner(&connection, PROJECT);

        let reply = ask(
            &binding,
            &connection,
            &storage,
            options(true),
            &AtomicU64::new(0),
        )
        .await
        .expect("the local owner is admitted");

        let findings = reply.verification.findings();
        assert_eq!(findings.len(), kept, "planted {planted}");
        assert!(
            findings
                .iter()
                .all(|finding| *finding == VerifyFinding::StrayBlobName {}),
            "{findings:?}"
        );
        assert_eq!(reply.verification.stop(), Some(stop), "planted {planted}");
        let frame = reply.status.expect("findings do not withhold the status");
        assert_eq!(body(&frame)["tasks"], 1);
        assert!(body(&frame).get("findings").is_none());
        let line = ndjson::encode(&frame, MAX_FRAME_BYTES).expect("the reply encodes");
        assert!(line.len() < 1024, "{} bytes", line.len());
        storage.close().await.expect("the storage closes");
    }
}

#[tokio::test]
async fn a_status_that_cannot_be_read_is_an_error_beside_the_verification() {
    let Fixture { storage, root } = fixture();
    plant_stray_blob_names(root.path(), 1);
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let binding = DbStatusBinding::local_owner(&connection, PROJECT);
    let ordinal = AtomicU64::new(0);

    // Past before the call: nothing is walked and no record is read.
    let expired = VerifyOptions {
        deadline: Instant::now(),
        ..options(true)
    };
    let unwalked = ask(&binding, &connection, &storage, expired, &ordinal)
        .await
        .expect("the local owner is admitted");
    let error = unwalked.status.expect_err("no status without a walk");
    assert_eq!(error.code, ErrorCode::SnapshotExpired);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(unwalked.verification.findings(), []);
    assert_eq!(
        unwalked.verification.stop(),
        Some(VerifyStop::SnapshotExpired)
    );

    // Passing between the walk and the records: the walk's finding stays.
    let deadline = Instant::now() + Duration::from_secs(5);
    let reached = Arc::new(AtomicBool::new(false));
    let seen = reached.clone();
    storage.before_next_verified_facts(move || {
        seen.store(true, Ordering::SeqCst);
        std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
    });
    let walked = VerifyOptions {
        deadline,
        ..options(true)
    };
    let walked = ask(&binding, &connection, &storage, walked, &ordinal)
        .await
        .expect("the local owner is admitted");
    assert!(
        reached.load(Ordering::SeqCst),
        "the walk did not get to the records"
    );
    let error = walked.status.expect_err("no status from a lost pin");
    assert_eq!(error.code, ErrorCode::SnapshotExpired);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(
        walked.verification.findings(),
        [VerifyFinding::StrayBlobName {}]
    );
    assert_eq!(
        walked.verification.stop(),
        Some(VerifyStop::SnapshotExpired)
    );
    storage.close().await.expect("the storage closes");
}

#[test]
fn a_verification_without_records_answers_with_its_category_alone() {
    for (stop, code) in [
        (VerifyStop::IntegrityDamage, ErrorCode::StorageUnavailable),
        (VerifyStop::SnapshotExpired, ErrorCode::SnapshotExpired),
        (VerifyStop::SnapshotUnavailable, ErrorCode::General),
        (VerifyStop::ReadFailed, ErrorCode::General),
        (VerifyStop::Cancelled, ErrorCode::General),
    ] {
        assert_eq!(not_read(Some(stop)).code, code, "{stop:?}");
    }
}
