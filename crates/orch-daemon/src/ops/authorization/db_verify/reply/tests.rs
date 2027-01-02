use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use orch_core::store::{Caller, Entity, Lane, Principal, StorageExt};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, EpochSource, FindingName, RetryCheck, SqliteStorage, StorageOptions,
    Synchronous, VerifyFinding, VerifyStop, open_connection,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ndjson;
use orch_proto::v3::db_verify::{DbVerifyArgs, DbVerifyFrame, DbVerifyResult, Name, Stop};
use orch_proto::v3::response::OkFrame3;
use serde_json::{Value, json};

use super::super::DbVerifyBinding;
use super::{VerifyLimits, wire_finding, wire_name, wire_stop};
use crate::ops::OpContext;
use crate::ops::authorization::session::Authenticated;
use crate::ops::authorization::tests::{PROJECT, session, task, worker};

use crate::ops::protocol3::read_error;

impl DbVerifyBinding {
    pub(crate) async fn reply_standalone(
        &self,
        project: &str,
        connection: &OpContext,
        request: DbVerifyFrame,
        storage: &SqliteStorage,
        limits: VerifyLimits,
        commit_seq: impl FnOnce() -> u64,
    ) -> Result<OkFrame3, ErrorBody> {
        self.reply_with_limits(
            project,
            connection,
            request,
            |caller, options| async move {
                storage
                    .verified_status(caller, project, options)
                    .await
                    .map_err(|error| read_error(&error))
            },
            || limits,
            commit_seq,
        )
        .await
    }
}

const BOUND: Duration = Duration::from_secs(30);

struct Fixture {
    storage: SqliteStorage,
    root: tempfile::TempDir,
}

fn fixture() -> Fixture {
    fixture_with(|_| {})
}

fn fixture_with(seed: impl FnOnce(&DataDir)) -> Fixture {
    let root = tempfile::tempdir().expect("a temporary data root");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = DataDir::acquire(&root.path().join("data"), &holder).expect("a free data directory");
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("the fixture database opens");
    seed(&data);
    Fixture { storage, root }
}

fn local_owner() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
        project: PROJECT.into(),
    }
}

async fn add_task(storage: &SqliteStorage, id: &str) {
    let row = serde_json::from_value(json!({
        "id": id,
        "title": "Synthetic verification task",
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
        .transaction(local_owner(), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(row)))
        })
        .await
        .expect("the fixture task is stored");
}

/// Names that no blob has: each is one finding of a walk with `blobs`.
fn plant_stray_blob_names(root: &Path, count: usize) {
    let shards = root.join("data").join("blobs").join("sha256");
    for index in 0..count {
        std::fs::write(shards.join(format!("stray-{index:03}")), b"")
            .expect("a stray name is planted");
    }
}

/// Every name below the data directory with the bytes of each file. The
/// shared-memory index is left out: SQLite's readers write their marks in it.
fn stored_files(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut files = BTreeMap::new();
    let mut open = vec![root.join("data")];
    while let Some(dir) = open.pop() {
        for entry in std::fs::read_dir(&dir).expect("the data directory is listed") {
            let path = entry.expect("the entry is read").path();
            if path.is_dir() {
                files.insert(path.clone(), None);
                open.push(path);
            } else if !path.to_string_lossy().ends_with("-shm") {
                let bytes = std::fs::read(&path).expect("the file is read");
                files.insert(path, Some(bytes));
            }
        }
    }
    files
}

/// The request as a connection would send it.
fn request(args: DbVerifyArgs) -> DbVerifyFrame {
    let line = json!({"id": 23, "req": {"op": "db.verify", "args": args}}).to_string();
    DbVerifyFrame::decode(line.as_bytes()).expect("the fixture line is the request")
}

fn args(quick: bool, blobs: bool) -> DbVerifyArgs {
    DbVerifyArgs { quick, blobs }
}

fn limits() -> VerifyLimits {
    VerifyLimits {
        deadline: Instant::now() + BOUND,
        rows_per_walk: 1024,
    }
}

async fn ask(
    storage: &SqliteStorage,
    mode: SessionMode,
    args: DbVerifyArgs,
    limits: VerifyLimits,
    ordinal: &AtomicU64,
) -> OkFrame3 {
    let connection = session(CallerKind::Cli, mode);
    let binding = DbVerifyBinding::local_owner(&connection, PROJECT);
    tokio::time::timeout(
        BOUND,
        binding.reply_standalone(PROJECT, &connection, request(args), storage, limits, || {
            ordinal.load(Ordering::SeqCst)
        }),
    )
    .await
    .expect("the reply ends")
    .expect("the local owner is answered")
}

fn body(frame: &OkFrame3) -> Value {
    serde_json::from_str(frame.ok.get()).expect("the reply body is JSON")
}

fn report(frame: &OkFrame3) -> DbVerifyResult {
    serde_json::from_str(frame.ok.get()).expect("the reply body is a verification result")
}

#[tokio::test]
async fn the_local_owner_gets_a_clean_report_of_every_requested_check() {
    let Fixture {
        storage,
        root: _root,
    } = fixture();
    add_task(&storage, "tsk_first").await;
    let ordinal = Arc::new(AtomicU64::new(41));
    let advanced = ordinal.clone();
    storage.before_next_verified_facts(move || advanced.store(42, Ordering::SeqCst));

    let mut expected_seq = 41;
    for mode in [SessionMode::Normal, SessionMode::ReadOnly] {
        for (quick, blobs) in [(false, false), (false, true), (true, false), (true, true)] {
            let asked = args(quick, blobs);
            let frame = ask(&storage, mode, asked, limits(), &ordinal).await;

            assert_eq!(frame.id, request(asked).id);
            // The first call: the ordinal was taken before its transaction.
            assert_eq!(frame.commit_seq, expected_seq);
            expected_seq = 42;
            assert!(!frame.replayed && !frame.result_truncated);
            assert_eq!(
                body(&frame),
                json!({
                    "requested": {"quick": quick, "blobs": blobs},
                    "checks": {
                        "integrity": true,
                        "foreign_keys": true,
                        "invariants": true,
                        "blobs": blobs
                    },
                    "findings": [],
                    "stop": null
                })
            );
            assert!(report(&frame).is_clean_for(asked));
        }
    }
    storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn the_findings_of_a_reply_are_bounded() {
    for (planted, kept, stop) in [
        (1, 1, None),
        (100, 100, None),
        (101, 100, Some(Stop::FindingLimit)),
    ] {
        let Fixture { storage, root } = fixture();
        plant_stray_blob_names(root.path(), planted);
        let ordinal = AtomicU64::new(0);

        let frame = ask(
            &storage,
            SessionMode::Normal,
            args(false, true),
            limits(),
            &ordinal,
        )
        .await;

        let result = report(&frame);
        assert_eq!(result.findings().len(), kept, "planted {planted}");
        assert_eq!(result.stop(), stop, "planted {planted}");
        assert_eq!(
            body(&frame)["findings"][0],
            json!({"kind": "stray_blob_name"})
        );
        let line = ndjson::encode(&frame, MAX_FRAME_BYTES).expect("the reply encodes");
        assert!(line.len() < 70_000, "{} bytes", line.len());

        // Without `blobs` the store's names are not walked.
        let frame = ask(
            &storage,
            SessionMode::Normal,
            args(false, false),
            limits(),
            &ordinal,
        )
        .await;
        assert_eq!(report(&frame).findings(), []);
        storage.close().await.expect("the storage closes");
    }
}

#[tokio::test]
async fn a_walk_that_a_bound_ends_is_reported_as_ended() {
    let Fixture { storage, root } = fixture();
    plant_stray_blob_names(root.path(), 1);
    let ordinal = AtomicU64::new(0);
    let asked = args(false, true);

    let expired = VerifyLimits {
        deadline: Instant::now(),
        ..limits()
    };
    let frame = ask(&storage, SessionMode::Normal, asked, expired, &ordinal).await;
    assert_eq!(
        body(&frame),
        json!({
            "requested": {"quick": false, "blobs": true},
            "checks": {
                "integrity": false,
                "foreign_keys": false,
                "invariants": false,
                "blobs": false
            },
            "findings": [],
            "stop": "snapshot_expired"
        })
    );

    let no_rows = VerifyLimits {
        rows_per_walk: 0,
        ..limits()
    };
    let frame = ask(&storage, SessionMode::Normal, asked, no_rows, &ordinal).await;
    let result = report(&frame);
    assert_eq!(result.stop(), Some(Stop::RowLimit));
    assert!(result.checks().integrity);
    assert!(!result.checks().blobs);
    assert!(!result.is_clean_for(asked));
    storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn expiry_on_the_live_pin_keeps_the_accumulated_finding_on_the_wire() {
    let Fixture { storage, root } = fixture();
    plant_stray_blob_names(root.path(), 1);
    let asked = args(false, true);
    let deadline = Instant::now() + Duration::from_secs(5);
    let limits = VerifyLimits {
        deadline,
        ..limits()
    };
    let handle = tokio::runtime::Handle::current();
    let (expired, mut after_walk) = tokio::sync::oneshot::channel();

    // This hook is reached after the walk emits its findings, while the
    // transaction is still pinned. Hold that pin until its actual deadline.
    storage.before_next_verified_facts(move || {
        handle.block_on(async { tokio::time::sleep_until(deadline.into()).await });
        expired.send(()).expect("the expiry witness is retained");
    });

    let frame = ask(
        &storage,
        SessionMode::Normal,
        asked,
        limits,
        &AtomicU64::new(0),
    )
    .await;
    after_walk
        .try_recv()
        .expect("the walk reached the hook before the deadline");
    assert_eq!(
        body(&frame),
        json!({
            "requested": { "quick": false, "blobs": true },
            "checks": {
                "integrity": true,
                "foreign_keys": true,
                "invariants": true,
                "blobs": true
            },
            "findings": [{ "kind": "stray_blob_name" }],
            "stop": "snapshot_expired"
        })
    );
    assert!(!report(&frame).is_clean_for(asked));
    storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn a_verification_changes_nothing_that_is_stored() {
    let Fixture { storage, root } = fixture();
    add_task(&storage, "tsk_first").await;
    plant_stray_blob_names(root.path(), 101);
    let ordinal = AtomicU64::new(0);
    let before = stored_files(root.path());

    for quick in [false, true] {
        let frame = ask(
            &storage,
            SessionMode::Normal,
            args(quick, true),
            limits(),
            &ordinal,
        )
        .await;
        assert_eq!(report(&frame).findings().len(), 100);
    }

    assert!(
        stored_files(root.path()) == before,
        "a verification left the data directory other than it was"
    );
    // The comparison does see a row that storage writes.
    add_task(&storage, "tsk_second").await;
    assert!(stored_files(root.path()) != before);
    storage.close().await.expect("the storage closes");
}

#[tokio::test]
async fn the_inactive_reply_carries_all_five_position_findings() {
    let Fixture { storage, root } = fixture_with(|data| {
        let writer = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        writer.execute_batch(
            "INSERT INTO counters VALUES ('project','position:context',-1),
                                         ('project','position:task',2),
                                         ('other','position:task',-9);
             INSERT INTO messages(project_id,id,from_agent_id,subject,body,created_at_text,
                                  channel,status,position,revision)
                  VALUES ('project','a','sender','','','','direct','pending',3,1),
                         ('project','b','sender','','','','direct','pending',3,1);
             INSERT INTO tasks(project_id,id,title,description,status,priority,attempts,max_attempts,
                               position,created_by_kind,created_at,updated_at,revision)
                  VALUES ('project','a','','','todo',1,0,1,0,'owner',0,0,1),
                         ('project','b','','','todo',1,0,1,3,'owner',0,0,1);",
        ).unwrap();
    });
    let before = stored_files(root.path());
    let asked = args(true, false);
    let ordinal = AtomicU64::new(0);
    let expected = [
        json!({"kind": "negative_position_counter", "table": "context_entries", "counter": -1}),
        json!({"kind": "missing_position_counter", "table": "messages"}),
        json!({"kind": "duplicate_position", "table": "messages", "position": 3}),
        json!({"kind": "nonpositive_position", "table": "tasks", "row": {"id": "a"}, "position": 0}),
        json!({"kind": "position_beyond_counter", "table": "tasks", "row": {"id": "b"}, "position": 3, "counter": 2}),
    ];
    // The planted rows hold no record, which the record checks name once the
    // position walk is through.
    let records = [
        json!({"kind": "invalid_task_record", "task": {"id": "a"}}),
        json!({"kind": "invalid_task_record", "task": {"id": "b"}}),
        json!({"kind": "invalid_entity_record", "row": {"id": "a"}}),
        json!({"kind": "invalid_entity_record", "row": {"id": "b"}}),
    ];
    let every: Vec<_> = expected.iter().chain(&records).cloned().collect();
    for (rows, count, stop) in [(3, 4, Some(Stop::RowLimit)), (4, 9, None)] {
        let limits = VerifyLimits {
            rows_per_walk: rows,
            ..limits()
        };
        let frame = ask(&storage, SessionMode::Normal, asked, limits, &ordinal).await;
        let result = report(&frame);
        assert_eq!(result.stop(), stop);
        assert!(result.checks().integrity);
        assert!(result.checks().foreign_keys);
        assert_eq!(result.checks().invariants, stop.is_none());
        assert!(!result.is_clean_for(asked));
        assert_eq!(body(&frame)["findings"], json!(every[..count]));
    }
    assert!(
        stored_files(root.path()) == before,
        "verification changes stored files"
    );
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
    let bound = DbVerifyBinding::local_owner(&cli, PROJECT);
    let elsewhere = DbVerifyBinding::local_owner(&cli, "other");
    let mut retired = DbVerifyBinding::local_owner(&cli, PROJECT);
    retired.retire();
    let injected = |caller: Caller| DbVerifyBinding {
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
        let binding = DbVerifyBinding::local_owner(&connection, PROJECT);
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
        let error: ErrorBody = binding
            .reply_standalone(
                project,
                connection,
                request(args(false, false)),
                &storage,
                limits(),
                commit_seq,
            )
            .await
            .expect_err(what);
        assert_eq!(error.code, ErrorCode::NotPermitted, "{what}");
        assert_eq!(error.execution, Execution::NotExecuted, "{what}");
        assert_eq!(taken.get(), 0, "{what}");
    }

    let error = bound
        .reply_standalone(
            PROJECT,
            &cli,
            request(args(false, false)),
            &storage,
            limits(),
            commit_seq,
        )
        .await
        .expect_err("closed storage answers no admitted call");
    assert_ne!(error.code, ErrorCode::NotPermitted);
    assert_eq!(taken.get(), 1);
}

/// The reply takes a decoded request, and these lines decode to none.
#[test]
fn a_line_that_is_not_the_request_gives_the_reply_nothing() {
    for line in [
        r#"{"id":1,"req":{"op":"db.verify","args":{}}}"#,
        r#"{"id":1,"req":{"op":"db.verify","args":{"quick":"yes","blobs":false}}}"#,
        r#"{"id":1,"req":{"op":"db.verify","args":{"quick":false,"blobs":false,"project":"other"}}}"#,
        r#"{"id":1,"req":{"op":"db.status","args":{}}}"#,
        r#"{"id":1,"key":"k","req":{"op":"db.verify","args":{"quick":false,"blobs":false}}}"#,
        "{",
    ] {
        assert!(DbVerifyFrame::decode(line.as_bytes()).is_err(), "{line}");
    }
}

/// The wire form of a stored finding is the stored form: the same kind, members
/// and values.
#[test]
fn every_stored_finding_keeps_its_kind_and_members_on_the_wire() {
    use VerifyFinding as F;
    let id = || FindingName::Id("tsk_synthetic-1".into());
    let digest = || FindingName::Sha256("ab".repeat(32));
    let mut stored = vec![
        F::IntegrityDamage {},
        F::ForeignKey {
            table: id(),
            row: FindingName::Unavailable,
            constraint: 3,
        },
        F::NoMatchingRun { lease: id() },
        F::FinishedRun { lease: digest() },
        F::UnreadableRunStatus { lease: id() },
        F::CounterBelowOne {
            task: id(),
            next_epoch: -1,
        },
        F::EpochBelowMinimum {
            source: EpochSource::Lease,
            row: id(),
            epoch: 0,
        },
        F::EpochAtOrAboveNext {
            source: EpochSource::Run,
            row: id(),
            epoch: 4,
            next_epoch: 4,
        },
        F::UnreadableIdentity {
            source: EpochSource::Counter,
            row: id(),
        },
        F::UnreadableEpoch {
            source: EpochSource::Lease,
            row: id(),
        },
        F::DoneWithoutLandingState { task: id() },
        F::HeaderlessRetryChunk {
            task: id(),
            ordinal: 1,
        },
        F::OrphanRetryChunk {
            task: digest(),
            ordinal: 2,
        },
        F::OversizedRetryChunkKey {
            bytes: 9000,
            ordinal: 3,
        },
        F::StrayBlobName {},
        F::MissingBlobRegistration { blob: digest() },
        F::DuplicateTaskFoldKey { task: id() },
        F::MissingTaskFoldIndex {},
        F::InvalidTaskRecord { task: id() },
        F::OrphanTaskDetail { task: id() },
        F::OrphanTaskBlobRef { task: id() },
        F::InvalidEntityRecord { row: id() },
        F::OrphanEntityDetail { row: id() },
        F::OrphanEntityBlobRef { row: id() },
        F::OrphanMember { row: id() },
        F::MissingBlob {
            hash: "a".repeat(64),
        },
        F::UnreadableBlob {
            hash: "b".repeat(64),
        },
        F::BlobSizeMismatch {
            hash: "c".repeat(64),
        },
        F::BlobHashMismatch {
            hash: "d".repeat(64),
        },
    ];
    use RetryCheck as C;
    stored.extend(
        [
            C::ColumnValue,
            C::TaskKeySize,
            C::TaskId,
            C::Attempt,
            C::Deadline,
            C::DocumentSize,
            C::MissingDiagnostic,
            C::FormatVersion,
            C::InlineSize,
            C::DocumentMembers,
            C::DocumentSyntax,
            C::WholeHashSyntax,
            C::IndirectSize,
            C::ChunkCount,
            C::ChunkOrder,
            C::ChunkSize,
            C::ChunkHashSyntax,
            C::BlobRegistration,
            C::Other,
        ]
        .map(|check| F::InvalidRetryRow {
            task: FindingName::Unavailable,
            check,
            key_bytes: Some(9000),
        }),
    );
    for finding in stored {
        assert_eq!(
            serde_json::to_value(wire_finding(&finding).expect("the finding maps"))
                .expect("the wire finding is JSON"),
            serde_json::to_value(&finding).expect("the stored finding is JSON"),
        );
    }
}

#[test]
fn a_key_that_the_wire_cannot_carry_is_unavailable() {
    for name in [
        FindingName::Id("not an id".into()),
        FindingName::Id("../escape".into()),
        FindingName::Id("x".repeat(129)),
        FindingName::Sha256("not a digest".into()),
    ] {
        assert_eq!(wire_name(&name), Name::Unavailable, "{name:?}");
    }
}

#[test]
fn a_stop_is_passed_on_and_an_unfinished_check_names_none() {
    for (stored, wire) in [
        (VerifyStop::SnapshotUnavailable, Stop::SnapshotUnavailable),
        (VerifyStop::SnapshotExpired, Stop::SnapshotExpired),
        (VerifyStop::Cancelled, Stop::Cancelled),
        (VerifyStop::IntegrityDamage, Stop::IntegrityDamage),
        (VerifyStop::ReadFailed, Stop::ReadFailed),
        (VerifyStop::RowLimit, Stop::RowLimit),
        (VerifyStop::IndirectCounterLimit, Stop::IndirectCounterLimit),
        (VerifyStop::RetryKeyLimit, Stop::RetryKeyLimit),
        (VerifyStop::FindingLimit, Stop::FindingLimit),
    ] {
        assert_eq!(wire_stop(Some(stored)).ok(), Some(Some(wire)), "{stored:?}");
    }
    assert_eq!(wire_stop(Some(VerifyStop::ChecksMissing)).ok(), Some(None));
    assert_eq!(wire_stop(None).ok(), Some(None));
    let error = wire_stop(Some(VerifyStop::Refused)).expect_err("a refusal is no report");
    assert_eq!(error.code, ErrorCode::NotPermitted);
}

/// A registration whose digest cannot be read has no finding kind. The answer
/// is not clean, which is the command's nonzero exit, keeps the other findings
/// and carries none of the stored text.
#[tokio::test]
async fn an_unreadable_registration_is_an_incomplete_answer_that_keeps_the_other_findings() {
    let absent = "0".repeat(64);
    let planted = absent.clone();
    let Fixture {
        storage,
        root: _root,
    } = fixture_with(move |data| {
        open_connection(data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the fixture database opens")
            .execute_batch(&format!(
                "INSERT INTO blobs VALUES
                   ('{PROJECT}','{planted}',1,'disk',0,NULL),
                   ('{PROJECT}','stored-marker',1,'disk',0,NULL)"
            ))
            .expect("the registrations are planted");
    });
    let asked = args(false, true);

    let frame = ask(
        &storage,
        SessionMode::Normal,
        asked,
        limits(),
        &AtomicU64::new(1),
    )
    .await;

    let result = report(&frame);
    assert!(!result.is_clean_for(asked));
    assert_eq!(result.stop(), Some(Stop::ReadFailed));
    let checks = result.checks();
    assert!(checks.integrity && checks.foreign_keys && checks.invariants);
    assert!(!checks.blobs);
    assert_eq!(
        body(&frame)["findings"],
        json!([{"kind": "missing_blob", "hash": absent}])
    );
    assert!(!frame.ok.get().contains("stored-marker"));
    storage.close().await.expect("the storage closes");
}
