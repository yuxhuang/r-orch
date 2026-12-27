use std::cell::Cell;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use orch_core::store::attention::{
    Attention, AttentionFacts, DeadlineGate, DiagnosticClass, ResolutionReason, RetryDeletionRoute,
    RetryOperation,
};
use orch_core::store::{Lane, Storage, StorageExt, StoreError};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use orch_proto::error::{ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::attention::AttentionItem;
use serde_json::json;

use super::*;
use crate::ops::authorization::attention::AttentionBinding;
use crate::ops::authorization::tests::{owner, session, task, worker};

const PROJECT: &str = "invented-ack";
const OTHER: &str = "invented-neighbour";
const NOW: i64 = 100;
const FIRST: &str = "synthetic-ack-first";
const SECOND: &str = "synthetic-ack-second";
const THIRD: &str = "synthetic-ack-third";

struct Fixture {
    storage: SqliteStorage,
    data: PathBuf,
    _project: tempfile::TempDir,
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

fn open(data: &Path) -> SqliteStorage {
    SqliteStorage::open(
        Arc::new(DataDir::acquire(data, &holder()).expect("the fixture directory is free")),
        StorageOptions::default(),
    )
    .expect("an invented database opens")
}

fn stranded(suffix: &str) -> AttentionFacts {
    AttentionFacts::StrandedLease {
        task: format!("tsk_{suffix}"),
        run: format!("run_{suffix}"),
        lineage: "0123456789abcdef0123456789abcdef".into(),
        epoch: 1,
        task_in_progress: true,
        agent_busy: false,
    }
}

fn deleted() -> AttentionFacts {
    AttentionFacts::RetryDiagnosticDeleted {
        task: "tsk_deleted".into(),
        route: RetryDeletionRoute::LocalClaim,
        due_at: 0,
        gate: DeadlineGate::Elapsed,
        class: DiagnosticClass::Damaged,
        operation: RetryOperation::Claim {
            run: "run_deleted".into(),
            attempt: 1,
            epoch: 1,
        },
    }
}

impl Fixture {
    async fn new() -> Self {
        let project = tempfile::tempdir().expect("an invented project has a private folder");
        let data = project.path().join("data");
        let storage = open(&data);
        storage
            .transaction(owner(PROJECT), Lane::Entities, |unit| {
                assert_eq!(unit.open_attention(&stranded("local"), NOW)?.id, 1);
                assert_eq!(unit.open_attention(&deleted(), NOW)?.id, 2);
                let dispatch_off = AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 1,
                    oldest_waiting_at: NOW - 1,
                };
                assert_eq!(unit.open_attention(&dispatch_off, NOW)?.id, 3);
                Ok(())
            })
            .await
            .expect("the two local facts are stored");
        storage
            .transaction(owner(OTHER), Lane::Entities, |unit| {
                for (idx, name) in ["foreign", "foreign2", "foreign3", "foreign4"]
                    .into_iter()
                    .enumerate()
                {
                    assert_eq!(
                        unit.open_attention(&stranded(name), NOW)?.id,
                        idx as u64 + 1
                    );
                }
                Ok(())
            })
            .await
            .expect("the other project's facts are stored");
        Self {
            _project: project,
            data,
            storage,
        }
    }

    async fn read(&self, project: &str, id: u64) -> Option<Attention> {
        self.storage
            .read(owner(project))
            .await
            .expect("a scoped snapshot opens")
            .read_attention(id)
            .await
            .expect("the row is readable")
    }

    async fn ack(
        &self,
        binding: &AttentionBinding,
        cli: &OpContext,
        frame: AttentionAckFrame,
        now_ms: i64,
    ) -> Result<Executed, ErrorBody> {
        binding
            .ack(PROJECT, cli, frame, now_ms, |caller, work| {
                attempt(&self.storage, caller, work)
            })
            .await
    }
}

fn owner_local() -> Caller {
    Caller {
        project: PROJECT.into(),
        principal: orch_core::store::Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

async fn attempt(
    storage: &SqliteStorage,
    caller: Caller,
    work: WriteWork,
) -> Result<WriteAttempt, NativeReadError> {
    storage
        .retained_write(caller, Lane::Entities, None)
        .attempt(work)
        .await
        .map_err(NativeReadError::Store)
}

fn frame(id: u64, revision: Option<u64>, key: Option<&str>) -> AttentionAckFrame {
    let line = json!({
        "id": 7, "key": key,
        "req": {"op": ACK_OP, "args": {"id": id, "expected_revision": revision}},
    });
    AttentionAckFrame::decode(line.to_string().as_bytes())
        .expect("the fixture is a valid wire request")
}

fn item(body: &str, request: &AttentionAckFrame) -> AttentionItem {
    AttentionItem::decode(
        body.as_bytes(),
        PROJECT,
        AttentionGetArgs {
            id: request.args.id,
        },
    )
    .expect("an acknowledgement carries a get-shaped item")
}

fn applied(result: Result<Executed, ErrorBody>) -> String {
    let Executed::Applied(body) = result.expect("the acknowledgement completed") else {
        panic!("the fresh acknowledgement was not applied");
    };
    body
}

fn error(result: Result<Executed, ErrorBody>, code: ErrorCode) -> ErrorBody {
    let error = result.expect_err("the acknowledgement was refused");
    assert_eq!(error.code, code);
    assert_eq!(error.execution, Execution::NotExecuted);
    error
}

#[tokio::test]
async fn clock_rollback_and_current_repeat_keep_first_ack_and_leave_stranded_open() {
    let fixture = Fixture::new().await;
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let binding = AttentionBinding::local_owner(&cli, PROJECT);
    let request = frame(1, None, Some(FIRST));
    let body = applied(fixture.ack(&binding, &cli, request.clone(), NOW - 1).await);
    let report = item(&body, &request);
    let ack = report
        .acknowledgement
        .expect("the admitted owner acknowledged the item");
    assert_eq!(ack.identity.as_str(), "local_owner");
    assert_eq!(ack.at, NOW);
    assert_eq!(report.revision.get(), 2);
    assert!(report.resolution.is_none());

    let repeat = frame(1, None, Some(SECOND));
    assert_eq!(
        applied(fixture.ack(&binding, &cli, repeat, NOW + 1).await),
        body
    );
    let foreign = fixture
        .read(OTHER, 1)
        .await
        .expect("the overlapping id exists");
    assert!(foreign.acknowledgement.is_none());
    assert_eq!(foreign.revision.get(), 1);
    fixture
        .storage
        .close()
        .await
        .expect("the fixture writer closes");
}

#[tokio::test]
async fn stale_is_atomic_and_retry_deletion_resolves_once() {
    let fixture = Fixture::new().await;
    let cli = session(CallerKind::Cli, SessionMode::AllowDestructive);
    let binding = AttentionBinding::local_owner(&cli, PROJECT);
    let stale = error(
        fixture
            .ack(&binding, &cli, frame(2, Some(9), Some(FIRST)), NOW)
            .await,
        ErrorCode::StaleRevision,
    );
    let text = stale.message.as_str();
    assert!(text.contains("expected revision 9, stored revision 1"));

    let valid = frame(2, Some(1), Some(FIRST));
    let body = applied(fixture.ack(&binding, &cli, valid.clone(), NOW).await);
    let report = item(&body, &valid);
    assert_eq!(report.revision.get(), 2);
    assert_eq!(
        report.acknowledgement.expect("the owner acknowledged").at,
        NOW
    );
    assert_eq!(
        report.resolution.expect("deletion resolves").reason,
        orch_proto::v3::attention::ResolutionReason::Acknowledged
    );
    assert_eq!(
        applied(
            fixture
                .ack(&binding, &cli, frame(2, Some(2), Some(SECOND)), NOW + 1)
                .await
        ),
        body
    );
    fixture
        .storage
        .close()
        .await
        .expect("the fixture writer closes");
}

#[tokio::test]
async fn replay_returns_the_first_bytes_even_after_resolution_and_expiry() {
    let fixture = Fixture::new().await;
    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let binding = AttentionBinding::local_owner(&cli, PROJECT);
    let request = frame(3, Some(1), Some(FIRST));
    let body = applied(fixture.ack(&binding, &cli, request.clone(), NOW).await);
    fixture
        .storage
        .transaction(owner(PROJECT), Lane::Entities, |unit| {
            let row = unit
                .get_attention(3)?
                .expect("the acked fact is still stored");
            unit.resolve_attention(3, row.revision, ResolutionReason::DispatchEnabled, NOW + 1)
        })
        .await
        .expect("the evaluator settles the first item");
    assert_eq!(
        fixture
            .ack(&binding, &cli, request.clone(), NOW + 2)
            .await
            .expect("the stored key answers"),
        Executed::Replayed(Some(body.clone()))
    );
    fixture
        .storage
        .transaction(owner(PROJECT), Lane::Entities, |unit| {
            unit.expire_attention(NOW + 2, 1)
        })
        .await
        .expect("attention retention removes the settled fact");
    assert!(fixture.read(PROJECT, 3).await.is_none());
    let reply = fixture
        .ack(&binding, &cli, request.clone(), NOW + 3)
        .await
        .expect("expiry does not remove the receipt")
        .into_ok_for_id(request.id, 10)
        .expect("the replay has a valid result frame");
    assert!(reply.replayed);
    assert_eq!(reply.ok.get(), body);

    for different in [
        frame(2, Some(1), Some(FIRST)),
        frame(3, Some(2), Some(FIRST)),
    ] {
        error(
            fixture.ack(&binding, &cli, different, NOW + 3).await,
            ErrorCode::Conflict,
        );
    }

    let foreign = error(
        fixture.ack(&binding, &cli, frame(4, None, None), NOW).await,
        ErrorCode::NotFound,
    );
    let missing = error(
        fixture.ack(&binding, &cli, frame(5, None, None), NOW).await,
        ErrorCode::NotFound,
    );
    assert_eq!(foreign.message, missing.message);
    fixture
        .storage
        .close()
        .await
        .expect("the fixture writer closes");
}

#[tokio::test]
async fn failure_storing_the_key_rolls_back_both_and_one_lost_receipt_is_unknown() {
    let mut fixture = Fixture::new().await;
    fixture
        .storage
        .close()
        .await
        .expect("the seed writer closes");
    {
        let directory =
            DataDir::acquire(&fixture.data, &holder()).expect("the fixture writer closed");
        let connection = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("the fixture-only writer opens");
        connection
            .execute_batch(
                "CREATE TRIGGER fail_ack_key BEFORE INSERT ON request_keys
             WHEN NEW.key = 'synthetic-ack-first'
             BEGIN SELECT RAISE(ABORT, 'synthetic request-key fault'); END;",
            )
            .expect("a storage fault is installed after the row mutation");
    }
    fixture.storage = open(&fixture.data);

    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let binding = AttentionBinding::local_owner(&cli, PROJECT);
    let refused = fixture
        .ack(&binding, &cli, frame(2, None, Some(FIRST)), NOW)
        .await
        .expect_err("the key insertion fault must roll back the transaction");
    assert_eq!(refused.execution, Execution::NotExecuted);
    let row = fixture
        .read(PROJECT, 2)
        .await
        .expect("the original deletion is present");
    assert_eq!(row.revision.get(), 1);
    assert!(row.acknowledgement.is_none());
    assert!(row.resolution.is_none());
    let hash = hash_body(ACK_OP, json!({"id": 2}));
    let scope = RequestScope::of(&owner_local(), FIRST).expect("the original scope is valid");
    let key = fixture
        .storage
        .transaction(owner_local(), Lane::Entities, move |unit| {
            unit.check_request_key(&scope, ACK_OP, &hash, NOW)
        })
        .await
        .expect("the request-key store is readable");
    assert!(matches!(key, orch_core::store::request_keys::KeyCheck::New));

    let calls = Cell::new(0);
    let request = frame(2, Some(1), Some(THIRD));
    let outcome = binding
        .ack(PROJECT, &cli, request.clone(), NOW, |caller, work| {
            calls.set(calls.get() + 1);
            let storage = &fixture.storage;
            async move {
                let receipt = attempt(storage, caller, work)
                    .await
                    .expect("the write returns a receipt");
                receipt.result.expect("the real operation commits");
                Err(NativeReadError::Store(StoreError::Backend(
                    orch_core::Error::other("storage_unavailable"),
                )))
            }
        })
        .await
        .expect_err("the supplied writer lost its receipt");
    assert_eq!(outcome.execution, Execution::Unknown);
    assert_eq!(calls.get(), 1);
    let result = fixture
        .ack(&binding, &cli, request, NOW + 1)
        .await
        .expect("a new call can reconcile");
    assert!(matches!(result, Executed::Replayed(Some(_))));
    fixture
        .storage
        .close()
        .await
        .expect("the fixture writer closes");
}

#[tokio::test]
async fn refused_acknowledgements_never_request_a_write() {
    let counts = Cell::new(0);
    let write = |_, _| {
        counts.set(counts.get() + 1);
        std::future::ready(Err(NativeReadError::NotPermitted))
    };
    let served = Served {
        project: PROJECT,
        lease: None,
        now_ms: NOW,
    };
    for (kind, mode) in [
        (CallerKind::Cli, SessionMode::ReadOnly),
        (CallerKind::Tui, SessionMode::Normal),
        (CallerKind::Web, SessionMode::Normal),
        (CallerKind::Mcp, SessionMode::AllowDestructive),
        (CallerKind::Agent, SessionMode::Normal),
    ] {
        let cli = session(kind, mode);
        let binding = AttentionBinding::local_owner(&cli, PROJECT);
        error(
            binding
                .ack(PROJECT, &cli, frame(1, None, Some(FIRST)), NOW, write)
                .await,
            ErrorCode::NotPermitted,
        );
    }

    let cli = session(CallerKind::Cli, SessionMode::Normal);
    let mut binding = AttentionBinding::local_owner(&cli, PROJECT);
    let unrelated = session(CallerKind::Cli, SessionMode::Normal);
    error(
        binding
            .ack(PROJECT, &unrelated, frame(1, None, Some(FIRST)), NOW, write)
            .await,
        ErrorCode::NotPermitted,
    );
    binding.retire();
    error(
        binding
            .ack(PROJECT, &cli, frame(1, None, Some(FIRST)), NOW, write)
            .await,
        ErrorCode::NotPermitted,
    );
    for mut caller in [task(), worker(), owner(OTHER)] {
        if !matches!(caller.principal, orch_core::store::Principal::Owner { .. }) {
            caller.project = PROJECT.into();
        }
        let authenticated = Authenticated {
            session_id: cli.session_id,
            caller,
            lease: None,
        };
        error(
            acknowledge(
                &served,
                &cli,
                Some(&authenticated),
                frame(1, None, Some(FIRST)),
                write,
            )
            .await,
            ErrorCode::NotPermitted,
        );
    }
    error(
        acknowledge(&served, &cli, None, frame(1, None, Some(FIRST)), write).await,
        ErrorCode::NotPermitted,
    );
    assert_eq!(counts.get(), 0);
}
