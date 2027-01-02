//! R48 on the attention replies: `attention.list`, `attention.get` and
//! `attention.ack` each name the revision of the row they describe, with two
//! rows of different revisions stored, on both stores. Inactive: every request
//! goes through [`AttentionBinding`] in this process.

use std::sync::Arc;

use orch_core::store::attention::{AttentionFacts, ResolutionReason};
use orch_core::store::{Caller, Lane, Principal, Storage, StorageExt, WriteWork};
use orch_engine::NativeReadError;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions, WriteAttempt, WriteOutcome};
use orch_infra::storage::v2::FileStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use orch_proto::v3::attention::{
    ACK_OP, AttentionAckFrame, AttentionFrame, AttentionGetArgs, AttentionId, AttentionListArgs,
    AttentionRequest, Filter,
};
use serde_json::{Value, json};

use crate::ops::OpContext;
use crate::ops::authorization::attention::AttentionBinding;
use crate::ops::protocol3::Executed;

const PROJECT: &str = "invented-r48-attention";

/// The store a reply is read from and, for an acknowledgement, written to.
enum Store {
    File(FileStorage),
    Native(SqliteStorage),
}

impl Store {
    fn storage(&self) -> &dyn Storage {
        match self {
            Self::File(storage) => storage,
            Self::Native(storage) => storage,
        }
    }
}

struct Fixture {
    store: Store,
    /// `attention.ack` takes a native write receipt, which only the native
    /// store makes. The file reference borrows one from this empty database.
    receipts: SqliteStorage,
    connection: OpContext,
    binding: AttentionBinding,
    _root: tempfile::TempDir,
}

fn database(root: &std::path::Path) -> SqliteStorage {
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = DataDir::acquire(root, &holder).expect("the fixture directory is free");
    SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .expect("an invented database opens")
}

fn owner() -> Caller {
    Caller {
        principal: Principal::Owner {
            identity: "owner".into(),
        },
        project: PROJECT.into(),
    }
}

/// Row 1 is acknowledged and then resolved, so it is at revision 3. Row 2 is
/// only opened, so it is at revision 1.
async fn seed(storage: &dyn Storage) {
    storage
        .transaction(owner(), Lane::Entities, |unit| {
            let settled = unit.open_attention(
                &AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 2,
                    oldest_waiting_at: 1,
                },
                10,
            )?;
            let acknowledged = unit.ack_attention(settled.id, settled.revision, 11)?;
            unit.resolve_attention(
                settled.id,
                acknowledged.revision,
                ResolutionReason::DispatchEnabled,
                12,
            )?;
            unit.open_attention(
                &AttentionFacts::StrandedLease {
                    task: "tsk_2".into(),
                    run: "run_2".into(),
                    lineage: "0123456789abcdef0123456789abcdef".into(),
                    epoch: 3,
                    task_in_progress: true,
                    agent_busy: false,
                },
                13,
            )?;
            Ok(())
        })
        .await
        .expect("the two rows are stored");
}

fn settled_item() -> Value {
    json!({
        "id": 1,
        "facts": {"kind": "dispatch_off_with_work", "waiting_tasks": 2, "oldest_waiting_at": 1},
        "opened_at": 10,
        "acknowledgement": {"identity": "owner", "at": 11},
        "resolution": {"reason": "dispatch_enabled", "at": 12},
        "revision": 3,
    })
}

fn stranded_item(acknowledgement: Value, revision: u64) -> Value {
    json!({
        "id": 2,
        "facts": {
            "kind": "stranded_lease",
            "task": "tsk_2",
            "run": "run_2",
            "lineage": "0123456789abcdef0123456789abcdef",
            "epoch": 3,
            "task_in_progress": true,
            "agent_busy": false,
        },
        "opened_at": 13,
        "acknowledgement": acknowledgement,
        "resolution": null,
        "revision": revision,
    })
}

impl Fixture {
    async fn new(native: bool) -> Self {
        let root = tempfile::tempdir().expect("an invented project has a private folder");
        let receipts = database(&root.path().join("receipts"));
        let store = if native {
            Store::Native(database(&root.path().join("data")))
        } else {
            Store::File(FileStorage::new(root.path().join("files")))
        };
        seed(store.storage()).await;
        let connection = OpContext::new(Session {
            caller: SessionCaller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        });
        let binding = AttentionBinding::local_owner(&connection, PROJECT);
        Self {
            store,
            receipts,
            connection,
            binding,
            _root: root,
        }
    }

    async fn read(&self, request: AttentionRequest) -> Value {
        let frame = AttentionFrame {
            id: RequestId(7.try_into().expect("the request id is nonzero")),
            req: request,
        };
        let storage = self.store.storage();
        let reply = self
            .binding
            .reply(
                PROJECT,
                &self.connection,
                frame,
                |caller, work| async move {
                    let view = storage.read(caller).await.map_err(NativeReadError::Store)?;
                    Ok(work(view.as_ref()).await)
                },
                || 41,
                |_| async { Ok(0) },
            )
            .await
            .expect("the read is answered");
        let mut lines: Vec<_> = reply.lines().collect();
        assert_eq!(lines.len(), 1);
        let frame: Value = serde_json::from_slice(&lines.remove(0)).expect("the reply is JSON");
        frame["ok"].clone()
    }

    async fn list(&self) -> Value {
        self.read(AttentionRequest::List(AttentionListArgs {
            filter: Filter::All,
            limit: None,
            cursor: None,
            sort: None,
            with_count: true,
        }))
        .await
    }

    async fn get(&self, id: u64) -> Value {
        self.read(AttentionRequest::Get(AttentionGetArgs {
            id: AttentionId::try_from(id).expect("the attention id is valid"),
        }))
        .await
    }

    async fn ack(&self, id: u64, expected: u64) -> Result<Value, ErrorBody> {
        let line = json!({
            "id": 7, "key": null,
            "req": {"op": ACK_OP, "args": {"id": id, "expected_revision": expected}},
        });
        let request = AttentionAckFrame::decode(line.to_string().as_bytes())
            .expect("the fixture is a valid wire request");
        let executed = self
            .binding
            .ack(
                PROJECT,
                &self.connection,
                request,
                20,
                |caller, work| async move { self.write(caller, work).await },
            )
            .await?;
        let Executed::Applied(body) = executed else {
            panic!("an unkeyed acknowledgement is never a replay");
        };
        Ok(serde_json::from_str(&body).expect("the result is JSON"))
    }

    async fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> Result<WriteAttempt, NativeReadError> {
        match &self.store {
            Store::Native(storage) => storage
                .retained_write(caller, Lane::Entities, None)
                .attempt(work)
                .await
                .map_err(NativeReadError::Store),
            Store::File(storage) => {
                let result = storage
                    .transaction(caller.clone(), Lane::Entities, work)
                    .await;
                let mut receipt = self
                    .receipts
                    .retained_write(caller, Lane::Entities, None)
                    .attempt(Box::new(|_| Ok(())))
                    .await
                    .map_err(NativeReadError::Store)?;
                receipt.outcome = match result {
                    Ok(()) => WriteOutcome::Committed,
                    Err(_) => WriteOutcome::RolledBack,
                };
                receipt.result = result;
                Ok(receipt)
            }
        }
    }

    /// The stored revisions of rows 1 and 2, read past the replies.
    async fn stored(&self) -> [u64; 2] {
        let view = self
            .store
            .storage()
            .read(owner())
            .await
            .expect("a scoped snapshot opens");
        let mut revisions = [0; 2];
        for (id, revision) in (1..).zip(&mut revisions) {
            *revision = view
                .read_attention(id)
                .await
                .expect("the row is readable")
                .expect("the row is stored")
                .revision
                .get();
        }
        revisions
    }

    /// List and get describe both rows as `stranded` and the settled row stand.
    async fn assert_reads(&self, stranded: &Value, revisions: [u64; 2]) {
        assert_eq!(self.stored().await, revisions);
        assert_eq!(
            self.list().await,
            json!({"items": [settled_item(), stranded], "total": 2})
        );
        assert_eq!(self.get(1).await, settled_item());
        assert_eq!(&self.get(2).await, stranded);
    }

    async fn assert_stale(&self, id: u64, expected: u64, stored: u64) {
        let error = self
            .ack(id, expected)
            .await
            .expect_err("another row's revision is stale for this one");
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::StaleRevision, Execution::NotExecuted)
        );
        let named = format!("expected revision {expected}, stored revision {stored}");
        assert!(
            error.message.as_str().contains(&named),
            "{:?}",
            error.message
        );
    }

    async fn close(self) {
        if let Store::Native(storage) = self.store {
            storage.close().await.expect("the fixture workers stop");
        }
        self.receipts
            .close()
            .await
            .expect("the receipt workers stop");
    }
}

async fn replies_name_each_rows_revision(fixture: Fixture) {
    let open = stranded_item(Value::Null, 1);
    fixture.assert_reads(&open, [3, 1]).await;

    // Each row refuses the other one's revision and neither row moves.
    fixture.assert_stale(1, 1, 3).await;
    fixture.assert_stale(2, 3, 1).await;
    fixture.assert_reads(&open, [3, 1]).await;

    let acknowledged = stranded_item(json!({"identity": "local_owner", "at": 20}), 2);
    assert_eq!(
        fixture.ack(2, 1).await.expect("row 2 is acknowledged"),
        acknowledged
    );
    // A current-revision repeat changes nothing and reports the row as it is.
    assert_eq!(
        fixture.ack(1, 3).await.expect("row 1 is already settled"),
        settled_item()
    );
    fixture.assert_reads(&acknowledged, [3, 2]).await;
    fixture.close().await;
}

#[tokio::test]
async fn file_attention_replies_name_each_rows_revision() {
    replies_name_each_rows_revision(Fixture::new(false).await).await;
}

#[tokio::test]
async fn native_attention_replies_name_each_rows_revision() {
    replies_name_each_rows_revision(Fixture::new(true).await).await;
}
