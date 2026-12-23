//! Inactive protocol 3 replies for single stored entities.

use super::{authorization::Authority, encode, protocol3::dispatch_get};
use orch_core::clock::Clock;
use orch_core::store::Storage;
use orch_infra::clock::SystemClock;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};

/// Answer a stored-entity get using the caller and commit ordinal observed by
/// the dispatcher. Agent effective configuration and remote agent resolution
/// require a separate projection before this can serve those caller paths.
#[allow(
    dead_code,
    reason = "protocol 3 get replies have no live caller before activation"
)]
pub(super) async fn get_reply<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
) -> Result<OkFrame3, ErrorBody> {
    let mut result = dispatch_get(storage, authority, request).await?;
    // Match the context point read's cutoff without purging the stored row.
    if matches!(request.req, Request::ContextGet(_))
        && result
            .as_ref()
            .and_then(|row| row.entity.get("expires_at"))
            .and_then(serde_json::Value::as_str)
            .is_some_and(|expiry| expiry < SystemClock.now_iso().as_str())
    {
        result = None;
    }
    // Only run.get and context.get represent absence as a successful null.
    if result.is_none() && !matches!(request.req, Request::RunGet(_) | Request::ContextGet(_)) {
        return Err(ErrorBody::new(
            ErrorCode::NotFound,
            "entity not found",
            Execution::NotExecuted,
        ));
    }
    Ok(OkFrame3::applied(
        request.id,
        encode(result)?,
        observed_commit_seq,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::OpContext;
    use orch_core::store::{
        Caller, CommitEvidence, Entity, Lane, Principal, ReadSnapshot, StorageExt, WriteWork,
    };
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_proto::bounded::Id;
    use orch_proto::frame::RequestId;
    use orch_proto::handshake::{self, CallerKind, Session, SessionMode};
    use orch_proto::ops::args::{
        AgentGetArgs, ContextGetArgs, GoalGetArgs, RunGetArgs, TaskGetArgs, TaskListArgs,
        TeamGetArgs,
    };
    use orch_proto::v3::key::RequestKey;
    use serde_json::{Value, json};
    use std::sync::Arc;

    const PROJECT: &str = "test-project";
    const ID: &str = "test-row";
    const MISSING: &str = "test-Row";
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
        }
    }

    fn gets(id: &str) -> [Request; 6] {
        let id = Id::try_from(id).unwrap();
        [
            Request::TaskGet(TaskGetArgs { id: id.clone() }),
            Request::GoalGet(GoalGetArgs { id: id.clone() }),
            Request::AgentGet(AgentGetArgs {
                id: id.clone(),
                effective: false,
            }),
            Request::TeamGet(TeamGetArgs { id: id.clone() }),
            Request::RunGet(RunGetArgs { id: id.clone() }),
            Request::ContextGet(ContextGetArgs { key: id }),
        ]
    }

    fn rows() -> [Entity; 6] {
        // The same key in each family makes a wrong family binding observable.
        [
            ("task", json!({
                "id": ID, "title": "test task", "description": "", "status": "todo",
                "priority": 2, "created_at": AT, "updated_at": AT, "attempts": 0, "max_attempts": 3
            })),
            ("goal", json!({
                "id": ID, "title": "test goal", "description": "", "status": "active", "created_at": AT
            })),
            ("agent", json!({
                "id": ID, "name": "test agent", "adapter": "shell", "config": {}, "status": "idle",
                "stats": {"tasks_completed":0, "tasks_failed":0, "total_runs":0, "total_runtime_ms":0}
            })),
            ("team", json!({
                "id": ID, "name": "test team", "status": "active", "members": [], "task_pool": [],
                "lead_agent_id": "test-lead", "created_at": AT, "updated_at": AT,
                "config": {"auto_claim": false}
            })),
            ("run", json!({
                "id": ID, "task_id": "test-task", "agent_id": "test-agent", "attempt": 1,
                "status": "preparing", "started_at": AT, "workspace_path": "test-workspace",
                "prompt": "test prompt"
            })),
            ("context", json!({
                "key": ID, "value": "test context", "created_at": AT, "updated_at": AT
            })),
        ]
        .map(|(kind, value)| serde_json::from_value(json!({"kind": kind, "value": value})).unwrap())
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
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        (root, storage)
    }

    // Admit only the storage access the reply can legitimately make.
    struct Reads<'a>(Option<&'a SqliteStorage>);

    #[async_trait::async_trait]
    impl Storage for Reads<'_> {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.0
                .expect("the request must be refused before storage")
                .read(caller)
                .await
        }

        async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
            panic!("a single-entity get cannot write")
        }

        async fn write_daemon_owned(
            &self,
            _: Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            panic!("a single-entity get cannot write")
        }
    }

    fn assert_frame(reply: OkFrame3, request: &RequestFrame3, payload: Value) {
        assert_eq!(
            serde_json::to_value(reply).unwrap(),
            json!({"id": request.id, "ok": payload, "commit_seq": OBSERVED}),
            "{}",
            request.req.name(),
        );
    }

    #[tokio::test]
    async fn six_gets_return_exact_versioned_rows_without_mutation() {
        let (_root, storage) = sqlite();
        let caller = owner();
        let session = session();
        let authority = authority(&caller, &session);
        for ((req, missing), row) in gets(ID).into_iter().zip(gets(MISSING)).zip(rows()) {
            let kind = row.kind();
            let before = storage
                .transaction(caller.clone(), Lane::Entities, move |unit| {
                    let first = unit.create(row.clone())?;
                    unit.update(row, first.revision)
                })
                .await
                .unwrap();
            assert_eq!(before.revision.get(), 2);

            let mut payload = json!(before.entity)["value"].clone();
            payload["revision"] = json!(2);
            let request = frame(req);
            let reply = get_reply(&Reads(Some(&storage)), &authority, &request, OBSERVED)
                .await
                .unwrap();
            assert_frame(reply, &request, payload);

            let missing = frame(missing);
            let reply = get_reply(&Reads(Some(&storage)), &authority, &missing, OBSERVED).await;
            if matches!(missing.req, Request::RunGet(_) | Request::ContextGet(_)) {
                assert_frame(reply.unwrap(), &missing, Value::Null);
            } else {
                let error = reply.unwrap_err();
                assert_eq!(error.code, ErrorCode::NotFound, "{}", missing.req.name());
                assert_eq!(error.execution, Execution::NotExecuted);
            }
            let snapshot = storage.read(caller.clone()).await.unwrap();
            assert_eq!(snapshot.get(kind, ID).await.unwrap(), Some(before));
            assert_eq!(snapshot.get(kind, MISSING).await.unwrap(), None);
        }
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn expired_context_is_absent_without_purging_the_row() {
        let (_root, storage) = sqlite();
        let [.., mut row] = rows();
        let Entity::Context(entry) = &mut row else {
            panic!("expected a context fixture");
        };
        entry.expires_at = Some("2000-01-01T00:00:00.000Z".into());
        let caller = owner();
        let before = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| unit.create(row))
            .await
            .unwrap();
        let request = frame(Request::ContextGet(ContextGetArgs {
            key: Id::try_from(ID).unwrap(),
        }));
        let reply = get_reply(
            &Reads(Some(&storage)),
            &authority(&caller, &session()),
            &request,
            OBSERVED,
        )
        .await
        .unwrap();
        assert_frame(reply, &request, Value::Null);
        let snapshot = storage.read(caller).await.unwrap();
        assert_eq!(
            snapshot.get(before.entity.kind(), ID).await.unwrap(),
            Some(before)
        );
        drop(snapshot);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn wrong_variant_is_refused_before_storage() {
        let request = frame(Request::TaskList(TaskListArgs {
            status: None,
            goal_id: None,
        }));
        let error = get_reply(
            &Reads(None),
            &authority(&owner(), &session()),
            &request,
            OBSERVED,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::InvalidArguments);
        assert_eq!(error.execution, Execution::NotExecuted);
    }

    #[tokio::test]
    async fn all_gets_refuse_wrong_project_before_storage() {
        let caller = Caller {
            project: "other-test-project".into(),
            ..owner()
        };
        let session = session();
        let authority = authority(&caller, &session);
        for req in gets(ID) {
            let error = get_reply(&Reads(None), &authority, &frame(req), OBSERVED)
                .await
                .unwrap_err();
            assert_eq!(error.code, ErrorCode::NotPermitted);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
    }

    #[tokio::test]
    async fn closed_sqlite_read_error_is_propagated() {
        let (_root, storage) = sqlite();
        storage.close().await.unwrap();
        let request = frame(Request::ContextGet(ContextGetArgs {
            key: Id::try_from(ID).unwrap(),
        }));
        let error = get_reply(
            &storage,
            &authority(&owner(), &session()),
            &request,
            OBSERVED,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::General);
        assert_eq!(error.execution, Execution::Unknown);
        assert_eq!(error.message.as_str(), "storage operation failed");
    }
}
