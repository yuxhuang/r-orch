//! Protocol 3 `config.prompt_mode.get` reply at the dispatcher (issue 1091; spec
//! R49, R97), inactive: the stored project prompt mode, or the default.

mod protocol3_support;

use std::sync::Arc;

use orch_core::store::leases::Lease;
use orch_core::store::{
    Caller, CommitEvidence, ConfigEntry, Entity, Lane, Principal, ReadSnapshot,
    Result as StoreResult, Storage, StorageExt, WriteWork,
};
use orch_daemon::ops::OpContext;
use orch_daemon::ops::authorization::{Authority, LeaseState};
use orch_daemon::ops::protocol3::dispatch_get_reply;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{SqliteStorage, StorageOptions};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{Caller as SessionCaller, CallerKind, Session, SessionMode};
use protocol3_support::*;
use serde_json::{Value, json};

const AT: &str = "2026-01-10T00:00:00.000Z";
const SEQ: u64 = 9;
const PROMPT_MODE: &str = "defaults.agent.prompt_mode";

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

/// Store the prompt mode row of `caller`'s project.
async fn set(storage: &SqliteStorage, caller: Caller, value: &str) {
    set_key(storage, caller, PROMPT_MODE, value).await;
}

/// Store the config row `key` of `caller`'s project.
async fn set_key(storage: &SqliteStorage, caller: Caller, key: &str, value: &str) {
    let row = Entity::Config(ConfigEntry {
        key: key.into(),
        value: value.into(),
    });
    storage
        .transaction(caller, Lane::Entities, move |unit| {
            unit.create(row).map(|_| ())
        })
        .await
        .unwrap();
}

async fn db(stored: Option<&str>) -> (tempfile::TempDir, SqliteStorage) {
    let root = tempfile::tempdir().unwrap();
    let storage = open(root.path());
    if let Some(value) = stored {
        set(&storage, me(), value).await;
    }
    (root, storage)
}

/// The one line of the reply, or the refusal, for `caller` in project `p`.
async fn get_as<S: Storage + ?Sized>(
    storage: &S,
    caller: &Caller,
    lease: Option<LeaseState<'_>>,
) -> Result<Value, ErrorBody> {
    let session = OpContext::new(Session {
        caller: SessionCaller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        },
        mode: SessionMode::Normal,
    });
    let authority = Authority {
        project: "p",
        caller,
        session: Some(&session),
        lease,
    };
    let request = frame(r#"{"op":"config.prompt_mode.get","args":{}}"#);
    let reply = dispatch_get_reply(storage, &authority, &request, SEQ).await?;
    let lines: Vec<Vec<u8>> = reply.lines().collect();
    assert_eq!(lines.len(), 1, "a mode is one frame");
    Ok(serde_json::from_slice(&lines[0]).unwrap())
}

fn answered(mode: &str) -> Value {
    json!({"id": 7, "ok": mode, "commit_seq": SEQ})
}

/// A storage that must not be read.
struct Unread;

#[async_trait::async_trait]
impl Storage for Unread {
    async fn read(&self, _: Caller) -> StoreResult<Box<dyn ReadSnapshot>> {
        panic!("a refused request reaches no storage")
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

#[tokio::test]
async fn prompt_mode_get_answers_the_default_when_no_row_is_stored() {
    let (_root, storage) = db(None).await;
    assert_eq!(
        get_as(&storage, &me(), None).await.unwrap(),
        answered("normal")
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn prompt_mode_get_answers_each_stored_mode() {
    for mode in ["normal", "eco"] {
        let (_root, storage) = db(Some(&format!(r#""{mode}""#))).await;
        assert_eq!(get_as(&storage, &me(), None).await.unwrap(), answered(mode));
        storage.close().await.unwrap();
    }
}

/// A damaged row is not read as the default, and nothing of it is repeated, so
/// the refusal is bounded however long the stored text is.
#[tokio::test]
async fn prompt_mode_get_refuses_a_damaged_row_by_a_fixed_message() {
    let long = format!(r#""{}""#, "x".repeat(60_000));
    for stored in [r#""loud""#, "null", "eco", "", "7", long.as_str()] {
        let (_root, storage) = db(Some(stored)).await;
        let error = get_as(&storage, &me(), None).await.unwrap_err();
        assert_eq!(
            (error.code, error.execution, error.message.as_str()),
            (
                ErrorCode::General,
                Execution::NotExecuted,
                "the stored project prompt mode is not valid"
            )
        );
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn prompt_mode_get_sees_only_the_row_of_the_callers_project() {
    let (_root, storage) = db(None).await;
    set(&storage, owner("me", "q"), r#""eco""#).await;
    assert_eq!(
        get_as(&storage, &me(), None).await.unwrap(),
        answered("normal")
    );
    storage.close().await.unwrap();

    let (_root, storage) = db(Some(r#""eco""#)).await;
    set(&storage, owner("me", "q"), r#""loud""#).await;
    assert_eq!(
        get_as(&storage, &me(), None).await.unwrap(),
        answered("eco")
    );
    storage.close().await.unwrap();
}

/// Protocol 2 validates the whole configuration. This read takes one row, so
/// damage under another key of the same project does not refuse it, while the
/// same text under its own key does.
#[tokio::test]
async fn prompt_mode_get_is_refused_for_damage_of_its_own_row_only() {
    // Not JSON, so damaged under any key.
    const DAMAGED: &str = "eco";
    // One key that sorts before the prompt mode row and one that sorts after.
    const OTHERS: [&str; 2] = [
        "defaults.agent.approval_policy",
        "scheduling.poll_interval_ms",
    ];
    for (own, expected) in [
        (None, Ok(answered("normal"))),
        (Some(r#""eco""#), Ok(answered("eco"))),
        (
            Some(DAMAGED),
            Err("the stored project prompt mode is not valid"),
        ),
    ] {
        let (_root, storage) = db(own).await;
        for key in OTHERS {
            set_key(&storage, me(), key, DAMAGED).await;
        }
        let reply = get_as(&storage, &me(), None).await;
        assert_eq!(
            reply.as_ref().map_err(|error| error.message.as_str()),
            expected.as_ref().map_err(|message| *message),
            "{own:?}"
        );
        storage.close().await.unwrap();
    }
}

/// Permission is decided before storage is read. The task that holds its lease
/// is admitted, so each refusal below is one of the principal or the lease.
#[tokio::test]
async fn prompt_mode_get_authorizes_before_it_reads() {
    let current = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lin".into(),
        epoch: 2,
        expires_at: T0 + 120_000,
    };
    let held = LeaseState {
        current: &current,
        lineage: &current.lineage,
        epoch: current.epoch,
        held_by_caller: true,
    };
    let task = task_principal("me", "p", "run_1", 2);
    let worker = Caller {
        principal: Principal::Worker {
            identity: "w".into(),
        },
        project: "p".into(),
    };
    let superseded = LeaseState { epoch: 1, ..held };
    for (caller, lease) in [
        (owner("me", "other"), None),
        (worker, Some(held)),
        (task.clone(), None),
        (task.clone(), Some(superseded)),
        (me(), Some(superseded)),
    ] {
        let error = get_as(&Unread, &caller, lease).await.unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::NotPermitted, Execution::NotExecuted),
            "{caller:?}"
        );
    }

    let (_root, storage) = db(Some(r#""eco""#)).await;
    assert_eq!(
        get_as(&storage, &task, Some(held)).await.unwrap(),
        answered("eco")
    );
    storage.close().await.unwrap();
}
