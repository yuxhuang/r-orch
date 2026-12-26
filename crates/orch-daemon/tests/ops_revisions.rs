//! Revisions and typed storage errors at the dispatcher (spec R48, R51), inactive.

mod protocol3_support;

use orch_core::storage::ContextEntry;
use orch_core::store::attention::AttentionFacts;
use orch_core::store::{Entity, EntityKind, Lane, Storage, StorageExt, StoreError, UnitOfWork};
use orch_daemon::ops::protocol3::{
    Executed, ack_attention, execute_reference_change as execute_change, get_versioned,
    store_error, update_entity, versioned,
};
use orch_proto::error::{ErrorCode, Execution, exit};
use orch_proto::v3::revision::Revision;
use protocol3_support::*;
use serde_json::Value;

fn rev(n: u64) -> Option<Revision> {
    Revision::new(n)
}

fn retitled(id: &str, title: &str) -> Entity {
    let mut t = task(id);
    t.title = title.into();
    Entity::Task(Box::new(t))
}

#[tokio::test]
async fn entities_carry_a_revision() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let context = ContextEntry {
        key: "k".into(),
        value: "v".into(),
        created_at: "2025-01-01T00:00:00.000Z".into(),
        updated_at: "2025-01-01T00:00:00.000Z".into(),
        ttl_ms: None,
        expires_at: None,
    };
    let entities = [
        Entity::Task(Box::new(task("tsk_1"))),
        Entity::Agent(Box::new(make_agent())),
        Entity::Run(Box::new(make_run())),
        Entity::Context(context),
        Entity::Config(orch_core::store::ConfigEntry {
            key: "c".into(),
            value: "1".into(),
        }),
        Entity::Template(orch_core::store::TemplateEntry {
            name: "t".into(),
            body: "b".into(),
        }),
    ];
    for entity in entities {
        let (kind, id) = (entity.kind(), entity.id().to_owned());
        storage
            .transaction(me.clone(), Lane::Entities, move |unit| {
                unit.create(entity).map(|_| ())
            })
            .await
            .unwrap();
        let got = get_versioned(&*storage, me.clone(), kind, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.revision.get(), 1, "{kind:?}: 1 at creation");
        let json = serde_json::to_value(&got).unwrap();
        assert_eq!(json["revision"], 1, "{kind:?}");
        assert!(
            got.entity.as_object().unwrap().get("revision").is_none(),
            "{kind:?}: the entity has no revision field of its own to clash with"
        );
    }
    assert!(
        get_versioned(&*storage, me, EntityKind::Task, "missing")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn an_update_goes_up_by_one() {
    let storage = Counting::new();
    let me = owner("me", "p");
    create_task(&*storage, &me, "tsk_1").await;
    for expected in 2..=4 {
        storage
            .transaction(me.clone(), Lane::Entities, move |unit| {
                update_entity(unit, retitled("tsk_1", &format!("v{expected}")), None).map(|_| ())
            })
            .await
            .unwrap();
        assert_eq!(revision_of(&*storage, &me, "tsk_1").await, Some(expected));
    }
}

#[tokio::test]
async fn stale_expected_revision_is_refused() {
    let storage = Counting::new();
    let me = owner("me", "p");
    create_task(&*storage, &me, "tsk_1").await;
    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            update_entity(unit, retitled("tsk_1", "second"), None).map(|_| ())
        })
        .await
        .unwrap();
    assert_eq!(revision_of(&*storage, &me, "tsk_1").await, Some(2));

    let error = storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            update_entity(unit, retitled("tsk_1", "lost"), rev(1)).map(|_| ())
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, StoreError::StaleRevision { .. }),
        "{error:?}"
    );
    let body = store_error(&error);
    assert_eq!(body.code, ErrorCode::StaleRevision);
    assert_eq!(body.exit_code, 1);
    assert_eq!(body.execution, Execution::NotExecuted);
    // The message names the entity and both revisions.
    for part in ["task", "tsk_1", "expected revision 1", "stored revision 2"] {
        assert!(body.message.contains(part), "{part}: {:?}", body.message);
    }
    // Nothing changed.
    let got = get_versioned(&*storage, me, EntityKind::Task, "tsk_1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (got.revision.get(), got.entity["title"].clone()),
        (2, Value::from("second"))
    );
}

#[tokio::test]
async fn the_right_expected_revision_applies() {
    let storage = Counting::new();
    let me = owner("me", "p");
    create_task(&*storage, &me, "tsk_1").await;
    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            update_entity(unit, retitled("tsk_1", "x"), rev(1)).map(|_| ())
        })
        .await
        .unwrap();
    assert_eq!(revision_of(&*storage, &me, "tsk_1").await, Some(2));
}

#[tokio::test]
async fn a_change_without_one_applies() {
    // As in 1.0: last writer wins, with no revision named. Two changes made from
    // the same stale view both apply when neither names a revision.
    let storage = Counting::new();
    let me = owner("me", "p");
    create_task(&*storage, &me, "tsk_1").await;
    for title in ["a", "b"] {
        storage
            .transaction(me.clone(), Lane::Entities, move |unit| {
                update_entity(unit, retitled("tsk_1", title), None).map(|_| ())
            })
            .await
            .unwrap();
    }
    let got = get_versioned(&*storage, me, EntityKind::Task, "tsk_1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (got.revision.get(), got.entity["title"].clone()),
        (3, Value::from("b"))
    );
}

#[tokio::test]
async fn a_missing_entity_is_stale_for_an_expected_revision_and_unnamed_for_none() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let error = storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            update_entity(unit, retitled("ghost", "x"), rev(1)).map(|_| ())
        })
        .await
        .unwrap_err();
    let body = store_error(&error);
    assert_eq!(body.code, ErrorCode::StaleRevision);
    assert!(body.message.contains("none"), "{:?}", body.message);

    let error = storage
        .transaction(me, Lane::Entities, |unit| {
            update_entity(unit, retitled("ghost", "x"), None).map(|_| ())
        })
        .await
        .unwrap_err();
    let body = store_error(&error);
    assert_eq!(
        body.execution,
        Execution::Unknown,
        "an error the port does not name"
    );
    assert_eq!(body.message.as_str(), "storage operation failed");
}

// -- R48: a task persisted and then deleted, across a SQLite reopen ------------

mod sqlite_deleted_task {
    use super::*;
    use std::sync::Arc;

    use orch_core::store::{Caller, Revision as StoredRevision};
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    fn data(root: &tempfile::TempDir) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        )
    }

    /// Close the storage and open the same data directory again.
    async fn reopened(storage: SqliteStorage, data: &Arc<DataDir>) -> SqliteStorage {
        storage.close().await.unwrap();
        SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap()
    }

    /// `tsk_1` is created, retitled once (revision 2), and deleted at that revision.
    /// The task is absent before and after reopening. Returns the reopened storage.
    async fn deleted_then_reopened(data: &Arc<DataDir>, me: &Caller) -> SqliteStorage {
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        create_task(&storage, me, "tsk_1").await;
        storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                update_entity(unit, retitled("tsk_1", "kept"), rev(1)).map(|_| ())
            })
            .await
            .unwrap();
        assert_eq!(revision_of(&storage, me, "tsk_1").await, Some(2));
        storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                unit.delete(EntityKind::Task, "tsk_1", StoredRevision::ONE.next()?)
            })
            .await
            .unwrap();
        assert_eq!(revision_of(&storage, me, "tsk_1").await, None);
        let storage = reopened(storage, data).await;
        assert_eq!(revision_of(&storage, me, "tsk_1").await, None);
        storage
    }

    #[tokio::test]
    async fn an_expected_revision_is_stale_with_no_current_one() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let storage = deleted_then_reopened(&data, &me).await;
        let error = storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                update_entity(unit, retitled("tsk_1", "x"), rev(2)).map(|_| ())
            })
            .await
            .unwrap_err();
        assert!(
            matches!(
                &error,
                StoreError::StaleRevision {
                    kind: EntityKind::Task,
                    expected,
                    actual: None,
                    ..
                } if expected.get() == 2
            ),
            "{error:?}"
        );
        let body = store_error(&error);
        assert_eq!(
            (body.code, body.execution, body.message.as_str()),
            (
                ErrorCode::StaleRevision,
                Execution::NotExecuted,
                "stale revision for task tsk_1: expected revision 2, stored revision none (it does not exist)"
            )
        );
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn no_expected_revision_is_an_unnamed_storage_failure() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let storage = deleted_then_reopened(&data, &me).await;
        let error = storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                update_entity(unit, retitled("tsk_1", "x"), None).map(|_| ())
            })
            .await
            .unwrap_err();
        let body = store_error(&error);
        assert_eq!(
            (body.code, body.execution, body.message.as_str()),
            (
                ErrorCode::General,
                Execution::Unknown,
                "storage operation failed"
            ),
            "an error the port does not name"
        );
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn neither_refused_change_brings_the_row_back() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let storage = deleted_then_reopened(&data, &me).await;
        for expected in [rev(2), None] {
            storage
                .transaction(me.clone(), Lane::Entities, move |unit| {
                    update_entity(unit, retitled("tsk_1", "x"), expected).map(|_| ())
                })
                .await
                .unwrap_err();
            assert_eq!(revision_of(&storage, &me, "tsk_1").await, None);
        }
        // Check that neither refusal made the task visible after another reopen.
        let storage = reopened(storage, &data).await;
        assert_eq!(revision_of(&storage, &me, "tsk_1").await, None);
        assert_eq!(task_ids(&storage, &me).await, Vec::<String>::new());
        storage.close().await.unwrap();
    }
}

// -- R48: a stale expected revision on SQLite, direct and unkeyed, across a reopen --

mod sqlite_direct_stale_revision {
    use super::*;
    use std::sync::Arc;

    use orch_core::store::Caller;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    fn data(root: &tempfile::TempDir) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        )
    }

    /// Close the storage and open the same data directory again.
    async fn reopened(storage: SqliteStorage, data: &Arc<DataDir>) -> SqliteStorage {
        storage.close().await.unwrap();
        SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap()
    }

    /// The stored revision and title, as a read returns them.
    async fn stored(storage: &SqliteStorage, me: &Caller) -> (u64, Value) {
        let got = get_versioned(storage, me.clone(), EntityKind::Task, "tsk_1")
            .await
            .unwrap()
            .unwrap();
        (got.revision.get(), got.entity["title"].clone())
    }

    /// The mirror of `stale_expected_revision_is_refused` on SQLite: the task is
    /// moved to revision 2 by a change naming none, the storage is reopened, and
    /// only then is a change naming revision 1 sent straight to the unit of work
    /// (no request key, so no replay can answer it).
    #[tokio::test]
    async fn a_stale_expected_revision_is_refused_on_a_reopened_sqlite_storage() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        create_task(&storage, &me, "tsk_1").await;
        storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                update_entity(unit, retitled("tsk_1", "second"), None).map(|_| ())
            })
            .await
            .unwrap();
        assert_eq!(stored(&storage, &me).await, (2, Value::from("second")));
        let storage = reopened(storage, &data).await;
        assert_eq!(stored(&storage, &me).await, (2, Value::from("second")));

        let error = storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                update_entity(unit, retitled("tsk_1", "lost"), rev(1)).map(|_| ())
            })
            .await
            .unwrap_err();
        match &error {
            StoreError::StaleRevision {
                kind,
                id,
                expected,
                actual,
            } => {
                assert_eq!((*kind, id.as_str()), (EntityKind::Task, "tsk_1"));
                assert_eq!(expected.get(), 1);
                assert_eq!(actual.map(|stored| stored.get()), Some(2));
            }
            other => panic!("expected a stale revision, got {other:?}"),
        }
        let body = store_error(&error);
        assert_eq!(body.code, ErrorCode::StaleRevision);
        assert_eq!(body.exit_code, 1);
        assert_eq!(body.execution, Execution::NotExecuted);
        assert_eq!(
            body.message.as_str(),
            "stale revision for task tsk_1: expected revision 1, stored revision 2"
        );

        // The title and revision are unchanged, including after another reopen.
        assert_eq!(stored(&storage, &me).await, (2, Value::from("second")));
        let storage = reopened(storage, &data).await;
        assert_eq!(stored(&storage, &me).await, (2, Value::from("second")));

        // After reopening, the new writer accepts the current revision.
        storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                update_entity(unit, retitled("tsk_1", "third"), rev(2)).map(|_| ())
            })
            .await
            .unwrap();
        assert_eq!(stored(&storage, &me).await, (3, Value::from("third")));
        storage.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_replay_never_fails_with_stale_revision() {
    let storage = Counting::new();
    let me = owner("me", "p");
    create_task(&*storage, &me, "tsk_1").await;
    let request = keyed(
        KEY,
        r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":1}}"#,
    );
    let change = |title: &'static str| {
        move |unit: &mut dyn UnitOfWork| {
            update_entity(unit, retitled("tsk_1", title), Revision::new(1))?;
            Ok(r#"{"ok":true}"#.to_owned())
        }
    };
    let first = execute_change(&*storage, me.clone(), allow, &request, T0, change("first"))
        .await
        .unwrap();
    assert_eq!(first, Executed::Applied(r#"{"ok":true}"#.into()));
    assert_eq!(revision_of(&*storage, &me, "tsk_1").await, Some(2));

    // Another writer moves it on, so revision 1 is now long stale.
    storage
        .transaction(me.clone(), Lane::Entities, |unit| {
            update_entity(unit, retitled("tsk_1", "other"), None).map(|_| ())
        })
        .await
        .unwrap();
    assert_eq!(revision_of(&*storage, &me, "tsk_1").await, Some(3));

    // The repeat of the first request is its first outcome, not a stale revision.
    let again = execute_change(
        &*storage,
        me.clone(),
        allow,
        &request,
        T0 + 1,
        change("second"),
    )
    .await
    .unwrap();
    assert_eq!(again, Executed::Replayed(Some(r#"{"ok":true}"#.into())));
    // A *new* key with the same stale revision is refused.
    let fresh = keyed(
        OTHER_KEY,
        r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":1}}"#,
    );
    let error = execute_change(
        &*storage,
        me.clone(),
        allow,
        &fresh,
        T0 + 2,
        change("third"),
    )
    .await
    .unwrap_err();
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::StaleRevision, Execution::NotExecuted)
    );
    assert_eq!(revision_of(&*storage, &me, "tsk_1").await, Some(3));
}

// -- attention.ack (R48; train 11 timing checkpoint) ------------------------

fn facts() -> AttentionFacts {
    AttentionFacts::DispatchOffWithWork {
        waiting_tasks: 1,
        oldest_waiting_at: 500,
    }
}

#[tokio::test]
async fn attention_ack_with_a_stale_revision_is_refused_and_not_retried() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let id = storage
        .transaction(me.clone(), Lane::Maintenance, |unit| {
            Ok(unit.open_attention(&facts(), 1_000)?.id)
        })
        .await
        .unwrap();
    // Revision 1 acks (to revision 2); naming revision 1 again is stale.
    let acked = storage
        .transaction(me.clone(), Lane::Entities, move |unit| {
            ack_attention(unit, id, rev(1), 2_000)
        })
        .await
        .unwrap();
    assert_eq!(acked.revision.get(), 2);
    let attempts = std::sync::atomic::AtomicUsize::new(0);
    let attempts = std::sync::Arc::new(attempts);
    let counted = std::sync::Arc::clone(&attempts);
    let error = storage
        .transaction(me.clone(), Lane::Entities, move |unit| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ack_attention(unit, id, rev(1), 3_000)
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, StoreError::StaleAttentionRevision { .. }),
        "{error:?}"
    );
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "no retry"
    );
    let body = store_error(&error);
    assert_eq!(
        (body.code, body.execution),
        (ErrorCode::StaleRevision, Execution::NotExecuted)
    );
    assert!(
        body.message.contains("attention") && body.message.contains("expected revision 1"),
        "{:?}",
        body.message
    );
}

#[tokio::test]
async fn attention_ack_without_a_revision_uses_the_current_one_inside_the_unit() {
    let storage = Counting::new();
    let me = owner("me", "p");
    let id = storage
        .transaction(me.clone(), Lane::Maintenance, |unit| {
            Ok(unit.open_attention(&facts(), 1_000)?.id)
        })
        .await
        .unwrap();
    let acked = storage
        .transaction(me.clone(), Lane::Entities, move |unit| {
            ack_attention(unit, id, None, 2_000)
        })
        .await
        .unwrap();
    assert_eq!(acked.revision.get(), 2);
    // A repeat with none is the port's no-op at the current revision: first ack wins.
    let again = storage
        .transaction(me.clone(), Lane::Entities, move |unit| {
            ack_attention(unit, id, None, 3_000)
        })
        .await
        .unwrap();
    assert_eq!(again.acknowledgement, acked.acknowledgement);
    assert_eq!(again.revision.get(), 2);
    // A missing row is a refusal that names it.
    let error = storage
        .transaction(me, Lane::Entities, |unit| {
            ack_attention(unit, 999, None, 4_000)
        })
        .await
        .unwrap_err();
    assert_eq!(store_error(&error).code, ErrorCode::InvalidArguments);
}

#[tokio::test]
async fn sqlite_stale_attention_ack_is_refused_once_and_preserves_the_reopened_row() {
    use orch_core::store::attention::Acknowledgement;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    let root = tempfile::tempdir().unwrap();
    let data = Arc::new(
        DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap(),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let first_owner = owner("first", "p");
    let other_owner = owner("other", "p");
    let opened = storage
        .transaction(first_owner.clone(), Lane::Maintenance, |unit| {
            unit.open_attention(&facts(), 1_000)
        })
        .await
        .unwrap();
    let id = opened.id;
    assert_eq!(opened.revision.get(), 1);
    assert_eq!(opened.acknowledgement, None);

    let acked = storage
        .transaction(first_owner, Lane::Entities, move |unit| {
            ack_attention(unit, id, rev(1), 2_000)
        })
        .await
        .unwrap();
    assert_eq!(acked.revision.get(), 2);
    assert_eq!(
        acked.acknowledgement,
        Some(Acknowledgement {
            identity: "first".into(),
            at: 2_000,
        })
    );

    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    let error = storage
        .transaction(other_owner.clone(), Lane::Entities, move |unit| {
            counted.fetch_add(1, Ordering::SeqCst);
            ack_attention(unit, id, rev(1), 3_000)
        })
        .await
        .expect_err("the old revision must be refused");
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "no retry");
    assert!(matches!(
        error,
        StoreError::StaleAttentionRevision {
            id: stale_id,
            expected,
            actual: Some(actual),
        } if stale_id == id && expected == opened.revision && actual == acked.revision
    ));
    let body = store_error(&error);
    assert_eq!(
        (body.code, body.execution),
        (ErrorCode::StaleRevision, Execution::NotExecuted)
    );

    storage.close().await.unwrap();
    let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let persisted = reopened
        .read(other_owner.clone())
        .await
        .unwrap()
        .read_attention(id)
        .await
        .unwrap();
    assert_eq!(persisted.as_ref(), Some(&acked));

    // A current-revision request against the same row is accepted as a no-op.
    let repeated = reopened
        .transaction(other_owner, Lane::Entities, move |unit| {
            ack_attention(unit, id, rev(2), 3_000)
        })
        .await
        .unwrap();
    assert_eq!(repeated, acked);
    reopened.close().await.unwrap();
}

// -- R51: how the port's errors are worded ----------------------------------

fn backend(text: &str) -> StoreError {
    StoreError::Backend(orch_core::Error::other(text))
}

#[test]
fn the_four_codes_come_from_the_ports_fixed_tokens() {
    for (text, code) in [
        ("storage_unavailable", ErrorCode::StorageUnavailable),
        (
            "storage_unavailable: reader connection: operation SQLITE_CORRUPT; rollback SQLITE_NOTADB",
            ErrorCode::StorageUnavailable,
        ),
        ("snapshot_expired", ErrorCode::SnapshotExpired),
        ("quota_exceeded", ErrorCode::QuotaExceeded),
        (
            "quota_exceeded: free disk is under the floor",
            ErrorCode::QuotaExceeded,
        ),
        ("overloaded", ErrorCode::Overloaded),
    ] {
        let body = store_error(&backend(text));
        assert_eq!(body.code, code, "{text}");
        assert_eq!(body.execution, Execution::Unknown, "{text}");
        assert_eq!(
            body.exit_code,
            if code == ErrorCode::Overloaded {
                exit::NO_DAEMON
            } else {
                1
            },
            "{text}"
        );
    }
    assert!(
        store_error(&backend("storage_unavailable: x"))
            .hint
            .is_some(),
        "a restart is needed"
    );
}

#[test]
fn storage_diagnostics_never_forward_backend_or_validation_details() {
    let secret = "/private/db/fixture-key-01\n\x1b[31m";
    for error in [
        backend(secret),
        backend(&format!("storage_unavailable: {secret}")),
        StoreError::InvalidRequestKey(secret.into()),
        StoreError::Backend(orch_core::Error::invalid_arguments(secret)),
        StoreError::Backend(orch_core::Error::io(
            "storage_unavailable",
            secret,
            std::io::Error::other("private fixture"),
        )),
    ] {
        let response = serde_json::to_string(&store_error(&error)).unwrap();
        assert!(!response.contains("/private/db"), "{response}");
    }
    let io_with_token_like_context = orch_core::Error::io(
        "storage_unavailable",
        secret,
        std::io::Error::other("private fixture"),
    );
    assert_eq!(
        store_error(&StoreError::Backend(io_with_token_like_context)).code,
        ErrorCode::General
    );
}

#[test]
fn stale_revision_escapes_and_bounds_the_entity_but_keeps_both_revisions() {
    let body = store_error(&StoreError::StaleRevision {
        kind: EntityKind::Task,
        id: format!("tsk_{}-unreported-tail", "\x1b".repeat(200)),
        expected: orch_core::store::Revision::ONE,
        actual: Some(orch_core::store::Revision::ONE.next().unwrap()),
    });
    let message = body.message.as_str();
    assert!(message.starts_with(r"stale revision for task tsk_\u{1b}"));
    assert!(!message.chars().any(char::is_control));
    assert!(!message.contains("unreported-tail"));
    assert!(message.ends_with("expected revision 1, stored revision 2"));
}

#[test]
fn a_token_is_a_whole_word_at_the_start_of_the_message() {
    for token in [
        "storage_unavailable",
        "snapshot_expired",
        "quota_exceeded",
        "overloaded",
    ] {
        let expected = store_error(&backend(token));
        for text in [format!("{token} private"), format!("{token}: private")] {
            assert_eq!(store_error(&backend(&text)), expected, "{text:?}");
        }
        for text in [
            format!("the {token}"),
            format!("{token}_extra"),
            format!("{token}\tprivate"),
            format!(" {token}"),
            token.to_uppercase(),
        ] {
            let body = store_error(&backend(&text));
            assert_eq!(body.code, ErrorCode::General, "{text:?}");
            assert_eq!(body.execution, Execution::Unknown, "{text:?}");
            assert!(body.hint.is_none(), "{text:?}");
        }
    }
}

#[test]
fn the_other_port_errors_keep_their_meaning() {
    use orch_core::store::Revision as R;
    let cases: Vec<(StoreError, ErrorCode)> = vec![
        (
            StoreError::AlreadyExists {
                kind: EntityKind::Task,
                id: "t".into(),
            },
            ErrorCode::Conflict,
        ),
        (
            StoreError::IdAlias {
                existing: "a".into(),
                requested: "A".into(),
            },
            ErrorCode::Conflict,
        ),
        (StoreError::StaleEpoch, ErrorCode::Conflict),
        (
            StoreError::InvalidPage("p".into()),
            ErrorCode::InvalidArguments,
        ),
        (
            StoreError::InvalidRequestKey("k".into()),
            ErrorCode::InvalidArguments,
        ),
        (StoreError::Unrepresentable, ErrorCode::InvalidArguments),
        (StoreError::CounterExhausted, ErrorCode::General),
        (
            StoreError::StaleRevision {
                kind: EntityKind::Goal,
                id: "g".into(),
                expected: R::ONE,
                actual: Some(R::ONE.next().unwrap()),
            },
            ErrorCode::StaleRevision,
        ),
    ];
    for (error, code) in cases {
        let body = store_error(&error);
        assert_eq!(body.code, code, "{error:?}");
        assert_eq!(body.execution, Execution::NotExecuted, "{error:?}");
    }
    // A domain error keeps its own code and exit.
    let domain = StoreError::Backend(orch_core::Error::Domain(
        orch_domain::DomainError::LockConflict(Some(5)),
    ));
    assert_eq!(store_error(&domain).exit_code, 4);
}

#[tokio::test]
async fn a_versioned_record_is_the_row_and_its_revision() {
    let storage = Counting::new();
    let me = owner("me", "p");
    create_task(&*storage, &me, "tsk_1").await;
    let snapshot = storage.read(me.clone()).await.unwrap();
    let record = snapshot
        .get(EntityKind::Task, "tsk_1")
        .await
        .unwrap()
        .unwrap();
    let v = versioned(&record, &me.principal).unwrap();
    assert_eq!(v.revision.get(), record.revision.get());
    assert_eq!(v.entity["id"], "tsk_1");
}

// -- R45, R48: stale and replay ordering across a SQLite reopen --------------

mod sqlite {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use orch_core::store::Caller;
    use orch_daemon::ops::protocol3::execute_change;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{SqliteStorage, StorageOptions},
    };

    /// The request a client names revision 1 in, whatever it has become since.
    const ASSIGN_AT_1: &str =
        r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":1}}"#;
    const ASSIGN_AT_3: &str =
        r#"{"op":"task.assign","args":{"id":"tsk_1","agent_id":"agt_1","expected_revision":3}}"#;

    fn data(root: &tempfile::TempDir) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        )
    }

    /// Close the storage and open the same data directory again.
    async fn reopened(storage: SqliteStorage, data: &Arc<DataDir>) -> SqliteStorage {
        storage.close().await.unwrap();
        SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap()
    }

    /// Synthetic retitle callback with an explicitly supplied expected revision.
    fn retitling(
        runs: &Arc<AtomicUsize>,
        title: &'static str,
        expected: u64,
    ) -> impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<String> + Send + 'static {
        let runs = Arc::clone(runs);
        move |unit| {
            runs.fetch_add(1, Ordering::SeqCst);
            update_entity(unit, retitled("tsk_1", title), rev(expected))?;
            Ok(r#"{"ok":true}"#.to_owned())
        }
    }

    /// The stored revision and title, as a read returns them.
    async fn stored(storage: &SqliteStorage, me: &Caller) -> (u64, Value) {
        let got = get_versioned(storage, me.clone(), EntityKind::Task, "tsk_1")
            .await
            .unwrap()
            .unwrap();
        (got.revision.get(), got.entity["title"].clone())
    }

    /// A task at revision 3 whose revision-1 change was committed under `KEY`:
    /// the key's change took it to 2, another writer to 3. Returns the storage
    /// reopened over the committed state, with the key's change run once.
    async fn committed_then_moved_on(
        data: &Arc<DataDir>,
        me: &Caller,
        runs: &Arc<AtomicUsize>,
    ) -> SqliteStorage {
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        create_task(&storage, me, "tsk_1").await;
        let first = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(KEY, ASSIGN_AT_1),
            T0,
            retitling(runs, "first", 1),
        )
        .await
        .unwrap();
        assert_eq!(first, Executed::Applied(r#"{"ok":true}"#.into()));
        assert_eq!(stored(&storage, me).await, (2, Value::from("first")));
        storage
            .transaction(me.clone(), Lane::Entities, |unit| {
                update_entity(unit, retitled("tsk_1", "other"), None).map(|_| ())
            })
            .await
            .unwrap();
        assert_eq!(stored(&storage, me).await, (3, Value::from("other")));
        reopened(storage, data).await
    }

    #[tokio::test]
    async fn a_replay_after_reopen_is_not_stale_and_a_fresh_stale_key_changes_nothing() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let runs = Arc::new(AtomicUsize::new(0));
        let storage = committed_then_moved_on(&data, &me, &runs).await;
        // The reopened row is what was committed: revision 1 is long stale.
        assert_eq!(stored(&storage, &me).await, (3, Value::from("other")));

        // The retry of the first request is its first outcome, not stale_revision.
        let again = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(KEY, ASSIGN_AT_1),
            T0 + 1,
            retitling(&runs, "second", 1),
        )
        .await
        .unwrap();
        assert_eq!(again, Executed::Replayed(Some(r#"{"ok":true}"#.into())));
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the replay ran no change");
        assert_eq!(stored(&storage, &me).await, (3, Value::from("other")));

        // A new key with the same stale revision is refused. The title and
        // revision are unchanged.
        let error = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(OTHER_KEY, ASSIGN_AT_1),
            T0 + 2,
            retitling(&runs, "third", 1),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::StaleRevision, Execution::NotExecuted)
        );
        assert_eq!(
            runs.load(Ordering::SeqCst),
            2,
            "the refused change was tried"
        );
        assert_eq!(stored(&storage, &me).await, (3, Value::from("other")));

        // After a second reopen the stale retry enters the callback again and
        // the original key still replays.
        let storage = reopened(storage, &data).await;
        let error = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(OTHER_KEY, ASSIGN_AT_1),
            T0 + 3,
            retitling(&runs, "fourth", 1),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::StaleRevision, Execution::NotExecuted)
        );
        let again = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(KEY, ASSIGN_AT_1),
            T0 + 4,
            retitling(&runs, "fifth", 1),
        )
        .await
        .unwrap();
        assert_eq!(again, Executed::Replayed(Some(r#"{"ok":true}"#.into())));
        assert_eq!(runs.load(Ordering::SeqCst), 3, "only the fresh key ran");
        assert_eq!(stored(&storage, &me).await, (3, Value::from("other")));
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reopened_key_with_another_revision_is_a_conflict_and_the_current_one_applies() {
        let root = tempfile::tempdir().unwrap();
        let data = data(&root);
        let me = owner("me", "p");
        let runs = Arc::new(AtomicUsize::new(0));
        let storage = committed_then_moved_on(&data, &me, &runs).await;

        // The same key naming the current revision is another request, so a
        // conflict: neither a replay nor an application, though it is not stale.
        let error = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(KEY, ASSIGN_AT_3),
            T0 + 1,
            retitling(&runs, "fourth", 3),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (error.code, error.execution),
            (ErrorCode::Conflict, Execution::NotExecuted)
        );
        assert_eq!(runs.load(Ordering::SeqCst), 1);
        assert_eq!(stored(&storage, &me).await, (3, Value::from("other")));

        // The same current-revision frame applies with a fresh key.
        let applied = execute_change(
            &storage,
            me.clone(),
            allow,
            &keyed(OTHER_KEY, ASSIGN_AT_3),
            T0 + 2,
            retitling(&runs, "fourth", 3),
        )
        .await
        .unwrap();
        assert_eq!(applied, Executed::Applied(r#"{"ok":true}"#.into()));
        assert_eq!(stored(&storage, &me).await, (4, Value::from("fourth")));
        storage.close().await.unwrap();
    }
}
