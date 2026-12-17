//! Revisions and typed storage errors at the dispatcher (spec R48, R51), inactive.

mod protocol3_support;

use orch_core::storage::ContextEntry;
use orch_core::store::attention::AttentionFacts;
use orch_core::store::{Entity, EntityKind, Lane, Storage, StorageExt, StoreError, UnitOfWork};
use orch_core::test_support::{make_agent, make_run};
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
    let snapshot = storage.read(me).await.unwrap();
    let record = snapshot
        .get(EntityKind::Task, "tsk_1")
        .await
        .unwrap()
        .unwrap();
    let v = versioned(&record).unwrap();
    assert_eq!(v.revision.get(), record.revision.get());
    assert_eq!(v.entity["id"], "tsk_1");
}
