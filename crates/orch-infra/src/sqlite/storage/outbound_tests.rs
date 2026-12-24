use super::*;
use orch_core::store::{StorageExt, outbound::OutboundIdentityMatch};
use orch_domain::{Message, MessageChannel, MessageStatus};
fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: store::Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn message() -> Message {
    Message {
        id: "outbound".into(),
        channel: MessageChannel::Direct,
        from_agent_id: "sender".into(),
        to_agent_id: Some("recipient@worker".into()),
        subject: "hello".into(),
        body: "original".into(),
        created_at: "opaque".into(),
        expires_at: Some("expiry".into()),
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    }
}
#[tokio::test]
async fn outbound_identity_rejection_retry_is_inert_and_conflicts_refuse() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let first = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    let rejected = storage
        .transaction(caller(), store::Lane::Entities, move |u| {
            let mut m = message();
            m.status = MessageStatus::Delivered;
            m.subject = "[rejected] hello".into();
            m.body = "[rejected by worker: reason]\n\noriginal".into();
            m.delivered_at = Some("delivered".into());
            u.update(Entity::Message(Box::new(m)), first.revision)
        })
        .await
        .unwrap();
    let retry = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    assert_eq!(retry, rejected);
    // A different original can literally equal the decorated display. It must
    // conflict with the durable original, regardless of Delivered metadata.
    let Entity::Message(display) = rejected.entity.clone() else {
        panic!("message");
    };
    assert!(matches!(
        storage
            .transaction(caller(), store::Lane::Entities, |u| u
                .enqueue_outbound(*display))
            .await,
        Err(StoreError::Unrepresentable)
    ));

    let mut conflict = message();
    conflict.body = "different".into();
    assert!(
        storage
            .transaction(caller(), store::Lane::Entities, |u| u
                .enqueue_outbound(conflict))
            .await
            .is_err()
    );
    let snap = storage.read(caller()).await.unwrap();
    assert_eq!(
        snap.outbound_identity(&message()).await.unwrap(),
        OutboundIdentityMatch::Match
    );
    assert_eq!(
        snap.get(EntityKind::Message, "outbound")
            .await
            .unwrap()
            .unwrap(),
        rejected
    );
    drop(snap);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_every_logical_field_conflicts_but_metadata_does_not_renew() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let first = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    let mut variants = Vec::new();
    let mut m = message();
    m.channel = MessageChannel::Lead;
    variants.push(m);
    let mut m = message();
    m.from_agent_id.push('x');
    variants.push(m);
    let mut m = message();
    m.to_agent_id = None;
    variants.push(m);
    let mut m = message();
    m.subject.push('x');
    variants.push(m);
    let mut m = message();
    m.body.push('x');
    variants.push(m);
    let mut m = message();
    m.team_id = Some(String::new());
    variants.push(m);
    let mut m = message();
    m.reply_to = Some(String::new());
    variants.push(m);
    for changed in variants {
        let expected = changed.clone();
        assert!(matches!(
            storage
                .transaction(caller(), store::Lane::Entities, |u| u
                    .enqueue_outbound(changed))
                .await,
            Err(StoreError::Unrepresentable)
        ));
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .outbound_identity(&expected)
                .await
                .unwrap(),
            OutboundIdentityMatch::Conflict
        );
    }
    let mut metadata = message();
    metadata.created_at = "other".into();
    metadata.expires_at = None;
    metadata.status = MessageStatus::Expired;
    let retry = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(metadata)
        })
        .await
        .unwrap();
    assert_eq!(retry, first);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_legacy_display_literal_and_original_both_refuse_unchanged() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let mut old = message();
    old.status = MessageStatus::Delivered;
    old.subject = "[rejected] hello".into();
    old.body = "[rejected by worker: reason]\n\noriginal".into();
    let display = old.clone();
    let before = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.create(Entity::Message(Box::new(old)))
        })
        .await
        .unwrap();
    for request in [message(), display] {
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .outbound_identity(&request)
                .await
                .unwrap(),
            OutboundIdentityMatch::LegacyAmbiguous
        );
        assert!(
            storage
                .transaction(caller(), store::Lane::Entities, |u| u
                    .enqueue_outbound(request))
                .await
                .is_err()
        );
    }
    let after = storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Message, "outbound")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before, after);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_persists_reopen_and_delete_reuse_starts_new_lifetime() {
    let (_root, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    let before = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
    drop(storage);
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let after = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    assert_eq!(before, after);
    storage
        .transaction(caller(), store::Lane::Entities, move |u| {
            u.delete(EntityKind::Message, "outbound", after.revision)
        })
        .await
        .unwrap();
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .outbound_identity(&message())
            .await
            .unwrap(),
        OutboundIdentityMatch::Missing
    );
    let mut different = message();
    different.body = "new lifetime".into();
    let next = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(different)
        })
        .await
        .unwrap();
    assert_eq!(next.revision, Revision::ONE);
    assert!(next.position > before.position);
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .outbound_identity(&message())
            .await
            .unwrap(),
        OutboundIdentityMatch::Conflict
    );
    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_callback_rollback_leaves_no_authority_or_message() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let result: store::Result<()> = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())?;
            Err(StoreError::Unrepresentable)
        })
        .await;
    assert!(result.is_err());
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .outbound_identity(&message())
            .await
            .unwrap(),
        OutboundIdentityMatch::Missing
    );
    let row = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    assert_eq!(row.position, 1);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_caught_insert_failure_rolls_back_message_refs_and_position() {
    let (_root, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
    // The writer's commit hook intentionally rejects fixture DDL outside its
    // admitted transaction. Install this synthetic fault on a separate handle.
    let inspect =
        super::super::open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    inspect.execute_batch("CREATE TRIGGER refuse_outbound BEFORE INSERT ON outbound_message_identity WHEN NEW.id='outbound' BEGIN SELECT RAISE(ABORT,'synthetic'); END;").unwrap();
    let row = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            let mut large = message();
            large.body = "🦀".repeat(20_000);
            assert!(u.enqueue_outbound(large).is_err());
            assert!(u.get(EntityKind::Message, "outbound")?.is_none());
            assert_eq!(
                u.outbound_identity(&message())?,
                OutboundIdentityMatch::Missing
            );
            let mut other = message();
            other.id = "other".into();
            u.enqueue_outbound(other)
        })
        .await
        .unwrap();
    assert_eq!(row.position, 1);
    for table in ["messages", "outbound_message_identity", "entity_details"] {
        assert_eq!(
            inspect
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
    assert_eq!(
        inspect
            .query_row("SELECT COUNT(*) FROM entity_blob_refs", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );

    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_owner_access_and_project_binding_are_explicit() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    let mut other_project = caller();
    other_project.project = "q".into();
    assert_eq!(
        storage
            .read(other_project.clone())
            .await
            .unwrap()
            .outbound_identity(&message())
            .await
            .unwrap(),
        OutboundIdentityMatch::Missing
    );
    storage
        .transaction(other_project, store::Lane::Entities, |u| {
            let mut m = message();
            m.body = "other project".into();
            u.enqueue_outbound(m)
        })
        .await
        .unwrap();
    for principal in [
        store::Principal::Worker {
            identity: "w".into(),
        },
        store::Principal::Task {
            identity: "t".into(),
            task: "t".into(),
            run: "r".into(),
            lineage: "l".into(),
            epoch: 1,
        },
    ] {
        let mut unauthorized = caller();
        unauthorized.principal = principal;
        assert!(
            storage
                .read(unauthorized.clone())
                .await
                .unwrap()
                .outbound_identity(&message())
                .await
                .is_err()
        );
        assert!(
            storage
                .transaction(unauthorized, store::Lane::Entities, |u| u
                    .enqueue_outbound(message()))
                .await
                .is_err()
        );
    }
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .outbound_identity(&message())
            .await
            .unwrap(),
        OutboundIdentityMatch::Match
    );
    storage.close().await.unwrap();
}

struct IdentityEvidence;
#[async_trait]
impl store::CommitEvidence for IdentityEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        match snapshot.outbound_identity(&message()).await? {
            OutboundIdentityMatch::Match => Ok(true),
            OutboundIdentityMatch::Missing => Ok(false),
            _ => Err(StoreError::Unrepresentable),
        }
    }
}
#[tokio::test]
async fn outbound_identity_real_unknown_commit_and_rollback_are_distinguished() {
    use crate::sqlite::test_support::{self, CommitFault};
    for (fault, committed) in [
        (CommitFault::CommittedUnknown, true),
        (CommitFault::RolledBackUnknown, false),
    ] {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let (storage, control) =
            test_support::open(data.clone(), StorageOptions::default()).unwrap();
        control.arm(fault).unwrap();
        let outcome = storage
            .write_daemon_owned(
                caller(),
                store::Lane::Entities,
                Box::new(|u| u.enqueue_outbound(message()).map(|_| ())),
                Arc::new(IdentityEvidence),
            )
            .await;
        assert_eq!(outcome.is_ok(), committed);
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .outbound_identity(&message())
                .await
                .unwrap(),
            if committed {
                OutboundIdentityMatch::Match
            } else {
                OutboundIdentityMatch::Missing
            }
        );
        storage.close().await.unwrap();
        drop(storage);
        let reopened = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        let row = reopened
            .transaction(caller(), store::Lane::Entities, |u| {
                u.enqueue_outbound(message())
            })
            .await
            .unwrap();
        assert_eq!(row.revision, Revision::ONE);
        assert_eq!(row.position, 1);
        reopened.close().await.unwrap();
    }
}

#[tokio::test]
async fn outbound_identity_large_text_and_key_keep_existing_blob_contract() {
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let mut m = message();
    m.id = "i".repeat(65_537);
    m.body = "🦀".repeat(20_000);
    m.subject = "\0".repeat(65_537);
    m.to_agent_id = Some("a".repeat(65_537));
    let original = m.clone();
    let first = storage
        .transaction(caller(), store::Lane::Entities, |u| u.enqueue_outbound(m))
        .await
        .unwrap();
    let snap = storage.read(caller()).await.unwrap();
    assert_eq!(
        snap.outbound_identity(&original).await.unwrap(),
        OutboundIdentityMatch::Match
    );
    assert_eq!(
        snap.get(EntityKind::Message, &original.id)
            .await
            .unwrap()
            .unwrap(),
        first
    );
    drop(snap);
    let retry = storage
        .transaction(caller(), store::Lane::Entities, move |u| {
            u.enqueue_outbound(original)
        })
        .await
        .unwrap();
    assert_eq!(first, retry);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_snapshot_and_concurrent_duplicates_keep_one_row() {
    let (_root, data) = crate::sqlite::test_data();
    let options = StorageOptions {
        // Give the concurrent writes bounded headroom on a loaded test host.
        write_admission: Some(Arc::new(|now, _| Some(now + Duration::from_secs(10)))),
        ..StorageOptions::default()
    };
    let storage = SqliteStorage::open(Arc::new(data), options).unwrap();
    let old = storage.read(caller()).await.unwrap();
    let a = storage.clone();
    let b = storage.clone();
    let (left, right) = tokio::join!(
        a.transaction(caller(), store::Lane::Entities, |u| u
            .enqueue_outbound(message())),
        b.transaction(caller(), store::Lane::Entities, |u| u
            .enqueue_outbound(message()))
    );
    let saved = left.unwrap();
    assert_eq!(saved, right.unwrap());
    assert_eq!(
        old.outbound_identity(&message()).await.unwrap(),
        OutboundIdentityMatch::Missing
    );
    drop(old);
    let fresh = storage.read(caller()).await.unwrap();
    assert_eq!(
        fresh.outbound_identity(&message()).await.unwrap(),
        OutboundIdentityMatch::Match
    );
    let messages = Filter::Messages {
        recipient: None,
        participant: None,
    };
    let page = fresh
        .list(&messages, &PageRequest::default())
        .await
        .unwrap();
    assert_eq!(page.items, vec![saved]);
    drop(fresh);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn outbound_identity_database_image_roundtrip_preserves_authority() {
    use crate::sqlite::test_support::OfflineDatabase;
    let (_root, data) = crate::sqlite::test_data();
    let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
    let before = storage
        .transaction(caller(), store::Lane::Entities, |u| {
            u.enqueue_outbound(message())
        })
        .await
        .unwrap();
    let offline = OfflineDatabase::close(storage).await.unwrap();
    let (offline, image, rows) = tokio::task::spawn_blocking(move || {
        let image = offline.backup().unwrap();
        let rows = offline.rows().unwrap();
        (offline, image, rows)
    })
    .await
    .unwrap();
    let (storage, _) = offline.reopen(StorageOptions::default()).unwrap();
    storage
        .transaction(caller(), store::Lane::Entities, move |u| {
            u.delete(EntityKind::Message, "outbound", before.revision)
        })
        .await
        .unwrap();
    let mut offline = OfflineDatabase::close(storage).await.unwrap();
    let offline = tokio::task::spawn_blocking(move || {
        offline.restore(image).unwrap();
        let after = offline.rows().unwrap();
        for table in [
            "messages",
            "entity_details",
            "entity_blob_refs",
            "outbound_message_identity",
        ] {
            assert_eq!(rows.tables()[table], after.tables()[table]);
        }
        offline
    })
    .await
    .unwrap();
    let (storage, _) = offline.reopen(StorageOptions::default()).unwrap();
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .outbound_identity(&message())
            .await
            .unwrap(),
        OutboundIdentityMatch::Match
    );
    storage.close().await.unwrap();
}

#[test]
fn outbound_identity_v9_upgrade_is_additive_no_backfill_and_ledger_failure_rolls_back() {
    use crate::sqlite::migrations::*;
    let (_root, data) = crate::sqlite::test_data();
    let mut conn =
        super::super::open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    let steps = [
        INITIAL_SCHEMA,
        ATTENTION_FACTS,
        TASK_FORMAT,
        AGENT_TEAM_RUN,
        CONTEXT_CONFIG_TEMPLATE_GOAL,
        MESSAGE_FORMAT,
        RETRY_OCCURRENCES,
        RESTART_SESSIONS,
        PEER_RESERVATIONS,
        OUTBOUND_IDENTITY,
    ];
    let plenty = || DiskSpace {
        available: u64::MAX,
        total: 1,
    };
    apply_migrations(&data, &mut conn, &steps[..9], plenty()).unwrap();
    conn.execute(
        "INSERT INTO projects VALUES('p','p','synthetic','active',0,1)",
        [],
    )
    .unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_identity_ledger BEFORE INSERT ON schema_migrations WHEN NEW.version=10 BEGIN SELECT RAISE(ABORT,'synthetic identity ledger failure'); END;").unwrap();
    assert!(apply_migrations(&data, &mut conn, &steps, plenty()).is_err());
    let state: (i64,i64,i64) = conn.query_row("SELECT (SELECT user_version FROM pragma_user_version), (SELECT count(*) FROM schema_migrations), (SELECT count(*) FROM sqlite_schema WHERE name='outbound_message_identity')", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert_eq!(state, (9, 9, 0));
    conn.execute_batch("DROP TRIGGER refuse_identity_ledger")
        .unwrap();
    apply_migrations(&data, &mut conn, &steps, plenty()).unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM projects", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row("SELECT count(*) FROM outbound_message_identity", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap(),
        0
    );
    assert!(matches!(
        apply_migrations(&data, &mut conn, &steps[..9], plenty()),
        Err(SqliteError::NewerSchema {
            database: 10,
            binary: 9
        })
    ));
}
