//! Exercise the engine reservation, rather than calling the allocator directly.
//! None of these tests enables the file-backed daemon's v2 dispatcher.
use super::*;

async fn claim_selected(storage: &dyn Storage) -> Lease {
    seed(storage).await;
    let ClaimResult::Reserved { lease, .. } = claim(storage, caller(), request()).await.unwrap()
    else {
        panic!("reservation refused")
    };
    lease
}

async fn assert_identity_bound(storage: &dyn Storage, lease: Option<&Lease>) {
    for task_field in [true, false] {
        let before = state(storage).await;
        assert_eq!(before.1, lease.into_iter().cloned().collect::<Vec<_>>());
        let record = before
            .0
            .iter()
            .find(|r| r.entity.id() == "run-selected")
            .unwrap();
        let Entity::Run(run) = &record.entity else {
            panic!("Run")
        };
        let mut changed = run.clone();
        if task_field {
            changed.task_id = "task-other".into();
        } else {
            changed.agent_id = "agent-other".into();
        }
        let revision = record.revision;
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                // Commit the caught refusal: an operation must preserve its state
                // even when the enclosing callback does not roll back.
                let error = u.update(Entity::Run(changed), revision).unwrap_err();
                assert!(matches!(error, StoreError::Unrepresentable));
                assert_eq!(error.to_string(), "input cannot be represented by storage");
                assert_eq!(format!("{error:?}"), "Unrepresentable");
                assert!(std::error::Error::source(&error).is_none());
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            state(storage).await,
            before,
            "refusal changed a row, revision or lease"
        );

        // A valid same-identity mutation with the current revision still works.
        let mut same = run.clone();
        same.prompt.push_str("verified prompt");
        let expected = Entity::Run(same.clone());
        let updated = storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.update(Entity::Run(same), revision)
            })
            .await
            .unwrap();
        assert_eq!(updated.entity, expected);
        assert_eq!(updated.revision, revision.next().unwrap());
        assert_eq!(updated.position, record.position);
        let after = state(storage).await;
        assert_eq!(after.1, before.1);
        for original in before.0.iter().filter(|r| r.entity.id() != "run-selected") {
            assert!(after.0.contains(original));
        }
        assert!(after.0.contains(&updated));
    }
}

async fn ordinary_control(storage: &dyn Storage) {
    let view = storage.read(caller()).await.unwrap();
    let Entity::Run(mut run) = view
        .get(EntityKind::Run, "run-selected")
        .await
        .unwrap()
        .unwrap()
        .entity
    else {
        panic!("Run")
    };
    drop(view);
    run.id = "run-other".into();
    let mut record = storage
        .transaction(caller(), Lane::Entities, move |u| {
            u.create(Entity::Run(run))
        })
        .await
        .unwrap();
    for task_field in [true, false] {
        let Entity::Run(mut changed) = record.entity.clone() else {
            panic!("Run")
        };
        if task_field {
            changed.task_id = "task-other".into();
        } else {
            changed.agent_id = "agent-other".into();
        }
        let expected = Entity::Run(changed);
        let value = expected.clone();
        let revision = record.revision;
        record = storage
            .transaction(caller(), Lane::Entities, move |u| u.update(value, revision))
            .await
            .unwrap();
        assert_eq!(record.entity, expected);
        assert_eq!(record.revision, revision.next().unwrap());
    }
}

async fn release_selected(storage: &dyn Storage, lease: &Lease) {
    let lease = lease.clone();
    storage
        .transaction(caller(), Lane::Claims, move |u| {
            u.release_lease(&lease.task, &lease.lineage, lease.epoch)
        })
        .await
        .unwrap();
}

async fn live_and_released(storage: &dyn Storage) {
    let lease = claim_selected(storage).await;
    assert_identity_bound(storage, Some(&lease)).await;
    ordinary_control(storage).await;
    release_selected(storage, &lease).await;
    assert_identity_bound(storage, None).await;
}

#[tokio::test]
async fn engine_claim_binds_identity_in_memory() {
    live_and_released(&FakeStorage::default()).await;
}

#[tokio::test]
async fn engine_claim_binds_identity_on_files() {
    let root = tempfile::tempdir().unwrap();
    live_and_released(&FileStorage::new(root.path())).await;
}

#[tokio::test]
async fn engine_claim_binds_identity_on_sqlite() {
    let f = super::sqlite::fixture();
    live_and_released(&f.storage).await;
    f.storage.close().await.unwrap();
}

async fn file_reopen(released: bool) {
    let root = tempfile::tempdir().unwrap();
    let storage = FileStorage::new(root.path());
    let lease = claim_selected(&storage).await;
    if released {
        release_selected(&storage, &lease).await;
    }
    let before = state(&storage).await;
    drop(storage);
    let storage = FileStorage::new(root.path());
    assert_eq!(state(&storage).await, before);
    assert_identity_bound(&storage, (!released).then_some(&lease)).await;
    ordinary_control(&storage).await;
}

async fn sqlite_reopen(released: bool) {
    let f = super::sqlite::fixture();
    let lease = claim_selected(&f.storage).await;
    if released {
        release_selected(&f.storage, &lease).await;
    }
    let before = state(&f.storage).await;
    f.storage.close().await.unwrap();
    drop(f.storage);
    let storage = orch_infra::sqlite::SqliteStorage::open(
        f.data,
        orch_infra::sqlite::StorageOptions::default(),
    )
    .unwrap();
    assert_eq!(state(&storage).await, before);
    assert_identity_bound(&storage, (!released).then_some(&lease)).await;
    ordinary_control(&storage).await;
    storage.close().await.unwrap();
}

#[tokio::test]
async fn engine_claim_live_identity_survives_file_reopen() {
    file_reopen(false).await;
}
#[tokio::test]
async fn engine_claim_released_identity_survives_file_reopen() {
    file_reopen(true).await;
}
#[tokio::test]
async fn engine_claim_live_identity_survives_sqlite_reopen() {
    sqlite_reopen(false).await;
}
#[tokio::test]
async fn engine_claim_released_identity_survives_sqlite_reopen() {
    sqlite_reopen(true).await;
}
