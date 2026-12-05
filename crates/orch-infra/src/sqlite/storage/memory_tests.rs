use super::*;
use crate::import::memory::{Budget, Mechanism};
use orch_core::store::{Lane, Principal, StorageExt};

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn team(id: &str) -> Entity {
    Entity::Team(Box::new(serde_json::from_value(serde_json::json!({"id":id,"name":id,"status":"active","members":[],"task_pool":[],"lead_agent_id":"a","created_at":"opaque","updated_at":"opaque","config":{"auto_claim":false}})).unwrap()))
}
#[tokio::test]
async fn memory_refusal_rolls_back_caught_error_and_preserves_durable_prefix() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let budget = Budget::new(Default::default());
    let memory = SqliteMemory::new(budget.clone()).unwrap();
    let storage =
        SqliteStorage::open_with_memory(data.clone(), StorageOptions::default(), memory).unwrap();
    storage
        .transaction(owner(), Lane::Entities, |u| u.create(team("kept")))
        .await
        .unwrap();
    let captured = budget.clone();
    let result = storage
        .transaction(owner(), Lane::Entities, move |u| {
            u.create(team("partial"))?;
            // Even a producer that catches its own refusal cannot publish a partial
            // transaction. This is a real shared-ledger failure, not a SQL mock.
            assert!(captured.reserve(Mechanism::Orch, u64::MAX).is_err());
            Ok(())
        })
        .await;
    assert!(result.is_err());
    assert_eq!(budget.failure().unwrap().mechanism, Mechanism::Orch);
    storage.close().await.unwrap();
    let read = rusqlite::Connection::open(data.database_path()).unwrap();
    assert_eq!(
        read.query_row("SELECT count(*) FROM teams", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn low_budget_preopen_refuses_without_creating_database() {
    let (_temp, data) = crate::sqlite::test_data();
    let budget = Budget::new(Default::default());
    let memory = SqliteMemory::new(budget.clone()).unwrap();
    let _held = budget
        .reserve(Mechanism::Fixed, budget.remaining().unwrap())
        .unwrap();
    assert!(!data.database_path().exists());
    assert!(matches!(
        super::super::open_connection_with_memory(
            &data,
            ConnectionRole::Writer,
            Synchronous::Normal,
            &memory
        ),
        Err(SqliteError::Memory(_))
    ));
    assert!(!data.database_path().exists());
}

#[tokio::test]
async fn selected_catalogues_refuse_another_ledger_before_any_import_write() {
    use crate::import::{
        AdmittedAttachmentInventory, AdmittedEventInventory, AdmittedImportInventory,
    };
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let budget = Budget::new(Default::default());
    let memory = SqliteMemory::new(budget.clone()).unwrap();
    let storage =
        SqliteStorage::open_with_memory(data.clone(), StorageOptions::default(), memory).unwrap();
    let foreign = Budget::new(Default::default());
    let entities = AdmittedImportInventory::build_projected(
        &foreign,
        std::iter::empty::<((store::EntityKind, &str), (&str, Option<u64>))>(),
    )
    .unwrap();
    let events =
        AdmittedEventInventory::build_projected(&foreign, std::iter::empty::<(&str, &str)>())
            .unwrap();
    let attachments = AdmittedAttachmentInventory::build_projected(
        &foreign,
        std::iter::empty::<((&str, &str), &str)>(),
    )
    .unwrap();
    let source = "/synthetic/source".to_owned();
    assert!(
        storage
            .check_import_source_with_inventory(owner(), source.clone(), entities)
            .await
            .is_err()
    );
    assert!(
        storage
            .check_import_events_with_inventory(owner(), source.clone(), events)
            .await
            .is_err()
    );
    assert!(
        storage
            .check_import_attachments_with_inventory(owner(), source.clone(), attachments)
            .await
            .is_err()
    );
    assert!(budget.failure().is_none());
    // A correctly shared empty catalogue validates without creating a manifest.
    let entities = AdmittedImportInventory::build_projected(
        &budget,
        std::iter::empty::<((store::EntityKind, &str), (&str, Option<u64>))>(),
    )
    .unwrap();
    assert!(
        storage
            .check_import_source_with_inventory(owner(), source, entities)
            .await
            .is_ok()
    );
    storage.close().await.unwrap();
    let read = rusqlite::Connection::open(data.database_path()).unwrap();
    assert_eq!(
        read.query_row("SELECT count(*) FROM import_manifest", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}
