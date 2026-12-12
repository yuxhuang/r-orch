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

#[tokio::test]
async fn a_commit_retry_is_admitted_again_and_a_late_log_refusal_keeps_the_durable_prefix() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let wal = data.database_path().with_file_name("orch.db-wal");
    let before = Arc::new(AtomicU64::new(u64::MAX));
    let (probe_wal, probe_before) = (wal.clone(), before.clone());
    let mut busy = true;
    let budget = Budget::new(Default::default());
    let memory = SqliteMemory::new(budget.clone()).unwrap();
    let options = StorageOptions {
        // The second transaction's first COMMIT is busy (and keeps its transaction);
        // meanwhile the log grows past what the allowance admits, so the retry's
        // own admission, not the one before BEGIN, must refuse.
        writer_commit_probe: Some(Box::new(move |tx| {
            let teams: i64 = tx
                .query_row("SELECT count(*) FROM teams", [], |r| r.get(0))
                .unwrap();
            if teams < 2 || !busy {
                return None;
            }
            busy = false;
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(&probe_wal)
                .unwrap();
            probe_before.store(file.metadata().unwrap().len(), Ordering::SeqCst);
            file.set_len(super::super::growth::ALLOWANCE + 1).unwrap();
            Some(Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(5),
                None,
            )))
        })),
        ..StorageOptions::default()
    };
    let storage = SqliteStorage::open_with_memory(data.clone(), options, memory).unwrap();
    storage
        .transaction(owner(), Lane::Entities, |u| u.create(team("kept")))
        .await
        .unwrap();
    let refused = storage
        .transaction(owner(), Lane::Entities, |u| u.create(team("partial")))
        .await;
    assert!(
        matches!(refused, Err(ref e) if e.to_string().to_ascii_lowercase().contains("overload")),
        "{refused:?}"
    );
    assert_ne!(
        before.load(Ordering::SeqCst),
        u64::MAX,
        "the busy commit ran"
    );
    // The log returns to its real length; nothing was left half applied.
    std::fs::OpenOptions::new()
        .write(true)
        .open(&wal)
        .unwrap()
        .set_len(before.load(Ordering::SeqCst))
        .unwrap();
    storage
        .transaction(owner(), Lane::Entities, |u| u.create(team("after")))
        .await
        .unwrap();
    storage.close().await.unwrap();
    let read = rusqlite::Connection::open(data.database_path()).unwrap();
    let ids: Vec<String> = read
        .prepare("SELECT id FROM teams ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    assert_eq!(ids, ["after", "kept"]);
}

/// The Task session and each admitted Task are charged to the storage owner's
/// ledger before any allocation, and the charge is released when the work ends.
#[tokio::test]
async fn task_session_and_envelope_are_charged_to_the_selected_ledger() {
    let (_temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let budget = Budget::new(Default::default());
    let memory = SqliteMemory::new(budget.clone()).unwrap();
    let storage =
        SqliteStorage::open_with_memory(data.clone(), StorageOptions::default(), memory).unwrap();
    let before = budget.remaining().unwrap();
    let source = "/synthetic/source".to_owned();
    let (attempt, session) = storage
        .begin_import_tasks(owner(), source.clone())
        .await
        .unwrap();
    assert!(attempt.result.is_ok());
    let mut session = session.unwrap();
    let held = before - budget.remaining().unwrap();
    assert!(held >= 4 * 256, "session custody was not charged: {held}");

    // Leave less room than one Task envelope (>= 64 KiB): the stage is refused by
    // the ledger before the value is retained or compiled, and writes nothing.
    let squeeze = budget.remaining().unwrap() - 4096;
    let hold = budget.reserve(Mechanism::Fixed, squeeze).unwrap();
    let mut task = orch_core::test_support::make_task();
    task.id = "refused".into();
    task.created_at = "2025-01-01T00:00:00.000Z".into();
    task.updated_at = task.created_at.clone();
    let row = crate::import::ImportRow {
        _custody: None,
        entity: Entity::Task(Box::new(task)),
        source_sha256: "0".repeat(64),
        run: None,
        task_source: None,
    };
    let tight = budget.remaining().unwrap();
    assert!(
        storage
            .stage_import_task_in_session(&mut session, row, false)
            .await
            .is_err()
    );
    assert_eq!(budget.failure().unwrap().mechanism, Mechanism::Orch);
    assert_eq!(
        budget.remaining().unwrap(),
        tight,
        "refusal leaked a charge"
    );
    drop(hold);

    // Ending the session releases its custody, including the queued closure's share.
    drop(session);
    assert_eq!(budget.remaining().unwrap(), before);
    storage.close().await.unwrap();
    let read = rusqlite::Connection::open(data.database_path()).unwrap();
    assert_eq!(
        read.query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

/// The whole-get capacity is on the ledger only while a prediction holds it or a
/// lease reads under it; a row load inside a lease runs without it.
#[test]
fn the_read_window_is_charged_only_while_a_hold_or_a_lease_has_it() {
    let budget = Budget::new(Default::default());
    let baseline = budget.remaining().unwrap();
    let bytes = ImportReadWindow::bytes().unwrap();
    let window = ImportReadWindow::new(&budget).unwrap();
    assert_eq!(
        budget.remaining().unwrap(),
        baseline,
        "naming the capacity charges nothing"
    );
    {
        let _held = window.hold().unwrap();
        assert_eq!(budget.remaining().unwrap(), baseline - bytes);
    }
    assert_eq!(budget.remaining().unwrap(), baseline);
    let lease = window.borrow(&budget).unwrap();
    assert_eq!(budget.remaining().unwrap(), baseline - bytes);
    assert_eq!(lease.credit(&budget).unwrap(), bytes);
    let seen = lease
        .without_capacity(|| budget.remaining().unwrap())
        .unwrap();
    assert_eq!(seen, baseline, "a load holds no physical read buffer");
    assert_eq!(budget.remaining().unwrap(), baseline - bytes);
    assert_eq!(lease.credit(&budget).unwrap(), bytes);
    drop(lease);
    assert_eq!(budget.remaining().unwrap(), baseline);
    let inline = ImportReadWindow::inline_only(&budget);
    let lease = inline.borrow(&budget).unwrap();
    assert_eq!(budget.remaining().unwrap(), baseline);
    assert_eq!(lease.credit(&budget).unwrap(), 0);
    assert!(budget.failure().is_none());
}

/// A lease that finds no room for its capacity refuses, latches the ledger's failure
/// for the invocation to report, and leaves the exclusion free for a later lease.
#[test]
fn a_lease_without_room_for_its_capacity_refuses_and_latches_the_failure() {
    let budget = Budget::new(Default::default());
    let bytes = ImportReadWindow::bytes().unwrap();
    let window = ImportReadWindow::new(&budget).unwrap();
    let room = budget.remaining().unwrap() - (bytes - 1);
    let held = budget.reserve(Mechanism::Orch, room).unwrap();
    assert!(window.borrow(&budget).is_err());
    assert_eq!(budget.failure().unwrap().mechanism, Mechanism::Orch);
    drop(held);
    assert!(window.borrow(&budget).is_ok());
}

/// The capacity is charged again after a load, beside the row the load returned: a
/// ledger that no longer holds both refuses the step instead of overcommitting.
#[test]
fn a_load_that_leaves_no_room_for_the_capacity_is_refused_when_it_returns() {
    let budget = Budget::new(Default::default());
    let bytes = ImportReadWindow::bytes().unwrap();
    let window = ImportReadWindow::new(&budget).unwrap();
    let lease = window.borrow(&budget).unwrap();
    let mut row = None;
    let result = lease.without_capacity(|| {
        // The load keeps all but one byte short of the capacity.
        let room = budget.remaining().unwrap() - (bytes - 1);
        row = Some(budget.reserve(Mechanism::Orch, room).unwrap());
    });
    assert!(result.is_err());
    assert_eq!(budget.failure().unwrap().mechanism, Mechanism::Orch);
    drop(row);
}
