use super::*;
use orch_core::store::{
    self, Caller, CommitEvidence, ConfigEntry, Entity, EntityKind, Lane, Principal, ReadSnapshot,
    Storage, StorageExt, StoreError,
};
use std::sync::atomic::{AtomicUsize, Ordering};

fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn row(id: &str) -> Entity {
    Entity::Config(ConfigEntry {
        key: id.into(),
        value: "value".into(),
    })
}
struct Evidence(AtomicUsize);
#[async_trait::async_trait]
impl CommitEvidence for Evidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        assert_eq!(snapshot.caller(), &caller());
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(snapshot.get(EntityKind::Config, "target").await?.is_some())
    }
}
fn options() -> StorageOptions {
    StorageOptions {
        snapshot_idle: std::time::Duration::from_secs(3600),
        ..Default::default()
    }
}
#[tokio::test]
async fn synthetic_fixture_reports_unknown_after_real_settlement_and_reopens_durable_rows() {
    for fault in [
        CommitFault::CommittedUnknown,
        CommitFault::RolledBackUnknown,
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let (storage, control) = open(data.clone(), options()).unwrap();
        storage
            .transaction(caller(), Lane::Entities, |u| u.create(row("setup")))
            .await
            .unwrap();
        control.arm(fault).unwrap();
        assert!(control.arm(fault).is_err());
        let mut write = storage.retained_write(caller(), Lane::Entities, None);
        let attempt = write
            .attempt(Box::new(|u| u.create(row("target")).map(|_| ())))
            .await
            .unwrap();
        assert!(attempt.result.is_err());
        assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::Unknown);
        assert_eq!(attempt.retry_code, None);
        let exists = storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Config, "target")
            .await
            .unwrap()
            .is_some();
        assert_eq!(exists, fault == CommitFault::CommittedUnknown);
        assert_eq!(
            write
                .reconcile(|snapshot| async move {
                    Ok(snapshot.get(EntityKind::Config, "target").await?.is_some())
                })
                .await
                .unwrap(),
            exists
        );
        drop(write);
        storage
            .transaction(caller(), Lane::Entities, |u| u.create(row("after")))
            .await
            .unwrap();
        storage.close().await.unwrap();
        drop(storage);
        let reopened = SqliteStorage::open(data, options()).unwrap();
        let fresh = reopened.read(caller()).await.unwrap();
        for (id, expected) in [("setup", true), ("target", exists), ("after", true)] {
            assert_eq!(
                fresh.get(EntityKind::Config, id).await.unwrap().is_some(),
                expected
            );
        }
        drop(fresh);
        reopened.close().await.unwrap();
    }
}
#[tokio::test]
async fn synthetic_fixture_daemon_evidence_uses_same_caller_and_distinguishes_rollback() {
    for fault in [
        None,
        Some(CommitFault::CommittedUnknown),
        Some(CommitFault::RolledBackUnknown),
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let (storage, control) = open(Arc::new(data), options()).unwrap();
        if let Some(fault) = fault {
            control.arm(fault).unwrap();
        }
        let evidence = Arc::new(Evidence(AtomicUsize::new(0)));
        let result = storage
            .write_daemon_owned(
                caller(),
                Lane::Entities,
                Box::new(|u| u.create(row("target")).map(|_| ())),
                evidence.clone(),
            )
            .await;
        assert_eq!(
            result.is_ok(),
            fault != Some(CommitFault::RolledBackUnknown)
        );
        assert_eq!(
            evidence.0.load(Ordering::SeqCst),
            usize::from(fault.is_some())
        );
        storage.close().await.unwrap();
    }
}
#[tokio::test]
async fn synthetic_fixture_fault_survives_callback_failure_and_is_instance_local() {
    let (_one, data_one) = crate::sqlite::test_data();
    let (_two, data_two) = crate::sqlite::test_data();
    let (one, control) = open(Arc::new(data_one), options()).unwrap();
    let (two, _) = open(Arc::new(data_two), options()).unwrap();
    control.arm(CommitFault::RolledBackUnknown).unwrap();
    assert!(
        one.transaction(caller(), Lane::Entities, |_u| -> store::Result<()> {
            Err(StoreError::Unrepresentable)
        })
        .await
        .is_err()
    );
    two.transaction(caller(), Lane::Entities, |u| u.create(row("other")))
        .await
        .unwrap();
    let mut write = one.retained_write(caller(), Lane::Entities, None);
    let attempt = write
        .attempt(Box::new(|u| u.create(row("target")).map(|_| ())))
        .await
        .unwrap();
    assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::Unknown);
    assert!(
        !write
            .reconcile(|snapshot| async move {
                Ok(snapshot.get(EntityKind::Config, "target").await?.is_some())
            })
            .await
            .unwrap()
    );
    drop(write);
    one.close().await.unwrap();
    two.close().await.unwrap();
}

#[path = "lineage_tests.rs"]
mod lineage_tests;
