use super::*;
use orch_core::RunUsage;
use orch_core::store::finish::FinishOutcome as RunFinishOutcome;
use orch_core::store::finish::*;
use orch_core::store::{Principal, StorageExt};
use orch_domain::RunStatus;
fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
async fn fixture(root: &Path) -> (FileStorage, RunFinish) {
    let storage = FileStorage::new(root);
    let lease = storage
        .transaction(owner(), Lane::Claims, |u| {
            match u.allocate_claimed_run(orch_core::test_support::make_run(), 0)? {
                ClaimedRunOutcome::Granted { lease, .. } => Ok(lease),
                _ => panic!("held"),
            }
        })
        .await
        .unwrap();
    (
        storage,
        RunFinish {
            run: lease.run,
            lineage: lease.lineage,
            epoch: lease.epoch,
            outcome: RunOutcome {
                status: RunStatus::Succeeded,
                finished_at: "2026-01-01T00:00:00.000Z".into(),
                error: None,
                error_kind: None,
                tokens: None,
            },
            usage: RunUsage {
                tokens_input: Some(0),
                tokens_output: Some(2),
                model: Some("".into()),
                ..Default::default()
            },
            result: Some(RunResult {
                summary: "résumé".into(),
            }),
            task: None,
            agent: None,
            retry: None,
            totals: TotalsDelta {
                runs: 1,
                ..Default::default()
            },
            remove_workspace: false,
        },
    )
}
#[tokio::test]
async fn file_finish_survives_a_reopen_and_loads_a_document_without_the_new_members() {
    let root = tempfile::tempdir().unwrap();
    let (storage, f) = fixture(root.path()).await;
    let path = storage.project_dir("p").join(DOCUMENT);
    let mut doc: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for key in ["finish_usage", "finish_results", "finish_totals"] {
        doc.as_object_mut().unwrap().remove(key);
    }
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    drop(storage);
    let storage = FileStorage::new(root.path());
    let snap = storage.read(owner()).await.unwrap();
    assert_eq!(
        snap.read_run_usage(&f.run).await.unwrap(),
        Some(RunUsage::default())
    );
    assert_eq!(snap.read_totals().await.unwrap(), ProjectTotals::default());
    drop(snap);
    let before = std::fs::read(&path).unwrap();
    let mut bad = f.clone();
    bad.totals.runtime_ms = i64::MAX as u64 + 1;
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.finish_run(&bad, 1),
                Err(StoreError::CounterExhausted)
            ));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let copy = f.clone();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.finish_run(&copy, 1)?,
                RunFinishOutcome::Finished(_)
            ));
            Ok(())
        })
        .await
        .unwrap();
    drop(storage);
    let storage = FileStorage::new(root.path());
    let snap = storage.read(owner()).await.unwrap();
    assert_eq!(
        snap.read_run_usage(&f.run).await.unwrap(),
        Some(f.usage.clone())
    );
    assert_eq!(snap.read_run_result(&f.run).await.unwrap(), f.result);
    assert_eq!(snap.read_totals().await.unwrap().runs, 1);
    drop(snap);
    let copy = f.clone();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.finish_run(&copy, 2)?,
                RunFinishOutcome::RunOnly {
                    wrote: RunOnlyWrite::Nothing,
                    ..
                }
            ));
            Ok(())
        })
        .await
        .unwrap();
    let snap = storage.read(owner()).await.unwrap();
    assert_eq!(snap.read_totals().await.unwrap().runs, 1);
}
#[tokio::test]
async fn file_finish_refuses_a_lease_of_another_lineage() {
    let root = tempfile::tempdir().unwrap();
    let (storage, f) = fixture(root.path()).await;
    let path = storage.project_dir("p").join(DOCUMENT);
    let mut doc: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    doc["leases"]["leases"][orch_core::test_support::make_run().task_id]["lineage"] =
        serde_json::json!("earlier");
    let bytes = serde_json::to_vec(&doc).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(
                u.finish_run(&f, 1)?,
                RunFinishOutcome::Refused(FinishRefusal::EarlierLineage)
            );
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}
