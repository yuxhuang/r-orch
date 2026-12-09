use super::*;
use crate::sqlite::test_support::OfflineDatabase;
use orch_core::RunUsage;
use orch_core::store::finish::{FinishOutcome, FinishRefusal, RunFinish, RunOutcome, TotalsDelta};
use orch_core::store::leases::{ClaimedRunOutcome, Lease};
use orch_domain::RunStatus;

async fn claimed(storage: &SqliteStorage) -> (Lease, RunFinish) {
    let lease = storage
        .transaction(caller(), Lane::Claims, |u| {
            match u.allocate_claimed_run(orch_core::test_support::make_run(), 0)? {
                ClaimedRunOutcome::Granted { lease, .. } => Ok(lease),
                _ => panic!("held"),
            }
        })
        .await
        .unwrap();
    let finish = RunFinish {
        run: lease.run.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        outcome: RunOutcome {
            status: RunStatus::Succeeded,
            finished_at: "2026-01-01T00:00:00.000Z".into(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        usage: RunUsage::default(),
        result: None,
        task: None,
        agent: None,
        retry: None,
        totals: TotalsDelta {
            runs: 1,
            ..Default::default()
        },
        remove_workspace: false,
    };
    (lease, finish)
}

#[tokio::test]
async fn synthetic_lineage_current_token_foreign_stored_lease_refuses_every_row_after_reopen() {
    for foreign in [false, true] {
        let (_temp, data) = crate::sqlite::test_data();
        let (storage, _) = open(Arc::new(data), options()).unwrap();
        let (lease, finish) = claimed(&storage).await;
        let mut offline = OfflineDatabase::close(storage).await.unwrap();
        let pristine = offline.rows().unwrap();
        let mut wrong = lease.clone();
        wrong.epoch += 1;
        assert!(offline.foreign_lease(&caller(), &wrong).is_err());
        assert_eq!(offline.rows().unwrap(), pristine);
        if foreign {
            offline.foreign_lease(&caller(), &lease).unwrap();
        }
        let before = offline.rows().unwrap();
        eprintln!("ROW6 foreign={foreign} before={before:#?}");
        assert_eq!(before == pristine, !foreign);
        let (storage, _) = offline.reopen(options()).unwrap();
        let again = finish.clone();
        let result = storage
            .transaction(caller(), Lane::Entities, move |u| u.finish_run(&finish, 1))
            .await
            .unwrap();
        if foreign {
            assert_eq!(
                result,
                FinishOutcome::Refused(FinishRefusal::EarlierLineage)
            );
        } else {
            assert!(matches!(result, FinishOutcome::Finished(_)));
        }
        let offline = OfflineDatabase::close(storage).await.unwrap();
        let after = offline.rows().unwrap();
        eprintln!("ROW6 foreign={foreign} after={after:#?}");
        assert_eq!(after == before, foreign);
        let (storage, _) = offline.reopen(options()).unwrap();
        if foreign {
            assert_eq!(
                storage
                    .transaction(caller(), Lane::Entities, move |u| u.finish_run(&again, 2))
                    .await
                    .unwrap(),
                FinishOutcome::Refused(FinishRefusal::EarlierLineage)
            );
        }
        let offline = OfflineDatabase::close(storage).await.unwrap();
        assert_eq!(offline.rows().unwrap(), after);
    }
}

#[tokio::test]
async fn synthetic_lineage_restore_replaces_real_rows_and_fences_old_finish_through_restart() {
    let (_temp, data) = crate::sqlite::test_data();
    let (storage, _) = open(Arc::new(data), options()).unwrap();
    let (_lease, finish) = claimed(&storage).await;
    let offline = OfflineDatabase::close(storage).await.unwrap();
    let before = offline.rows().unwrap();
    let image = offline.backup().unwrap();
    let (storage, _) = offline.reopen(options()).unwrap();
    storage
        .transaction(caller(), Lane::Entities, |u| u.create(row("after-backup")))
        .await
        .unwrap();
    let mut offline = OfflineDatabase::close(storage).await.unwrap();
    assert_ne!(offline.rows().unwrap(), before);
    eprintln!("RESTORE replaced={:#?}", offline.rows().unwrap());
    offline.restore(image).unwrap();
    let lineage = offline.lineage().unwrap();
    assert_eq!(lineage.len(), 32);
    assert!(lineage.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_ne!(lineage, finish.lineage);
    let restored = offline.rows().unwrap();
    eprintln!("RESTORE before={before:#?} restored={restored:#?}");
    assert_eq!(
        without_restore_changes(restored.clone()),
        without_restore_changes(before.clone())
    );
    assert_ne!(restored, before);
    assert!(restored.tables["leases"].is_empty());
    for _ in 0..2 {
        let (storage, _) = offline.reopen(options()).unwrap();
        let f = finish.clone();
        assert_eq!(
            storage
                .transaction(caller(), Lane::Entities, move |u| u.finish_run(&f, 1))
                .await
                .unwrap(),
            FinishOutcome::Refused(FinishRefusal::EarlierLineage)
        );
        offline = OfflineDatabase::close(storage).await.unwrap();
        assert_eq!(offline.rows().unwrap(), restored);
    }
}

#[tokio::test]
async fn synthetic_lineage_restore_refuses_other_instance_without_changing_any_row() {
    let (_one, one) = crate::sqlite::test_data();
    let (_two, two) = crate::sqlite::test_data();
    let (one, _) = open(Arc::new(one), options()).unwrap();
    let (two, _) = open(Arc::new(two), options()).unwrap();
    let one = OfflineDatabase::close(one).await.unwrap();
    let mut two = OfflineDatabase::close(two).await.unwrap();
    let before = two.rows().unwrap();
    assert!(two.restore(one.backup().unwrap()).is_err());
    assert_eq!(two.rows().unwrap(), before);
}

fn without_restore_changes(mut rows: DatabaseRows) -> DatabaseRows {
    rows.tables
        .get_mut("daemon_config")
        .unwrap()
        .retain(|r| !r.starts_with("[Text(\"lineage\")"));
    rows.tables.get_mut("leases").unwrap().clear();
    rows
}

// Primitive controls for both readable envelopes, not engine disposition proof.
// The full consumer must run its own recovery/evidence with these exact states.
#[tokio::test]
async fn synthetic_lineage_both_readable_records_retain_row6_and_retire_only_after_restore_closure()
{
    use crate::data_dir::spool::{
        FinishPolicy, FinishRecord, FinishRecordV2, FinishSpool, FinishUsage, StoredFinish,
    };
    for v2 in [false, true] {
        for restore in [false, true] {
            let (_temp, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let (storage, _) = open(data.clone(), options()).unwrap();
            let (lease, finish) = claimed(&storage).await;
            let spool = FinishSpool::open(data.root()).unwrap();
            if v2 {
                spool
                    .write_checked(&FinishRecordV2 {
                        project: caller().project,
                        run: lease.run.clone(),
                        task: lease.task.clone(),
                        agent: lease.agent.clone(),
                        lineage: lease.lineage.clone(),
                        epoch: lease.epoch,
                        status: finish.outcome.status,
                        finished_at: finish.outcome.finished_at.clone(),
                        result: None,
                        error: None,
                        error_kind: None,
                        tokens: None,
                        usage: FinishUsage::default(),
                        last_event_number: None,
                        event_gaps: vec![],
                        policy: FinishPolicy {
                            attempt: 1,
                            max_attempts: 3,
                            task_autonomous: false,
                            remote_controlled: false,
                            approval_policy: None,
                            completion_override: None,
                            local_accounting: true,
                            runtime_ms: 0,
                            remove_workspace: false,
                            now_ms: 1,
                            retry: None,
                        },
                    })
                    .unwrap();
            } else {
                spool
                    .write(&FinishRecord {
                        project: caller().project,
                        run: lease.run.clone(),
                        lineage: lease.lineage.clone(),
                        epoch: lease.epoch,
                        status: finish.outcome.status,
                        finished_at: finish.outcome.finished_at.clone(),
                        result: None,
                        usage: Some(FinishUsage::default()),
                        last_event_number: None,
                    })
                    .unwrap();
            }
            let selected = spool.select().unwrap().selected.unwrap();
            assert_eq!(matches!(selected.finish(), StoredFinish::V2(_)), v2);
            let original_record = selected.finish().clone();
            drop(selected);
            drop(spool);
            let mut offline = OfflineDatabase::close(storage).await.unwrap();
            if restore {
                let image = offline.backup().unwrap();
                offline.restore(image).unwrap();
            } else {
                offline.foreign_lease(&caller(), &lease).unwrap();
            }
            let before = offline.rows().unwrap();
            eprintln!(
                "RECORD v2={v2} restore={restore} record={original_record:#?} before={before:#?}"
            );
            let current_lineage = offline.lineage().unwrap();
            let (storage, _) = offline.reopen(options()).unwrap();
            let f = finish.clone();
            assert_eq!(
                storage
                    .transaction(caller(), Lane::Entities, move |u| u.finish_run(&f, 1))
                    .await
                    .unwrap(),
                FinishOutcome::Refused(FinishRefusal::EarlierLineage)
            );
            let offline = OfflineDatabase::close(storage).await.unwrap();
            assert_eq!(offline.rows().unwrap(), before);
            eprintln!(
                "RECORD v2={v2} restore={restore} retained rows={:#?}",
                offline.rows().unwrap()
            );
            let spool = FinishSpool::open(data.root()).unwrap();
            assert_eq!(
                spool.select().unwrap().selected.unwrap().finish(),
                &original_record
            );
            drop(spool);
            // Row 6 retains its unfinished run and foreign lease. It has no
            // restore-closure footprint and must not acknowledge its record.
            if !restore {
                continue;
            }
            let (storage, _) = offline.reopen(options()).unwrap();
            let mut closure = finish.clone();
            closure.lineage = current_lineage;
            storage
                .transaction(caller(), Lane::Entities, move |u| {
                    assert!(u.get_lease(&lease.task)?.is_none());
                    assert!(matches!(
                        u.finish_run(&closure, 2)?,
                        FinishOutcome::RunOnly { .. }
                    ));
                    Ok(())
                })
                .await
                .unwrap();
            let offline = OfflineDatabase::close(storage).await.unwrap();
            let closed = offline.rows().unwrap();
            eprintln!("RECORD v2={v2} restore closure rows={closed:#?}");
            let (storage, _) = offline.reopen(options()).unwrap();
            assert_eq!(
                storage
                    .transaction(caller(), Lane::Entities, move |u| u.finish_run(&finish, 3))
                    .await
                    .unwrap(),
                FinishOutcome::Refused(FinishRefusal::EarlierLineage)
            );
            let offline = OfflineDatabase::close(storage).await.unwrap();
            assert_eq!(offline.rows().unwrap(), closed);
            let spool = FinishSpool::open(data.root()).unwrap();
            let selected = spool.select().unwrap().selected.unwrap();
            assert_eq!(selected.finish(), &original_record);
            // This test supplies the independently observed finished/no-lease
            // disposition explicitly. The offline helper never acknowledges.
            spool.acknowledge(&selected).unwrap();
            assert!(spool.select().unwrap().selected.is_none());
            drop(spool);
            let spool = FinishSpool::open(data.root()).unwrap();
            assert!(spool.select().unwrap().selected.is_none());
            assert_eq!(offline.rows().unwrap(), closed);
            eprintln!("RECORD v2={v2} retired and reopened rows={closed:#?}");
        }
    }
}
