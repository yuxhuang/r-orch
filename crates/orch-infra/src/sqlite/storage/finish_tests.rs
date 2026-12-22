use super::*;
use crate::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_core::store::leases::ClaimedRunOutcome;
use orch_core::store::{ConfigEntry, Lane, StorageExt};
use rusqlite::types::Value;

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
async fn fixture() -> (tempfile::TempDir, Arc<DataDir>, SqliteStorage, RunFinish) {
    let (temp, data) = crate::sqlite::test_data();
    let data = Arc::new(data);
    let storage = SqliteStorage::open(
        data.clone(),
        super::super::tests::without_admission_expiry(),
    )
    .unwrap();
    let lease = storage
        .transaction(owner(), Lane::Claims, |u| {
            let run = orch_core::test_support::make_run();
            match u.allocate_claimed_run(run, 0)? {
                ClaimedRunOutcome::Granted { lease, .. } => Ok(lease),
                _ => panic!("held"),
            }
        })
        .await
        .unwrap();
    let f = RunFinish {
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
            tokens_output: Some(7),
            tokens_reasoning: None,
            tokens_cache_read: Some(3),
            tokens_cache_write: None,
            model: Some("".into()),
            adapter_version: Some("synthetic".into()),
        },
        result: Some(RunResult {
            summary: "summary".into(),
        }),
        task: None,
        agent: None,
        retry: None,
        totals: TotalsDelta {
            runs: 1,
            tokens_input: Some(0),
            tokens_output: Some(7),
            ..Default::default()
        },
        remove_workspace: false,
    };
    (temp, data, storage, f)
}
fn dump(data: &DataDir) -> Vec<(String, Vec<String>)> {
    let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let names = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    names
        .into_iter()
        .map(|name| {
            let mut stmt = conn
                .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                .unwrap();
            let n = stmt.column_count();
            let mut rows = stmt
                .query_map([], |r| {
                    Ok(format!(
                        "{:?}",
                        (0..n)
                            .map(|i| r.get::<_, Value>(i))
                            .collect::<rusqlite::Result<Vec<_>>>()?
                    ))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            rows.sort();
            (name, rows)
        })
        .collect()
}
#[tokio::test]
async fn sqlite_finish_writes_its_native_columns_and_result_row() {
    let (_temp, data, storage, f) = fixture().await;
    let f = storage
        .transaction(owner(), Lane::Entities, move |u| {
            let mut task = orch_core::test_support::make_task();
            let record = u.create(Entity::Task(Box::new(task.clone())))?;
            task.status = TaskStatus::Done;
            let mut f = f;
            f.task = Some(TaskFinish {
                next: task,
                expected: record.revision,
            });
            Ok(f)
        })
        .await
        .unwrap();
    let saved = f.clone();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.finish_run(&saved, 42)?,
                FinishOutcome::Finished(_)
            ));
            Ok(())
        })
        .await
        .unwrap();
    let snap = storage.read(owner()).await.unwrap();
    assert_eq!(
        snap.read_run_usage(&f.run).await.unwrap(),
        Some(f.usage.clone())
    );
    assert_eq!(snap.read_run_result(&f.run).await.unwrap(), f.result);
    assert_eq!(snap.read_totals().await.unwrap().runs, 1);
    drop(snap);
    let conn = open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    type UsageColumns = (
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<String>,
        Option<String>,
    );
    let landing: String = conn
        .query_row("SELECT landing_state FROM tasks", [], |r| r.get(0))
        .unwrap();
    assert_eq!(landing, "skipped");
    let tuple: UsageColumns=conn.query_row("SELECT tokens_input,tokens_output,tokens_reasoning,tokens_cache_read,tokens_cache_write,model,adapter_version FROM runs",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).unwrap();
    assert_eq!(
        tuple,
        (
            Some(0),
            Some(7),
            None,
            Some(3),
            None,
            Some("".into()),
            Some("synthetic".into())
        )
    );
    let result:(String,String,Option<String>,String,i64,i64)=conn.query_row("SELECT run_id,task_id,goal_id,summary,created_at,(claimed_verdict IS NULL AND verdict IS NULL AND base_sha IS NULL AND head_sha IS NULL AND tests_passed IS NULL AND tests_failed IS NULL) FROM results",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).unwrap();
    assert_eq!(
        result,
        (
            f.run,
            orch_core::test_support::make_run().task_id,
            None,
            "summary".into(),
            42,
            1
        )
    );
    drop(conn);
    storage.close().await.unwrap();
}
#[tokio::test]
async fn sqlite_finish_caught_failure_leaves_every_table_identical() {
    let (_temp, data, storage, mut f) = fixture().await;
    let before = dump(&data);
    f.totals.tokens_cache_write = Some(i64::MAX as u64 + 1);
    let first = f.clone();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.finish_run(&first, 42),
                Err(StoreError::CounterExhausted)
            ));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(dump(&data), before);
    let outward = f.clone();
    assert!(matches!(
        storage
            .transaction(owner(), Lane::Entities, move |u| u.finish_run(&outward, 42))
            .await,
        Err(StoreError::CounterExhausted)
    ));
    assert_eq!(dump(&data), before);
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.finish_run(&f, 42),
                Err(StoreError::CounterExhausted)
            ));
            u.create(Entity::Config(ConfigEntry {
                key: "other".into(),
                value: "true".into(),
            }))?;
            Ok(())
        })
        .await
        .unwrap();
    let after = dump(&data);
    for (name, rows) in before {
        if !matches!(
            name.as_str(),
            "project_config" | "counters" | "entity_details" | "entity_blob_refs"
        ) {
            assert_eq!(
                after.iter().find(|(n, _)| n == &name).unwrap().1,
                rows,
                "{name}"
            );
        }
    }
    let snap = storage.read(owner()).await.unwrap();
    assert_eq!(snap.read_totals().await.unwrap(), ProjectTotals::default());
    assert_eq!(
        snap.read_run_usage(&orch_core::test_support::make_run().id)
            .await
            .unwrap(),
        Some(RunUsage::default())
    );
    drop(snap);
    storage.close().await.unwrap();
}
#[tokio::test]
async fn sqlite_finish_refusal_leaves_every_table_identical() {
    let (_temp, data, storage, f) = fixture().await;
    storage
        .transaction(owner(), Lane::Entities, |u| {
            let mut run = orch_core::test_support::make_run();
            run.id = "unbound".into();
            u.create(Entity::Run(Box::new(run)))?;
            Ok(())
        })
        .await
        .unwrap();
    let before = dump(&data);
    let mut unbound = f.clone();
    unbound.run = "unbound".into();
    let mut forged = f.clone();
    forged.epoch += 100;
    let mut earlier = f.clone();
    earlier.lineage = "earlier".into();
    let mut unknown = f.clone();
    unknown.run = "unknown".into();
    let mut worker = owner();
    worker.principal = Principal::Worker {
        identity: "synthetic".into(),
    };
    let mut task = owner();
    task.principal = Principal::Task {
        identity: "synthetic".into(),
        task: "tsk_test1".into(),
        run: f.run.clone(),
        lineage: f.lineage.clone(),
        epoch: f.epoch,
    };
    let mut other = owner();
    other.project = "other".into();
    for (caller, refused, reason) in [
        (owner(), forged, FinishRefusal::NotTheClaim),
        (owner(), unbound, FinishRefusal::NotTheClaim),
        (owner(), earlier, FinishRefusal::EarlierLineage),
        (owner(), unknown, FinishRefusal::UnknownRun),
        (worker, f.clone(), FinishRefusal::NotSupervisor),
        (task, f.clone(), FinishRefusal::NotSupervisor),
        (other, f.clone(), FinishRefusal::UnknownRun),
    ] {
        storage
            .transaction(caller, Lane::Entities, move |u| {
                assert_eq!(u.finish_run(&refused, 42)?, FinishOutcome::Refused(reason));
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(dump(&data), before);
    }
    let mut oversized = f.clone();
    oversized.result = Some(RunResult {
        summary: "é".repeat(32_769),
    });
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(
                u.finish_run(&oversized, 42),
                Err(StoreError::Unrepresentable)
            ));
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(dump(&data), before);
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .unwrap()
        .execute("UPDATE leases SET lineage='foreign'", [])
        .unwrap();
    let damaged = dump(&data);
    let copy = f.clone();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(
                u.finish_run(&copy, 42)?,
                FinishOutcome::Refused(FinishRefusal::EarlierLineage)
            );
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(dump(&data), damaged);
    storage.close().await.unwrap();
    let storage = SqliteStorage::open(
        data.clone(),
        super::super::tests::without_admission_expiry(),
    )
    .unwrap();
    let reopened = dump(&data);
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert_eq!(
                u.finish_run(&f, 43)?,
                FinishOutcome::Refused(FinishRefusal::EarlierLineage)
            );
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(dump(&data), reopened);
    storage.close().await.unwrap();
}
#[tokio::test]
async fn sqlite_finish_is_one_entities_lane_job() {
    let (_temp, _data, storage, f) = fixture().await;
    let run = f.run.clone();
    storage
        .transaction(owner(), Lane::Entities, move |u| {
            assert!(matches!(u.finish_run(&f, 42)?, FinishOutcome::Finished(_)));
            assert!(
                u.get_lease(&orch_core::test_support::make_run().task_id)?
                    .is_none()
            );
            assert_eq!(u.get_run_usage(&f.run)?, Some(f.usage.clone()));
            assert!(matches!(
                u.finish_run(&f, 43)?,
                FinishOutcome::RunOnly {
                    wrote: RunOnlyWrite::Nothing,
                    ..
                }
            ));
            Ok(())
        })
        .await
        .unwrap();
    let snap = storage.read(owner()).await.unwrap();
    assert!(snap.read_run_result(&run).await.unwrap().is_some());
    assert_eq!(snap.read_totals().await.unwrap().runs, 1);
    drop(snap);
    storage.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_finish_long_run_and_task_keys_allow_no_result_finish_and_replay() {
    let (_temp, data, storage, base) = fixture().await;
    for task_key in [false, true] {
        for bytes in [65_536, 65_537] {
            let long = format!("{}{}", "é".repeat(bytes / 2), "x".repeat(bytes % 2));
            let short = format!("long-{task_key}-{bytes}");
            let (id, task) = if task_key {
                (short, long)
            } else {
                (long, short)
            };
            let mut run = orch_core::test_support::make_run();
            run.id = id.clone();
            run.task_id = task.clone();
            run.agent_id = format!("long-agent-{task_key}-{bytes}");
            let agent = run.agent_id.clone();
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    u.create(Entity::Run(Box::new(run)))
                })
                .await
                .unwrap();

            // Recreate a pre-limit active claim through stored rows.
            let (form, key) = if id.len() > 65_536 {
                (1, crate::blob::BlobHash::of(id.as_bytes()).to_string())
            } else {
                (0, id.clone())
            };
            let mut conn =
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
            let tx = conn.transaction().unwrap();
            assert_eq!(tx.execute(
                "UPDATE runs SET run_no=1,counted=1,epoch=1,attempt_no=1,worker_id='local_worker'
                 WHERE project_id='p' AND id_form=?1 AND id=?2",
                rusqlite::params![form, key],
            ).unwrap(), 1);
            tx.execute(
                "INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES('p',?1,2)",
                [&task],
            )
            .unwrap();
            for counter in ["run_no", "attempt_no"] {
                let key = crate::sqlite::agent_team_run::NativeSql::allocation_key(&task, counter);
                tx.execute(
                    "INSERT INTO counters(project_id,name,value) VALUES('p',?1,1)",
                    [key],
                )
                .unwrap();
            }
            tx.execute(
                "INSERT INTO leases(project_id,task_id,run_id,agent_id,worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at)
                 VALUES('p',?1,?2,?3,'local_worker',1,?4,'active',0,0,120000)",
                rusqlite::params![task, id, agent, base.lineage],
            ).unwrap();
            tx.commit().unwrap();
            drop(conn);

            let mut request = base.clone();
            request.run = id;
            request.epoch = 1;
            if bytes == 65_537 {
                let rejected = request.clone();
                let before = dump(&data);
                storage
                    .transaction(owner(), Lane::Entities, move |u| {
                        assert!(matches!(
                            u.finish_run(&rejected, 42),
                            Err(StoreError::Unrepresentable)
                        ));
                        Ok(())
                    })
                    .await
                    .unwrap();
                assert_eq!(dump(&data), before);
            }
            request.result = None;
            let replay = request.clone();
            storage
                .transaction(owner(), Lane::Entities, move |u| {
                    assert!(matches!(
                        u.finish_run(&replay, 42)?,
                        FinishOutcome::Finished(_)
                    ));
                    assert!(matches!(
                        u.finish_run(&replay, 43)?,
                        FinishOutcome::RunOnly {
                            wrote: RunOnlyWrite::Nothing,
                            ..
                        }
                    ));
                    assert_eq!(u.get_run_usage(&replay.run)?, Some(replay.usage.clone()));
                    Ok(())
                })
                .await
                .unwrap();
            let snapshot = storage.read(owner()).await.unwrap();
            assert_eq!(
                snapshot.read_run_usage(&request.run).await.unwrap(),
                Some(request.usage)
            );
            assert_eq!(snapshot.read_run_result(&request.run).await.unwrap(), None);
        }
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn synthetic_fixture_targets_real_finish_after_claim_setup() {
    for committed_fault in [true, false] {
        let (_temp, data, storage, finish) = fixture().await;
        storage.close().await.unwrap();
        drop(storage);
        let mut options = super::super::tests::without_admission_expiry();
        // Match the donor fixture: lose the rollback hook observation as well
        // as the acknowledgement, so readback must distinguish both outcomes.
        options.writer_setup = Some(Box::new(|connection| {
            connection.rollback_hook(None::<fn()>).unwrap();
        }));
        let mut once = true;
        options.writer_commit_probe = Some(Box::new(move |tx| {
            if !once {
                return None;
            }
            once = false;
            tx.execute_batch(if committed_fault {
                "COMMIT"
            } else {
                "ROLLBACK"
            })
            .unwrap();
            Some(Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(10),
                None,
            )))
        }));
        let storage = SqliteStorage::open(data, options).unwrap();
        let mut write = storage.retained_write(owner(), Lane::Entities, None);
        let expected = finish.clone();
        let attempt = write
            .attempt(Box::new(move |u| {
                assert!(matches!(
                    u.finish_run(&finish, 1)?,
                    FinishOutcome::Finished(_)
                ));
                Ok(())
            }))
            .await
            .unwrap();
        assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::Unknown);
        assert!(attempt.result.is_err());
        let committed = write
            .reconcile(move |snapshot| async move {
                assert_eq!(snapshot.caller(), &owner());
                Ok(snapshot.read_run_result(&expected.run).await?.is_some())
            })
            .await
            .unwrap();
        assert_eq!(committed, committed_fault);
        drop(write);
        let fresh = storage.read(owner()).await.unwrap();
        assert_eq!(
            fresh.read_totals().await.unwrap().runs,
            u64::from(committed)
        );
        drop(fresh);
        storage.close().await.unwrap();
    }
}
