//! V12's result identity boundary and the row-7-only exceptions.
use super::*;

fn id(bytes: usize, multibyte: bool) -> String {
    if multibyte {
        format!("{}{}", "é".repeat(bytes / 2), "x".repeat(bytes % 2))
    } else {
        "x".repeat(bytes)
    }
}

// A claim may name an absent task. This keeps allocation's existing admission
// rules under test even where the Task codec cannot store an oversized key.
async fn claimed(storage: &dyn Storage, run_id: &str, task_id: &str) -> RunFinish {
    claimed_by(storage, run_id, task_id, "a").await
}

async fn claimed_by(storage: &dyn Storage, run_id: &str, task_id: &str, agent: &str) -> RunFinish {
    let agent = agent.to_owned();
    let (run_id, task_id) = (run_id.to_owned(), task_id.to_owned());
    storage
        .transaction(owner("p"), Lane::Entities, move |u| {
            let ClaimedRunOutcome::Granted { lease, .. } =
                u.allocate_claimed_run(run(&run_id, &task_id, &agent), 10)?
            else {
                panic!("fresh allocation held")
            };
            Ok(RunFinish {
                run: run_id,
                lineage: lease.lineage,
                epoch: lease.epoch,
                outcome: RunOutcome {
                    status: RunStatus::Succeeded,
                    finished_at: "2026-01-02T00:00:00.000Z".into(),
                    error: None,
                    error_kind: None,
                    tokens: None,
                },
                usage: usage(),
                result: Some(RunResult {
                    summary: "summary".into(),
                }),
                task: None,
                agent: None,
                retry: None,
                totals: TotalsDelta {
                    runs: 1,
                    ..Default::default()
                },
                remove_workspace: false,
            })
        })
        .await
        .unwrap()
}

// Also compare every native table, including counters and claim metadata that
// have no public enumeration operation. No physical page/WAL equality is assumed.
fn tables(b: &Backend) -> Vec<(String, Vec<Vec<String>>)> {
    let Backend::Sqlite { data, .. } = b else {
        return vec![];
    };
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
    let names: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    names
        .into_iter()
        .map(|name| {
            let mut stmt = conn
                .prepare(&format!("SELECT * FROM \"{}\"", name.replace('"', "\"\"")))
                .unwrap();
            let columns = stmt.column_count();
            let mut rows: Vec<Vec<String>> = stmt
                .query_map([], |r| {
                    (0..columns)
                        .map(|i| r.get_ref(i).map(|v| format!("{v:?}")))
                        .collect()
                })
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            rows.sort();
            (name, rows)
        })
        .collect()
}

async fn unchanged(b: &Backend, s: std::sync::Arc<dyn Storage>, f: &RunFinish) {
    let before = state(s.as_ref(), "p").await;
    let physical = tables(b);
    // Catching the error must not leave any part of the finish staged.
    let request = f.clone();
    s.transaction(owner("p"), Lane::Entities, move |u| {
        assert!(matches!(
            u.finish_run(&request, 100),
            Err(StoreError::Unrepresentable)
        ));
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(state(s.as_ref(), "p").await, before);
    assert_eq!(tables(b), physical);
    drop(s);
    let s = b.open();
    assert_eq!(state(s.as_ref(), "p").await, before);
    assert_eq!(tables(b), physical);
    assert!(matches!(
        finish(s.as_ref(), f).await,
        Err(StoreError::Unrepresentable)
    ));
    assert_eq!(state(s.as_ref(), "p").await, before);
    assert_eq!(tables(b), physical);
}

pub async fn finish_result_ids_obey_utf8_byte_bound(b: Backend) {
    for task_id in [false, true] {
        for multibyte in [false, true] {
            for bytes in [65_536, 65_537] {
                let long = id(bytes, multibyte);
                let short = format!("short-{task_id}-{multibyte}-{bytes}");
                let (run_id, task) = if task_id {
                    (&short, &long)
                } else {
                    (&long, &short)
                };
                let s = b.open();
                let f = claimed(s.as_ref(), run_id, task).await;
                if bytes == 65_537 {
                    unchanged(&b, s, &f).await;
                    // No-result full finish is exempt, even for the same claim.
                    let s = b.open();
                    let mut no_result = f.clone();
                    no_result.result = None;
                    assert!(matches!(
                        finish(s.as_ref(), &no_result).await.unwrap(),
                        FinishOutcome::Finished(_)
                    ));
                    assert_eq!(
                        s.read(owner("p"))
                            .await
                            .unwrap()
                            .read_run_result(run_id)
                            .await
                            .unwrap(),
                        None
                    );
                } else {
                    assert!(matches!(
                        finish(s.as_ref(), &f).await.unwrap(),
                        FinishOutcome::Finished(_)
                    ));
                    drop(s);
                    let s = b.open();
                    let after = state(s.as_ref(), "p").await;
                    let stored = stored_run(&after, run_id);
                    assert_eq!(stored.id, *run_id);
                    assert_eq!(stored.task_id, *task);
                    assert_eq!(
                        after.results.iter().find(|(r, _)| r == run_id).unwrap().1,
                        f.result
                    );
                    if let Backend::Sqlite { data, .. } = &b {
                        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
                        let conn =
                            open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
                                .unwrap();
                        let ids: (String, String) = conn.query_row("SELECT run_id,task_id FROM results WHERE project_id='p' AND run_id=?1", [run_id], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
                        assert_eq!(ids, (run_id.clone(), task.clone()));
                    }
                }
            }
        }
    }
}

pub async fn finish_result_id_bound_precedes_stale_revision(b: Backend) {
    for bytes in [65_536, 65_537] {
        let s = b.open();
        let mut f = seed(
            s.as_ref(),
            &id(bytes, true),
            &format!("t-{bytes}"),
            &format!("a-{bytes}"),
        )
        .await;
        f.task.as_mut().unwrap().expected = Revision::ONE.next().unwrap();
        if bytes == 65_537 {
            unchanged(&b, s, &f).await;
        } else {
            let before = state(s.as_ref(), "p").await;
            assert!(matches!(
                finish(s.as_ref(), &f).await,
                Err(StoreError::StaleRevision {
                    kind: EntityKind::Task,
                    ..
                })
            ));
            assert_eq!(state(s.as_ref(), "p").await, before);
        }
    }
}

pub async fn finish_result_id_bound_exempts_run_only_and_release_only(b: Backend) {
    for task_id in [false, true] {
        let long = id(65_537, true);
        let short = format!("exceptions-{task_id}");
        let (run_id, task) = if task_id {
            (&short, &long)
        } else {
            (&long, &short)
        };
        let s = b.open();
        let f = claimed(s.as_ref(), run_id, task).await;
        let task = task.clone();
        let token = f.clone();
        s.transaction(owner("p"), Lane::Entities, move |u| {
            u.release_lease(&task, &token.lineage, token.epoch)?;
            Ok(())
        })
        .await
        .unwrap();
        let before = state(s.as_ref(), "p").await;
        assert!(matches!(
            finish(s.as_ref(), &f).await.unwrap(),
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Outcome,
                ..
            }
        ));
        only_run_changed(before, state(s.as_ref(), "p").await, run_id);
        let new = NewLease {
            task: if task_id { long.clone() } else { short.clone() },
            agent: "a".into(),
            run: run_id.clone(),
        };
        let lease = s
            .transaction(owner("p"), Lane::Entities, move |u| {
                let ClaimOutcome::Granted(lease) = u.claim_lease(&new, 20)? else {
                    panic!("held")
                };
                Ok(lease)
            })
            .await
            .unwrap();
        let mut f = f;
        f.epoch = lease.epoch;
        let mut before = state(s.as_ref(), "p").await;
        assert!(matches!(
            finish(s.as_ref(), &f).await.unwrap(),
            FinishOutcome::ReleasedOnly {
                wrote: RunOnlyWrite::Nothing,
                ..
            }
        ));
        before.leases.clear();
        assert_eq!(state(s.as_ref(), "p").await, before);
        drop(s);
        assert_eq!(state(b.open().as_ref(), "p").await, before);
    }
}

pub async fn finish_result_goal_id_obeys_existing_task_format(b: Backend) {
    for bytes in [65_536, 65_537] {
        let s = b.open();
        let before = state(s.as_ref(), "p").await;
        let physical = tables(&b);
        let goal = id(bytes, true);
        let mut task = contract::task(&format!("goal-task-{bytes}"));
        task.goal_id = Some(goal.clone());
        let created = s
            .transaction(owner("p"), Lane::Entities, move |u| {
                u.create(Entity::Task(Box::new(task)))
            })
            .await;
        // All adapters share the existing Task key validation, before N5.
        if bytes == 65_537 {
            assert!(matches!(created, Err(StoreError::Unrepresentable)));
            assert_eq!(state(s.as_ref(), "p").await, before);
            assert_eq!(tables(&b), physical);
            drop(s);
            assert_eq!(state(b.open().as_ref(), "p").await, before);
            continue;
        }
        let row = created.unwrap();
        let Entity::Task(task) = row.entity else {
            panic!("not task")
        };
        let mut f = claimed(s.as_ref(), &format!("goal-run-{bytes}"), &task.id).await;
        let mut next = (*task).clone();
        // The result must keep the stored goal, even when the next task clears it.
        next.goal_id = None;
        f.task = Some(TaskFinish {
            next,
            expected: row.revision,
        });
        assert!(matches!(
            finish(s.as_ref(), &f).await.unwrap(),
            FinishOutcome::Finished(_)
        ));
        drop(s);
        assert_eq!(
            b.open()
                .read(owner("p"))
                .await
                .unwrap()
                .read_run_result(&f.run)
                .await
                .unwrap(),
            f.result
        );
        if let Backend::Sqlite { data, .. } = &b {
            use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
            let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
            let stored: String = conn
                .query_row(
                    "SELECT goal_id FROM results WHERE project_id='p' AND run_id=?1",
                    [&f.run],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(stored, goal);
        }
    }
}

pub async fn finish_result_id_bound_preserves_intent_precedence(b: Backend) {
    let s = b.open();
    let mut f = claimed(s.as_ref(), &id(65_537, true), &id(65_537, false)).await;
    f.remove_workspace = true;
    let before = state(s.as_ref(), "p").await;
    let physical = tables(&b);
    assert!(matches!(
        finish(s.as_ref(), &f).await,
        Err(StoreError::InvalidIntent(_))
    ));
    assert_eq!(state(s.as_ref(), "p").await, before);
    assert_eq!(tables(&b), physical);
    drop(s);
    assert_eq!(state(b.open().as_ref(), "p").await, before);
}

pub async fn finish_result_id_bound_does_not_bound_agent_or_lineage(b: Backend) {
    b.restore(&id(65_537, true)).await;
    let s = b.open();
    let f = claimed_by(s.as_ref(), "long-other-ids", "t", &id(65_537, false)).await;
    assert!(matches!(
        finish(s.as_ref(), &f).await.unwrap(),
        FinishOutcome::Finished(_)
    ));
    drop(s);
    let s = b.open();
    let after = state(s.as_ref(), "p").await;
    assert_eq!(stored_run(&after, &f.run).agent_id, id(65_537, false));
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_run_result(&f.run)
            .await
            .unwrap(),
        f.result
    );
}
