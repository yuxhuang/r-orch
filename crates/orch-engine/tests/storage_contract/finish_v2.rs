//! R36's thirteen shared cases. All observations use the public storage port.
use finish_backends::Backend;
use orch_core::{
    RunUsage,
    store::{
        finish::*,
        intents::{Intent, IntentPayload},
        leases::*,
        retries::Retry,
        *,
    },
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};

fn owner(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}
fn run(id: &str, task: &str, agent: &str) -> orch_domain::Run {
    let mut run = contract::run(id, contract::STAMP);
    run.task_id = task.into();
    run.agent_id = agent.into();
    run.status = RunStatus::Running;
    run
}
fn usage() -> RunUsage {
    RunUsage {
        tokens_input: Some(7),
        tokens_output: Some(0),
        tokens_reasoning: None,
        tokens_cache_read: Some(3),
        tokens_cache_write: None,
        model: Some("model".into()),
        adapter_version: Some("cli 1".into()),
    }
}
fn retry(task: &str) -> Retry {
    Retry {
        task: task.into(),
        attempt: 1,
        due_at: 500,
        error: "complete diagnostic".into(),
    }
}
async fn seed(storage: &dyn Storage, id: &str, task: &str, agent: &str) -> RunFinish {
    let (id, task, agent) = (id.to_owned(), task.to_owned(), agent.to_owned());
    storage
        .transaction(owner("p"), Lane::Entities, move |u| {
            let mut next_task = contract::task(&task);
            next_task.status = TaskStatus::InProgress;
            let tr = match u.get(EntityKind::Task, &task)? {
                Some(r) => r,
                None => u.create(Entity::Task(Box::new(next_task.clone())))?,
            };
            let mut next_agent = contract::agent(&agent);
            next_agent.status = AgentStatus::Running;
            let ar = match u.get(EntityKind::Agent, &agent)? {
                Some(r) => r,
                None => u.create(Entity::Agent(Box::new(next_agent.clone())))?,
            };
            let ClaimedRunOutcome::Granted { lease, .. } =
                u.allocate_claimed_run(run(&id, &task, &agent), 10)?
            else {
                panic!("fresh allocation held")
            };
            next_task.status = TaskStatus::Retrying;
            next_agent.status = AgentStatus::Idle;
            Ok(RunFinish {
                run: id,
                lineage: lease.lineage,
                epoch: lease.epoch,
                outcome: RunOutcome {
                    status: RunStatus::Failed,
                    finished_at: "2026-01-02T00:00:00.000Z".into(),
                    error: Some("failure".into()),
                    error_kind: None,
                    tokens: Some(orch_domain::create_token_usage(20, 10, None)),
                },
                usage: usage(),
                result: Some(RunResult {
                    summary: "summary".into(),
                }),
                task: Some(TaskFinish {
                    next: next_task,
                    expected: tr.revision,
                }),
                agent: Some(AgentFinish {
                    next: next_agent,
                    expected: ar.revision,
                }),
                retry: Some(retry(&task)),
                totals: TotalsDelta {
                    runs: 1,
                    tasks_failed: 1,
                    runtime_ms: 42,
                    tokens_input: Some(7),
                    tokens_output: Some(0),
                    ..Default::default()
                },
                remove_workspace: true,
            })
        })
        .await
        .unwrap()
}
async fn finish(storage: &dyn Storage, request: &RunFinish) -> Result<FinishOutcome> {
    let request = request.clone();
    storage
        .transaction(owner("p"), Lane::Entities, move |u| {
            u.finish_run(&request, 100)
        })
        .await
}
async fn release(storage: &dyn Storage, f: &RunFinish) {
    let f = f.clone();
    storage
        .transaction(owner("p"), Lane::Entities, move |u| {
            u.release_lease(&f.task.as_ref().unwrap().next.id, &f.lineage, f.epoch)?;
            Ok(())
        })
        .await
        .unwrap();
}
async fn standalone(storage: &dyn Storage, f: &RunFinish, agent: &str) -> Lease {
    let new = NewLease {
        task: f.task.as_ref().unwrap().next.id.clone(),
        agent: agent.into(),
        run: f.run.clone(),
    };
    storage
        .transaction(owner("p"), Lane::Entities, move |u| {
            let ClaimOutcome::Granted(l) = u.claim_lease(&new, 20)? else {
                panic!("standalone claim held")
            };
            Ok(l)
        })
        .await
        .unwrap()
}
// Enumerate all entity families, not just the entities expected to change. The
// auxiliary collections include every row created by this bounded fixture.
#[derive(Debug, PartialEq)]
struct State {
    entities: Vec<Record>,
    leases: Vec<Lease>,
    retries: Vec<Retry>,
    intents: Vec<Intent>,
    usage: Vec<(String, Option<RunUsage>)>,
    results: Vec<(String, Option<RunResult>)>,
    totals: ProjectTotals,
}
async fn state(storage: &dyn Storage, project: &str) -> State {
    let s = storage.read(owner(project)).await.unwrap();
    let mut entities = vec![];
    for filter in [
        Filter::Tasks {
            status: None,
            goal: None,
        },
        Filter::Goals { status: None },
        Filter::Agents,
        Filter::Teams,
        Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        },
        Filter::Messages {
            recipient: None,
            participant: None,
        },
        Filter::Context { live_at: None },
        Filter::Config,
        Filter::Templates,
    ] {
        let mut page = PageRequest {
            limit: 1000,
            sort: Sort::Id,
            ..Default::default()
        };
        loop {
            let rows = s.list(&filter, &page).await.unwrap();
            entities.extend(rows.items);
            page.cursor = rows.next_cursor;
            if page.cursor.is_none() {
                break;
            }
        }
    }
    let mut usages = vec![];
    let mut results = vec![];
    for record in &entities {
        if let Entity::Run(run) = &record.entity {
            usages.push((run.id.clone(), s.read_run_usage(&run.id).await.unwrap()));
            results.push((run.id.clone(), s.read_run_result(&run.id).await.unwrap()));
        }
    }
    let mut retries = vec![];
    let mut cursor = None;
    loop {
        let page = s.read_retries(cursor.as_ref(), 1000).await.unwrap();
        retries.extend(page.rows);
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    // Intent ids are monotonic and this fixture never deletes a row. Read each
    // id (including completed intents), rather than only the pending subset.
    let mut intents = vec![];
    for id in 1.. {
        match s.read_intent(id).await.unwrap() {
            Some(row) => intents.push(row),
            None => break,
        }
    }
    State {
        entities,
        leases: s.read_leases().await.unwrap(),
        retries,
        intents,
        usage: usages,
        results,
        totals: s.read_totals().await.unwrap(),
    }
}
fn unit_state(u: &dyn UnitOfWork) -> Result<State> {
    let mut entities = vec![];
    for filter in [
        Filter::Tasks {
            status: None,
            goal: None,
        },
        Filter::Goals { status: None },
        Filter::Agents,
        Filter::Teams,
        Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        },
        Filter::Messages {
            recipient: None,
            participant: None,
        },
        Filter::Context { live_at: None },
        Filter::Config,
        Filter::Templates,
    ] {
        let mut page = PageRequest {
            limit: 1000,
            sort: Sort::Id,
            ..Default::default()
        };
        loop {
            let rows = u.list(&filter, &page)?;
            entities.extend(rows.items);
            page.cursor = rows.next_cursor;
            if page.cursor.is_none() {
                break;
            }
        }
    }
    let mut usages = vec![];
    let mut results = vec![];
    for record in &entities {
        if let Entity::Run(run) = &record.entity {
            usages.push((run.id.clone(), u.get_run_usage(&run.id)?));
            results.push((run.id.clone(), u.get_run_result(&run.id)?));
        }
    }
    let mut retries = vec![];
    let mut cursor = None;
    loop {
        let page = u.list_retries(cursor.as_ref(), 1000)?;
        retries.extend(page.rows);
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    // Intent ids are monotonic and this fixture never deletes a row. Read each
    // id (including completed intents), rather than only the pending subset.
    let mut intents = vec![];
    for id in 1.. {
        match u.get_intent(id)? {
            Some(row) => intents.push(row),
            None => break,
        }
    }
    Ok(State {
        entities,
        leases: u.list_leases()?,
        retries,
        intents,
        usage: usages,
        results,
        totals: u.get_totals()?,
    })
}

fn record<'a>(state: &'a State, kind: EntityKind, id: &str) -> &'a Record {
    state
        .entities
        .iter()
        .find(|r| r.entity.kind() == kind && r.entity.id() == id)
        .unwrap()
}
fn stored_run<'a>(state: &'a State, id: &str) -> &'a orch_domain::Run {
    let Entity::Run(run) = &record(state, EntityKind::Run, id).entity else {
        panic!("not run")
    };
    run
}
fn only_run_changed(mut before: State, after: State, id: &str) {
    let changed = record(&after, EntityKind::Run, id).clone();
    *before
        .entities
        .iter_mut()
        .find(|r| r.entity.kind() == EntityKind::Run && r.entity.id() == id)
        .unwrap() = changed;
    let usage = after
        .usage
        .iter()
        .find(|(run, _)| run == id)
        .unwrap()
        .clone();
    *before.usage.iter_mut().find(|(run, _)| run == id).unwrap() = usage;
    assert_eq!(before, after);
}

pub async fn finish_matching_claim_commits_every_part_together(b: Backend) {
    let s = b.open();
    let f = seed(s.as_ref(), "r", "t", "a").await;
    s.transaction(owner("p"), Lane::Entities, |u| {
        u.create(Entity::Agent(Box::new(contract::agent("z"))))?;
        Ok(())
    })
    .await
    .unwrap();
    let before = state(s.as_ref(), "p").await;
    let request = f.clone();
    let outcome = s
        .transaction(owner("p"), Lane::Entities, move |u| {
            let out = u.finish_run(&request, 100)?;
            assert_eq!(u.get_run_usage("r")?, Some(request.usage.clone()));
            assert_eq!(u.get_run_result("r")?, request.result);
            assert_eq!(u.get_totals()?.runs, 1);
            Ok(out)
        })
        .await
        .unwrap();
    let FinishOutcome::Finished(out) = outcome else {
        panic!("expected whole finish")
    };
    let after = state(s.as_ref(), "p").await;
    assert_eq!(out.run, *record(&after, EntityKind::Run, "r"));
    assert_eq!(
        out.task.as_ref(),
        Some(record(&after, EntityKind::Task, "t"))
    );
    assert_eq!(
        out.agent.as_ref(),
        Some(record(&after, EntityKind::Agent, "a"))
    );
    assert_eq!(
        record(&after, EntityKind::Task, "t").entity,
        Entity::Task(Box::new(f.task.as_ref().unwrap().next.clone()))
    );
    assert_eq!(
        record(&after, EntityKind::Agent, "a").entity,
        Entity::Agent(Box::new(f.agent.as_ref().unwrap().next.clone()))
    );
    assert_eq!(out.released, before.leases[0]);
    assert_eq!(out.retry, RetryDisposition::Stored);
    assert_eq!(out.workspace_intent.as_ref(), after.intents.first());
    assert_eq!(
        record(&after, EntityKind::Run, "r").revision.get(),
        record(&before, EntityKind::Run, "r").revision.get() + 1
    );
    assert_eq!(
        record(&after, EntityKind::Task, "t").revision.get(),
        record(&before, EntityKind::Task, "t").revision.get() + 1
    );
    assert_eq!(
        record(&after, EntityKind::Agent, "a").revision.get(),
        record(&before, EntityKind::Agent, "a").revision.get() + 2
    );
    assert_eq!(
        record(&after, EntityKind::Run, "r").position,
        record(&before, EntityKind::Run, "r").position
    );
    assert!(
        record(&after, EntityKind::Agent, "a").position
            > record(&after, EntityKind::Agent, "z").position
    );
    let mut expected = stored_run(&before, "r").clone();
    expected.status = f.outcome.status;
    expected.finished_at = Some(f.outcome.finished_at);
    expected.error = f.outcome.error;
    expected.error_kind = f.outcome.error_kind;
    expected.tokens = f.outcome.tokens;
    assert_eq!(stored_run(&after, "r"), &expected);
    assert_eq!(after.usage, vec![("r".into(), Some(f.usage))]);
    assert_eq!(after.results, vec![("r".into(), f.result)]);
    assert_eq!(after.retries, vec![f.retry.unwrap()]);
    assert!(after.leases.is_empty());
    assert_eq!(
        after.intents[0].payload,
        IntentPayload::WorkspaceRemove { task: "t".into() }
    );
    assert_eq!(after.intents[0].created_at, 100);
    assert_eq!(
        after.totals,
        ProjectTotals {
            runs: 1,
            tasks_failed: 1,
            runtime_ms: 42,
            tokens_input: Some(7),
            tokens_output: Some(0),
            ..Default::default()
        }
    );
}

pub async fn finish_caught_failure_restores_every_part(b: Backend) {
    let s = b.open();
    let f = seed(s.as_ref(), "r", "t", "a").await;
    let before = state(s.as_ref(), "p").await;
    for caught in [true, false] {
        let mut bad = f.clone();
        bad.agent.as_mut().unwrap().expected = Revision::ONE.next().unwrap();
        let result = s
            .transaction(owner("p"), Lane::Entities, move |u| {
                let error = u.finish_run(&bad, 100).unwrap_err();
                assert!(matches!(
                    error,
                    StoreError::StaleRevision {
                        kind: EntityKind::Agent,
                        ..
                    }
                ));
                if caught { Ok(()) } else { Err(error) }
            })
            .await;
        assert_eq!(result.is_ok(), caught);
        assert_eq!(state(s.as_ref(), "p").await, before);
    }
    // Totals are step 8, after the run/usage/result/task/retry/agent/release.
    // A value above the signed storage ceiling forces an actual late failure.
    for caught in [true, false] {
        let mut bad = f.clone();
        bad.totals.runtime_ms = i64::MAX as u64 + 1;
        let result = s
            .transaction(owner("p"), Lane::Entities, move |u| {
                let error = u.finish_run(&bad, 100).unwrap_err();
                assert!(matches!(error, StoreError::CounterExhausted));
                if caught {
                    u.create(Entity::Config(ConfigEntry {
                        key: "unrelated".into(),
                        value: "committed".into(),
                    }))?;
                    Ok(())
                } else {
                    Err(error)
                }
            })
            .await;
        assert_eq!(result.is_ok(), caught);
        let mut actual = state(s.as_ref(), "p").await;
        if caught {
            let i = actual
                .entities
                .iter()
                .position(|r| r.entity.kind() == EntityKind::Config && r.entity.id() == "unrelated")
                .unwrap();
            assert_eq!(
                actual.entities.remove(i).entity,
                Entity::Config(ConfigEntry {
                    key: "unrelated".into(),
                    value: "committed".into()
                })
            );
            s.transaction(owner("p"), Lane::Entities, |u| {
                u.delete(EntityKind::Config, "unrelated", Revision::ONE)
            })
            .await
            .unwrap();
        }
        assert_eq!(actual, before);
    }
}

pub async fn finish_stale_epoch_changes_only_the_run(b: Backend) {
    let s = b.open();
    let f = seed(s.as_ref(), "old", "t", "a").await;
    release(s.as_ref(), &f).await;
    let _new = seed(s.as_ref(), "new", "t", "a").await;
    let before = state(s.as_ref(), "p").await;
    let mut stale = f.clone();
    // These intentionally disagree: the stale path ignores entity revisions.
    stale.task.as_mut().unwrap().expected = Revision::ONE.next().unwrap();
    stale.agent.as_mut().unwrap().expected = Revision::ONE.next().unwrap();
    let FinishOutcome::RunOnly {
        run,
        wrote: RunOnlyWrite::Outcome,
    } = finish(s.as_ref(), &stale).await.unwrap()
    else {
        panic!("expected stale outcome")
    };
    let after = state(s.as_ref(), "p").await;
    assert_eq!(run, *record(&after, EntityKind::Run, "old"));
    assert_eq!(stored_run(&after, "old").status, RunStatus::Failed);
    assert_eq!(
        after.usage.iter().find(|(id, _)| id == "old").unwrap().1,
        Some(f.usage)
    );
    only_run_changed(before, after, "old");
}

pub async fn finish_earlier_lineage_changes_nothing(b: Backend) {
    for already_finished in [false, true] {
        let s = b.open();
        let id = if already_finished {
            "finished"
        } else {
            "unfinished"
        };
        let f = seed(s.as_ref(), id, id, id).await;
        if already_finished {
            finish(s.as_ref(), &f).await.unwrap();
        }
        b.restore("restored").await;
        let before = state(s.as_ref(), "p").await;
        assert_eq!(
            finish(s.as_ref(), &f).await.unwrap(),
            FinishOutcome::Refused(FinishRefusal::EarlierLineage)
        );
        assert_eq!(state(s.as_ref(), "p").await, before);
        drop(s);
        let reopened = b.open();
        assert_eq!(
            finish(reopened.as_ref(), &f).await.unwrap(),
            FinishOutcome::Refused(FinishRefusal::EarlierLineage)
        );
        assert_eq!(state(reopened.as_ref(), "p").await, before);
        // Give the next allocation a different old lineage to restore away.
        b.restore("next-old").await;
    }
}

pub async fn finish_replay_changes_nothing(b: Backend) {
    let s = b.open();
    let f = seed(s.as_ref(), "r", "t", "a").await;
    let request = f.clone();
    s.transaction(owner("p"), Lane::Entities, move |u| {
        assert!(matches!(
            u.finish_run(&request, 100)?,
            FinishOutcome::Finished(_)
        ));
        let first = unit_state(u)?;
        assert!(matches!(
            u.finish_run(&request, 101)?,
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Nothing,
                ..
            }
        ));
        assert_eq!(unit_state(u)?, first);
        Ok(())
    })
    .await
    .unwrap();
    let before = state(s.as_ref(), "p").await;
    assert!(matches!(
        finish(s.as_ref(), &f).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Nothing,
            ..
        }
    ));
    assert_eq!(state(s.as_ref(), "p").await, before);
    drop(s);
    let reopened = b.open();
    assert!(matches!(
        finish(reopened.as_ref(), &f).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Nothing,
            ..
        }
    ));
    assert_eq!(state(reopened.as_ref(), "p").await, before);
}

async fn end_elsewhere(s: &dyn Storage, f: &RunFinish, release_lease: bool) {
    let f = f.clone();
    s.transaction(owner("p"), Lane::Entities, move |u| {
        let row = u.get(EntityKind::Run, &f.run)?.unwrap();
        let Entity::Run(mut run) = row.entity else {
            panic!("not run")
        };
        run.status = RunStatus::Cancelled;
        run.finished_at = Some("2026-01-01T01:00:00.000Z".into());
        run.error = Some("another writer".into());
        u.update(Entity::Run(run), row.revision)?;
        if release_lease {
            u.release_lease(&f.task.as_ref().unwrap().next.id, &f.lineage, f.epoch)?;
        }
        Ok(())
    })
    .await
    .unwrap();
}

pub async fn finish_after_another_path_ended_the_run_fills_unknown_usage_only(b: Backend) {
    let s = b.open();
    let mut f = seed(s.as_ref(), "r", "t", "a").await;
    end_elsewhere(s.as_ref(), &f, true).await;
    f.usage = RunUsage {
        tokens_input: Some(0),
        model: Some("first".into()),
        ..Default::default()
    };
    let before = state(s.as_ref(), "p").await;
    assert!(matches!(
        finish(s.as_ref(), &f).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Usage,
            ..
        }
    ));
    let after = state(s.as_ref(), "p").await;
    assert_eq!(stored_run(&after, "r"), stored_run(&before, "r"));
    assert_eq!(
        record(&after, EntityKind::Run, "r").revision.get(),
        record(&before, EntityKind::Run, "r").revision.get() + 1
    );
    only_run_changed(before, after, "r");
    let before = state(s.as_ref(), "p").await;
    f.usage = RunUsage {
        tokens_input: Some(99),
        tokens_output: Some(8),
        model: Some("replaced".into()),
        ..Default::default()
    };
    assert!(matches!(
        finish(s.as_ref(), &f).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Usage,
            ..
        }
    ));
    let after = state(s.as_ref(), "p").await;
    assert_eq!(
        after.usage[0].1,
        Some(RunUsage {
            tokens_input: Some(0),
            tokens_output: Some(8),
            model: Some("first".into()),
            ..Default::default()
        })
    );
    only_run_changed(before, after, "r");
    let before = state(s.as_ref(), "p").await;
    assert!(matches!(
        finish(s.as_ref(), &f).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Nothing,
            ..
        }
    ));
    assert_eq!(state(s.as_ref(), "p").await, before);
}

pub async fn finish_refuses_task_and_worker_principals_and_other_projects(b: Backend) {
    let s = b.open();
    let f = seed(s.as_ref(), "r", "t", "a").await;
    let before = state(s.as_ref(), "p").await;
    for principal in [
        Principal::Task {
            identity: "task".into(),
            task: "t".into(),
            run: "r".into(),
            lineage: f.lineage.clone(),
            epoch: f.epoch,
        },
        Principal::Worker {
            identity: "worker".into(),
        },
    ] {
        // Owner check precedes even malformed input.
        for malformed in [false, true] {
            let mut request = f.clone();
            if malformed {
                request.outcome.status = RunStatus::Running;
            }
            let out = s
                .transaction(
                    Caller {
                        project: "p".into(),
                        principal: principal.clone(),
                    },
                    Lane::Entities,
                    move |u| u.finish_run(&request, 100),
                )
                .await
                .unwrap();
            assert_eq!(out, FinishOutcome::Refused(FinishRefusal::NotSupervisor));
            assert_eq!(state(s.as_ref(), "p").await, before);
        }
    }
    let other = state(s.as_ref(), "other").await;
    let request = f.clone();
    assert_eq!(
        s.transaction(owner("other"), Lane::Entities, move |u| u
            .finish_run(&request, 100))
            .await
            .unwrap(),
        FinishOutcome::Refused(FinishRefusal::UnknownRun)
    );
    assert_eq!(state(s.as_ref(), "other").await, other);
    assert_eq!(state(s.as_ref(), "p").await, before);
}

async fn refuses_unchanged(s: &dyn Storage, f: &RunFinish, refusal: FinishRefusal) {
    let before = state(s, "p").await;
    assert_eq!(finish(s, f).await.unwrap(), FinishOutcome::Refused(refusal));
    assert_eq!(state(s, "p").await, before);
}

pub async fn finish_judges_a_token_by_the_lease_then_by_the_claim(b: Backend) {
    let s = b.open();
    let f = seed(s.as_ref(), "original", "t", "a").await;
    let mut wrong = f.clone();
    wrong.epoch += 100;
    refuses_unchanged(s.as_ref(), &wrong, FinishRefusal::NotTheClaim).await;
    wrong.run = "unknown".into();
    refuses_unchanged(s.as_ref(), &wrong, FinishRefusal::UnknownRun).await;
    // Ordinary create and a standalone lease never constitute an allocation.
    s.transaction(owner("p"), Lane::Entities, |u| {
        u.create(Entity::Run(Box::new(run("unbound", "plain", "plain"))))?;
        Ok(())
    })
    .await
    .unwrap();
    let mut unbound = f.clone();
    unbound.run = "unbound".into();
    refuses_unchanged(s.as_ref(), &unbound, FinishRefusal::NotTheClaim).await;
    let unbound_lease = s
        .transaction(owner("p"), Lane::Entities, |u| {
            u.claim_lease(
                &NewLease {
                    task: "plain".into(),
                    agent: "plain".into(),
                    run: "unbound".into(),
                },
                20,
            )
        })
        .await
        .unwrap();
    let ClaimOutcome::Granted(lease) = unbound_lease else {
        panic!("held")
    };
    unbound.epoch = lease.epoch;
    unbound.lineage = lease.lineage;
    refuses_unchanged(s.as_ref(), &unbound, FinishRefusal::NotTheClaim).await;
    release(s.as_ref(), &f).await;
    // Both token delivery orders on an unfinished run with a second lease.
    for old_first in [true, false] {
        let tag = if old_first { "old-first" } else { "new-first" };
        let mut old = seed(s.as_ref(), tag, tag, tag).await;
        release(s.as_ref(), &old).await;
        let newer = standalone(s.as_ref(), &old, tag).await;
        let mut current = old.clone();
        current.epoch = newer.epoch;
        assert!(current.epoch > old.epoch);
        if old_first {
            old.usage = RunUsage {
                tokens_input: Some(0),
                ..Default::default()
            };
            let before = state(s.as_ref(), "p").await;
            assert!(matches!(
                finish(s.as_ref(), &old).await.unwrap(),
                FinishOutcome::RunOnly {
                    wrote: RunOnlyWrite::Usage,
                    ..
                }
            ));
            let after = state(s.as_ref(), "p").await;
            assert_eq!(stored_run(&after, tag).status, RunStatus::Running);
            only_run_changed(before, after, tag);
        }
        assert!(matches!(
            finish(s.as_ref(), &current).await.unwrap(),
            FinishOutcome::Finished(_)
        ));
        refuses_unchanged(s.as_ref(), &current, FinishRefusal::NotTheClaim).await;
        let before = state(s.as_ref(), "p").await;
        assert!(matches!(
            finish(s.as_ref(), &old).await.unwrap(),
            FinishOutcome::RunOnly {
                wrote: RunOnlyWrite::Nothing,
                ..
            }
        ));
        assert_eq!(state(s.as_ref(), "p").await, before);
        if old_first {
            assert_eq!(
                before
                    .usage
                    .iter()
                    .find(|(id, _)| id == tag)
                    .unwrap()
                    .1
                    .as_ref()
                    .unwrap()
                    .tokens_input,
                Some(0)
            );
        }
    }
    // A second lease of a finished run releases, without repeating any effect.
    let done = seed(s.as_ref(), "done", "done", "done").await;
    finish(s.as_ref(), &done).await.unwrap();
    let second = standalone(s.as_ref(), &done, "done").await;
    let mut delivered = done.clone();
    delivered.epoch = second.epoch;
    delivered.task = None;
    delivered.agent = None;
    delivered.retry = None;
    let mut before = state(s.as_ref(), "p").await;
    assert!(
        matches!(finish(s.as_ref(), &delivered).await.unwrap(), FinishOutcome::ReleasedOnly { wrote: RunOnlyWrite::Nothing, released, .. } if released == second)
    );
    before.leases.retain(|l| l != &second);
    assert_eq!(state(s.as_ref(), "p").await, before);
    refuses_unchanged(s.as_ref(), &delivered, FinishRefusal::NotTheClaim).await;
    // A lease for another agent isn't the claim's fence.
    let own = seed(s.as_ref(), "alien", "alien", "owner-agent").await;
    release(s.as_ref(), &own).await;
    let alien = standalone(s.as_ref(), &own, "other-agent").await;
    let mut alien_request = own.clone();
    alien_request.epoch = alien.epoch;
    refuses_unchanged(s.as_ref(), &alien_request, FinishRefusal::NotTheClaim).await;
    let before = state(s.as_ref(), "p").await;
    assert!(matches!(
        finish(s.as_ref(), &own).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Outcome,
            ..
        }
    ));
    let after = state(s.as_ref(), "p").await;
    assert_eq!(stored_run(&after, "alien").status, RunStatus::Failed);
    only_run_changed(before, after, "alien");
    // Another writer can end a run without ending its live fence.
    let live = seed(s.as_ref(), "ended", "ended", "ended").await;
    end_elsewhere(s.as_ref(), &live, false).await;
    let mut before = state(s.as_ref(), "p").await;
    assert!(matches!(
        finish(s.as_ref(), &live).await.unwrap(),
        FinishOutcome::ReleasedOnly {
            wrote: RunOnlyWrite::Usage,
            ..
        }
    ));
    let after = state(s.as_ref(), "p").await;
    before.leases.retain(|l| l.run != "ended");
    assert_eq!(stored_run(&after, "ended").status, RunStatus::Cancelled);
    only_run_changed(before, after, "ended");
}

pub async fn finish_keeps_unknown_usage_distinct_from_zero(b: Backend) {
    let s = b.open();
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_run_usage("absent")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_run_result("absent")
            .await
            .unwrap(),
        None
    );
    for field in 0..7 {
        for value in 0..3 {
            let id = format!("u-{field}-{value}");
            let mut f = seed(s.as_ref(), &id, &id, &id).await;
            let initial = s.read(owner("p")).await.unwrap();
            assert_eq!(
                initial.read_run_usage(&id).await.unwrap(),
                Some(RunUsage::default())
            );
            let mut u = RunUsage::default();
            let count = match value {
                0 => None,
                1 => Some(0),
                _ => Some(19),
            };
            let text = match value {
                0 => None,
                1 => Some(String::new()),
                _ => Some("observed".into()),
            };
            match field {
                0 => u.tokens_input = count,
                1 => u.tokens_output = count,
                2 => u.tokens_reasoning = count,
                3 => u.tokens_cache_read = count,
                4 => u.tokens_cache_write = count,
                5 => u.model = text,
                _ => u.adapter_version = text,
            }
            f.usage = u.clone();
            finish(s.as_ref(), &f).await.unwrap();
            assert_eq!(
                s.read(owner("p"))
                    .await
                    .unwrap()
                    .read_run_usage(&id)
                    .await
                    .unwrap(),
                Some(u.clone())
            );
            let reopened = b.open();
            assert_eq!(
                reopened
                    .read(owner("p"))
                    .await
                    .unwrap()
                    .read_run_usage(&id)
                    .await
                    .unwrap(),
                Some(u)
            );
        }
    }
    let mut known = seed(s.as_ref(), "all-known", "all-known", "all-known").await;
    known.usage = RunUsage {
        tokens_input: Some(0),
        tokens_output: Some(2),
        tokens_reasoning: Some(3),
        tokens_cache_read: Some(4),
        tokens_cache_write: Some(0),
        model: Some(String::new()),
        adapter_version: Some("v1".into()),
    };
    finish(s.as_ref(), &known).await.unwrap();
    let before = state(s.as_ref(), "p").await;
    known.usage = RunUsage {
        tokens_input: Some(99),
        tokens_output: Some(99),
        tokens_reasoning: Some(99),
        tokens_cache_read: Some(99),
        tokens_cache_write: Some(99),
        model: Some("later".into()),
        adapter_version: Some("v2".into()),
    };
    assert!(matches!(
        finish(s.as_ref(), &known).await.unwrap(),
        FinishOutcome::RunOnly {
            wrote: RunOnlyWrite::Nothing,
            ..
        }
    ));
    assert_eq!(state(s.as_ref(), "p").await, before);
    let mut f = seed(s.as_ref(), "mixed", "mixed", "mixed").await;
    f.usage = usage();
    finish(s.as_ref(), &f).await.unwrap();
    // G1: ordinary update and move must preserve independent counts, even
    // when the legacy tokens deliberately disagree with the observations.
    s.transaction(owner("p"), Lane::Entities, |u| {
        let r = u.get(EntityKind::Run, "mixed")?.unwrap();
        let Entity::Run(mut run) = r.entity else {
            panic!("not run")
        };
        run.tokens = Some(orch_domain::create_token_usage(111, 222, None));
        let r = u.update(Entity::Run(run), r.revision)?;
        let r = u.move_to_end(EntityKind::Run, "mixed", r.revision)?;
        assert_eq!(u.get_run_usage("mixed")?, Some(usage()));
        assert_eq!(r.entity.kind(), EntityKind::Run);
        Ok(())
    })
    .await
    .unwrap();
    let before = state(s.as_ref(), "p").await;
    drop(s);
    let reopened = b.open();
    assert_eq!(state(reopened.as_ref(), "p").await, before);
    assert_eq!(
        reopened
            .read(owner("p"))
            .await
            .unwrap()
            .read_run_usage("mixed")
            .await
            .unwrap(),
        Some(usage())
    );
}

pub async fn finish_retry_is_first_wins_and_needs_a_retrying_task(b: Backend) {
    let s = b.open();
    let mut f = seed(s.as_ref(), "r", "t", "a").await;
    let prior = Retry {
        attempt: 4,
        due_at: 9000,
        error: "first failure".into(),
        ..retry("t")
    };
    let stored = prior.clone();
    s.transaction(owner("p"), Lane::Entities, move |u| u.put_retry(&stored))
        .await
        .unwrap();
    let before = state(s.as_ref(), "p").await;
    for shape in 0..4 {
        let mut bad = f.clone();
        match shape {
            0 => bad.retry = None,
            1 => bad.task.as_mut().unwrap().next.status = TaskStatus::Done,
            2 => bad.task = None,
            _ => bad.retry.as_mut().unwrap().task = "other".into(),
        }
        assert!(matches!(
            finish(s.as_ref(), &bad).await,
            Err(StoreError::InvalidFinish(_))
        ));
        assert_eq!(state(s.as_ref(), "p").await, before);
    }
    // A later diagnostic, deadline and attempt cannot replace the first row.
    f.retry.as_mut().unwrap().error = "later failure".into();
    let FinishOutcome::Finished(out) = finish(s.as_ref(), &f).await.unwrap() else {
        panic!("not finished")
    };
    assert_eq!(out.retry, RetryDisposition::Kept(prior.clone()));
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_retry("t")
            .await
            .unwrap(),
        Some(prior)
    );
    let mut no_retry = seed(s.as_ref(), "plain", "plain", "plain").await;
    no_retry.retry = None;
    no_retry.task.as_mut().unwrap().next.status = TaskStatus::Done;
    let FinishOutcome::Finished(out) = finish(s.as_ref(), &no_retry).await.unwrap() else {
        panic!("not finished")
    };
    assert_eq!(out.retry, RetryDisposition::None);
}

pub async fn finish_totals_add_once_and_keep_unreported_tokens_absent(b: Backend) {
    let s = b.open();
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_totals()
            .await
            .unwrap(),
        ProjectTotals::default()
    );
    let mut first = seed(s.as_ref(), "one", "one", "one").await;
    first.totals = TotalsDelta {
        runs: 1,
        tasks_completed: 2,
        tasks_failed: 3,
        runtime_ms: 4,
        tokens_input: Some(0),
        tokens_reasoning: Some(5),
        tokens_cache_write: Some(6),
        ..Default::default()
    };
    finish(s.as_ref(), &first).await.unwrap();
    let before = state(s.as_ref(), "p").await;
    assert_eq!(
        before.totals,
        ProjectTotals {
            runs: 1,
            tasks_completed: 2,
            tasks_failed: 3,
            runtime_ms: 4,
            tokens_input: Some(0),
            tokens_reasoning: Some(5),
            tokens_cache_write: Some(6),
            ..Default::default()
        }
    );
    finish(s.as_ref(), &first).await.unwrap();
    assert_eq!(state(s.as_ref(), "p").await, before);
    let mut second = seed(s.as_ref(), "two", "two", "two").await;
    second.totals = TotalsDelta {
        runs: 6,
        tasks_completed: 7,
        tasks_failed: 8,
        runtime_ms: 9,
        tokens_input: Some(10),
        tokens_output: Some(0),
        tokens_cache_read: Some(2),
        tokens_cache_write: Some(7),
        ..Default::default()
    };
    finish(s.as_ref(), &second).await.unwrap();
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_totals()
            .await
            .unwrap(),
        ProjectTotals {
            runs: 7,
            tasks_completed: 9,
            tasks_failed: 11,
            runtime_ms: 13,
            tokens_input: Some(10),
            tokens_output: Some(0),
            tokens_reasoning: Some(5),
            tokens_cache_read: Some(2),
            tokens_cache_write: Some(13),
        }
    );
    let mut ceiling = seed(s.as_ref(), "ceiling", "ceiling", "ceiling").await;
    ceiling.totals = TotalsDelta {
        runs: i64::MAX as u64 - 7,
        ..Default::default()
    };
    finish(s.as_ref(), &ceiling).await.unwrap();
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_totals()
            .await
            .unwrap()
            .runs,
        i64::MAX as u64
    );
    let mut overflow = seed(s.as_ref(), "overflow", "overflow", "overflow").await;
    overflow.totals = TotalsDelta {
        runs: 1,
        ..Default::default()
    };
    let before = state(s.as_ref(), "p").await;
    assert!(matches!(
        finish(s.as_ref(), &overflow).await,
        Err(StoreError::CounterExhausted)
    ));
    assert_eq!(state(s.as_ref(), "p").await, before);
}

pub async fn finish_refuses_a_malformed_request_before_any_write(b: Backend) {
    let s = b.open();
    let f = seed(s.as_ref(), "r", "t", "a").await;
    for shape in 0..16 {
        let mut bad = f.clone();
        match shape {
            0 => bad.outcome.status = RunStatus::Preparing,
            1 => bad.outcome.status = RunStatus::Running,
            2 => bad.retry = None,
            3 => bad.task = None,
            4 => bad.task.as_mut().unwrap().next.status = TaskStatus::Done,
            5 => bad.retry.as_mut().unwrap().task = "other".into(),
            6 => bad.usage.tokens_input = Some(-1),
            7 => bad.usage.tokens_output = Some(-1),
            8 => bad.usage.tokens_reasoning = Some(-1),
            9 => bad.usage.tokens_cache_read = Some(-1),
            10 => bad.usage.tokens_cache_write = Some(-1),
            11 => {
                bad.task.as_mut().unwrap().next.id = "other".into();
                bad.retry.as_mut().unwrap().task = "other".into();
            }
            12 => bad.agent.as_mut().unwrap().next.id = "other".into(),
            13 => bad.agent = None,
            14 => {
                bad.retry = None;
                bad.task = None;
            }
            _ => {
                bad.task.as_mut().unwrap().next.status = TaskStatus::Review;
            }
        }
        let before = state(s.as_ref(), "p").await;
        assert!(
            matches!(
                finish(s.as_ref(), &bad).await,
                Err(StoreError::InvalidFinish(_))
            ),
            "shape {shape}"
        );
        assert_eq!(state(s.as_ref(), "p").await, before, "shape {shape}");
    }
    for field in 0..3 {
        // Same number of characters, but different UTF-8 byte lengths.
        for text in [
            "x".repeat(65537),
            format!("{}x", "é".repeat(32768)),
            "🦀".repeat(16385),
        ] {
            let mut bad = f.clone();
            match field {
                0 => bad.usage.model = Some(text),
                1 => bad.usage.adapter_version = Some(text),
                _ => bad.result.as_mut().unwrap().summary = text,
            }
            let before = state(s.as_ref(), "p").await;
            assert!(matches!(
                finish(s.as_ref(), &bad).await,
                Err(StoreError::Unrepresentable)
            ));
            assert_eq!(state(s.as_ref(), "p").await, before);
            // Shape validation also precedes unknown-run lookup.
            bad.run = "missing".into();
            assert!(matches!(
                finish(s.as_ref(), &bad).await,
                Err(StoreError::Unrepresentable)
            ));
            assert_eq!(state(s.as_ref(), "p").await, before);
        }
    }
    // Exact byte bound is accepted and read without cutting a character.
    for (i, text) in ["x".repeat(65536), "é".repeat(32768), "🦀".repeat(16384)]
        .into_iter()
        .enumerate()
    {
        let id = format!("boundary-{i}");
        let mut exact = seed(s.as_ref(), &id, &id, &id).await;
        exact.usage.model = Some(text.clone());
        exact.usage.adapter_version = Some(text.clone());
        exact.result.as_mut().unwrap().summary = text.clone();
        assert!(matches!(
            finish(s.as_ref(), &exact).await.unwrap(),
            FinishOutcome::Finished(_)
        ));
        let view = s.read(owner("p")).await.unwrap();
        assert_eq!(view.read_run_usage(&id).await.unwrap(), Some(exact.usage));
        assert_eq!(
            view.read_run_result(&id).await.unwrap(),
            Some(RunResult { summary: text })
        );
    }
    for (i, task) in [
        format!("{}/x", "t".repeat(126)),
        "bad/part".into(),
        ".".into(),
        "..".into(),
        "é".into(),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("intent-{i}");
        let bad = seed(s.as_ref(), &id, &task, &id).await;
        let before = state(s.as_ref(), "p").await;
        assert!(matches!(
            finish(s.as_ref(), &bad).await,
            Err(StoreError::InvalidIntent(_))
        ));
        assert_eq!(state(s.as_ref(), "p").await, before);
        // A stale finish must validate the claimed task's intent name too.
        release(s.as_ref(), &bad).await;
        let before = state(s.as_ref(), "p").await;
        assert!(matches!(
            finish(s.as_ref(), &bad).await,
            Err(StoreError::InvalidIntent(_))
        ));
        assert_eq!(state(s.as_ref(), "p").await, before);
    }
}

pub async fn finish_done_and_review_and_failed_tasks_are_stored_as_given(b: Backend) {
    let s = b.open();
    for (i, status) in [
        TaskStatus::Done,
        TaskStatus::Review,
        TaskStatus::Failed,
        TaskStatus::Cancelled,
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("status-{i}");
        let mut f = seed(s.as_ref(), &id, &id, &id).await;
        f.task.as_mut().unwrap().next.status = status;
        f.retry = None;
        f.outcome.status = [
            RunStatus::Succeeded,
            RunStatus::Failed,
            RunStatus::TimedOut,
            RunStatus::Cancelled,
        ][i];
        let expected = Entity::Task(Box::new(f.task.as_ref().unwrap().next.clone()));
        finish(s.as_ref(), &f).await.unwrap();
        let view = s.read(owner("p")).await.unwrap();
        assert_eq!(
            view.get(EntityKind::Task, &id)
                .await
                .unwrap()
                .unwrap()
                .entity,
            expected
        );
        let Entity::Run(run) = view
            .get(EntityKind::Run, &id)
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!("not run")
        };
        assert_eq!(run.status, f.outcome.status);
    }
    for missing in [EntityKind::Task, EntityKind::Agent] {
        let id = if missing == EntityKind::Task {
            "absent-task"
        } else {
            "absent-agent"
        };
        let mut f = seed(s.as_ref(), id, id, id).await;
        s.transaction(owner("p"), Lane::Entities, move |u| {
            u.delete(missing, id, Revision::ONE)
        })
        .await
        .unwrap();
        let before = state(s.as_ref(), "p").await;
        // A supplied next entity for an absent row is a presence mismatch.
        assert!(matches!(
            finish(s.as_ref(), &f).await,
            Err(StoreError::InvalidFinish(_))
        ));
        assert_eq!(state(s.as_ref(), "p").await, before);
        if missing == EntityKind::Task {
            f.task = None;
            f.retry = None;
        } else {
            f.agent = None;
        }
        let FinishOutcome::Finished(out) = finish(s.as_ref(), &f).await.unwrap() else {
            panic!("not finished")
        };
        if missing == EntityKind::Task {
            assert!(out.task.is_none());
        } else {
            assert!(out.agent.is_none());
        }
        assert!(
            s.read(owner("p"))
                .await
                .unwrap()
                .get(missing, id)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            s.read(owner("p"))
                .await
                .unwrap()
                .read_run_result(id)
                .await
                .unwrap(),
            f.result
        );
    }
}

#[path = "finish_n5.rs"]
mod n5;
pub use n5::*;

// V14: result identity outlives deletion, even if a trusted caller reuses a run id.
pub async fn finish_recreated_run_keeps_the_first_result(b: Backend) {
    let s = b.open();
    let first = seed(s.as_ref(), "recreated", "first-task", "first-agent").await;
    let FinishOutcome::Finished(out) = finish(s.as_ref(), &first).await.unwrap() else {
        panic!("first finish must commit")
    };
    s.transaction(owner("p"), Lane::Entities, move |u| {
        u.delete(EntityKind::Run, "recreated", out.run.revision)
    })
    .await
    .unwrap();
    drop(s);
    let s = b.open();
    assert_eq!(
        s.read(owner("p"))
            .await
            .unwrap()
            .read_run_usage("recreated")
            .await
            .unwrap(),
        None
    );
    let mut second = seed(s.as_ref(), "recreated", "second-task", "second-agent").await;
    second.result.as_mut().unwrap().summary = "replacement must not win".into();
    let request = second.clone();
    s.transaction(owner("p"), Lane::Entities, move |u| {
        assert!(matches!(
            u.finish_run(&request, 200)?,
            FinishOutcome::Finished(_)
        ));
        assert_eq!(
            u.get_run_result("recreated")?,
            Some(RunResult {
                summary: "summary".into()
            })
        );
        Ok(())
    })
    .await
    .unwrap();
    drop(s);
    let reopened = b.open();
    assert_eq!(
        reopened
            .read(owner("p"))
            .await
            .unwrap()
            .read_run_result("recreated")
            .await
            .unwrap(),
        first.result
    );
    if let Backend::Sqlite { data, .. } = &b {
        use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
        let conn = open_connection(data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        let row: (String, String, i64) = conn.query_row("SELECT task_id,summary,created_at FROM results WHERE project_id='p' AND run_id='recreated'", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
        assert_eq!(row, ("first-task".into(), "summary".into(), 100));
    }
}

macro_rules! finish_suite {
    ($module:ident, $factory:path) => {
        mod $module {
            macro_rules! case {
                ($name:ident) => {
                    #[tokio::test]
                    async fn $name() {
                        super::$name($factory().await).await;
                    }
                };
            }
            case!(finish_matching_claim_commits_every_part_together);
            case!(finish_recreated_run_keeps_the_first_result);
            case!(finish_result_ids_obey_utf8_byte_bound);
            case!(finish_result_id_bound_precedes_stale_revision);
            case!(finish_result_id_bound_exempts_run_only_and_release_only);
            case!(finish_result_goal_id_obeys_existing_task_format);
            case!(finish_result_id_bound_preserves_intent_precedence);
            case!(finish_result_id_bound_does_not_bound_agent_or_lineage);
            case!(finish_caught_failure_restores_every_part);
            case!(finish_stale_epoch_changes_only_the_run);
            case!(finish_earlier_lineage_changes_nothing);
            case!(finish_replay_changes_nothing);
            case!(finish_after_another_path_ended_the_run_fills_unknown_usage_only);
            case!(finish_refuses_task_and_worker_principals_and_other_projects);
            case!(finish_judges_a_token_by_the_lease_then_by_the_claim);
            case!(finish_keeps_unknown_usage_distinct_from_zero);
            case!(finish_retry_is_first_wins_and_needs_a_retrying_task);
            case!(finish_totals_add_once_and_keep_unreported_tokens_absent);
            case!(finish_refuses_a_malformed_request_before_any_write);
            case!(finish_done_and_review_and_failed_tasks_are_stored_as_given);
        }
    };
}

mod finish_backends {
    use orch_core::store::{Storage, fake::FakeStorage};
    use orch_core::test_support::assert_hermetic;
    use orch_infra::{
        data_dir::{DataDir, Holder, LockKind},
        sqlite::{ConnectionRole, SqliteStorage, StorageOptions, Synchronous, open_connection},
        storage::v2::FileStorage,
    };
    use std::sync::Arc;

    pub enum Backend {
        Memory(Arc<FakeStorage>),
        File(tempfile::TempDir),
        Sqlite {
            _root: tempfile::TempDir,
            data: Arc<DataDir>,
        },
    }
    impl Backend {
        pub fn open(&self) -> Arc<dyn Storage> {
            match self {
                Self::Memory(storage) => storage.clone(),
                Self::File(root) => Arc::new(FileStorage::new(root.path())),
                Self::Sqlite { data, .. } => {
                    Arc::new(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap())
                }
            }
        }
        pub async fn restore(&self, lineage: &str) {
            match self {
                Self::Memory(storage) => storage.restore_to_lineage(lineage).await,
                Self::File(root) => FileStorage::new(root.path())
                    .restore_to_lineage(lineage)
                    .await
                    .unwrap(),
                Self::Sqlite { data, .. } => {
                    let data = data.clone();
                    let lineage = lineage.to_owned();
                    tokio::task::spawn_blocking(move || {
                        let mut conn =
                            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                                .unwrap();
                        let tx = conn.transaction().unwrap();
                        tx.execute("DELETE FROM leases", []).unwrap();
                        tx.execute(
                            "UPDATE daemon_config SET value=?1 WHERE key='lineage'",
                            [lineage],
                        )
                        .unwrap();
                        tx.commit().unwrap();
                    })
                    .await
                    .unwrap();
                }
            }
        }
    }
    pub async fn memory_backend() -> Backend {
        let backend = Backend::Memory(Arc::new(FakeStorage::default()));
        backend.restore("initial-lineage").await;
        backend
    }
    pub async fn file_backend() -> Backend {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let backend = Backend::File(root);
        backend.restore("initial-lineage").await;
        backend
    }
    pub async fn sqlite_backend() -> Backend {
        let root = tempfile::tempdir().unwrap();
        assert_hermetic(root.path());
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .unwrap(),
        );
        // Initialize the schema and lineage before the fixture's restore hook.
        drop(SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap());
        let backend = Backend::Sqlite { _root: root, data };
        backend.restore("initial-lineage").await;
        backend
    }
}

finish_suite!(memory, super::finish_backends::memory_backend);
finish_suite!(file, super::finish_backends::file_backend);
finish_suite!(sqlite, super::finish_backends::sqlite_backend);

mod contract {
    pub const STAMP: &str = "2025-01-01T00:00:00.000Z";
    pub fn task(id: &str) -> orch_domain::Task {
        orch_domain::Task {
            id: id.into(),
            created_at: STAMP.into(),
            updated_at: STAMP.into(),
            ..orch_core::test_support::make_task()
        }
    }
    pub fn agent(id: &str) -> orch_domain::Agent {
        orch_domain::Agent {
            id: id.into(),
            name: id.into(),
            ..orch_core::test_support::make_agent()
        }
    }
    pub fn run(id: &str, time: &str) -> orch_domain::Run {
        let mut run = orch_core::test_support::make_run();
        run.id = id.into();
        run.started_at = time.into();
        run.workspace_path = "workspace".into();
        run
    }
}
