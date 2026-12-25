use orch_infra::storage::agent::host_capability;

use super::*;

const TASK: &str = "tsk_capability";
const AGENT: &str = "agt_capability";
const PAIR: (&str, &str) = (TASK, AGENT);
const LOCAL_STORED: &str = "synthetic-local-stored";
const PEER_CAP: &str = "synthetic-peer-cap";
const OTHER_CAP: &str = "synthetic-other-cap";

async fn seed_due(storage: &dyn Storage, capability: &str, agent: Agent) {
    let mut task = retrying(TASK);
    task.labels = vec![format!("cap:{capability}")];
    seed(storage, vec![task], vec![agent]).await;
    put_retries(storage, vec![retry(TASK, DUE)]).await;
}

async fn replace_agent(storage: &dyn Storage, change: impl FnOnce(&mut Agent) + Send + 'static) {
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Agent, AGENT)?.expect("stored agent");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("expected an agent");
            };
            change(&mut agent);
            unit.update(Entity::Agent(agent), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn measured_pick(
    storage: &dyn Storage,
    projected: &str,
    expected: &[(&str, &str)],
) -> Decision {
    let before = claimable_state(storage).await;
    let (decision, view, _, _) = tapped_tick(storage, 1, DUE, 5).await;
    assert_eq!(view.agents.len(), 1);
    assert_eq!(view.agents[0].agent.capabilities, [projected]);
    assert_eq!(pairs(&decision), expected);
    assert_eq!(claimable_state(storage).await, before);
    decision
}

/// Nominate the previously eligible pair once, with the current snapshot's
/// row marks. On the writer, use the real scheduler over the writer's view.
struct ReplayPick {
    first: Mutex<Option<Decision>>,
    writer: Capture,
}

impl Scheduler for ReplayPick {
    fn decide(&self, view: &SchedulerView) -> Decision {
        if let Some(decision) = self.first.lock().unwrap().take() {
            return decision;
        }
        self.writer.decide(view)
    }
}

async fn current_marks_still_require_eligible_capabilities(
    desk: &Desk<'_>,
    old_decision: Decision,
    projected: &str,
) {
    let storage = *desk.store();
    let before = claimable_state(storage).await;
    assert!(choose(desk, Request::Tick, DUE).await.is_none());
    let writer = Capture::default();
    let selection = select(
        ReplayPick {
            first: Mutex::new(Some(old_decision)),
            writer: writer.clone(),
        },
        desk,
        1,
        Request::Tick,
        DUE,
    )
    .await
    .unwrap()
    .expect("the fixture nominates the pair with its current row marks");
    let result = selection
        .claim(
            desk,
            caller(),
            "run_refused".into(),
            Arc::new(FixedClock::at(DUE)),
        )
        .await
        .unwrap();
    let view = writer.view();
    assert_eq!(view.agents.len(), 1);
    assert_eq!(view.agents[0].agent.id, AGENT);
    assert_eq!(view.agents[0].agent.capabilities, [projected]);
    assert!(stale(&result), "{result:?}");
    assert_eq!(claimable_state(storage).await, before);
}

async fn fresh_claim_keeps_the_raw_agent(desk: &Desk<'_>, raw_cap: &str, peer: bool) {
    let storage = *desk.store();
    let before = claimable_state(storage).await;
    let agents = agent_rows(&before.0);
    let [record] = agents.as_slice() else {
        panic!("expected one raw agent");
    };
    let Entity::Agent(agent) = &record.entity else {
        panic!("expected a raw agent");
    };
    assert_eq!(agent.capabilities, [raw_cap]);
    assert_eq!(agent.remote.is_some(), peer);

    let selection = due_pair(desk).await;
    assert_eq!(chosen(&selection), PAIR);
    assert_eq!(claimable_state(storage).await, before);
    let result = attempt(desk, selection, "run_fresh").await;
    let ClaimAttempt::Claimed { task, run, lease } = result else {
        panic!("expected the fresh claim to succeed: {result:?}");
    };
    let Entity::Task(claimed_task) = &task.entity else {
        panic!("expected the claimed task");
    };
    let Entity::Run(preparing_run) = &run.entity else {
        panic!("expected the preparing run");
    };
    assert_eq!(
        (claimed_task.status, claimed_task.attempts),
        (InProgress, 2)
    );
    assert_eq!(preparing_run.status, RunStatus::Preparing);
    assert_eq!(lease.epoch, 1, "the refused claims consumed no epoch");
    assert_eq!(
        (
            lease.task.as_str(),
            lease.agent.as_str(),
            lease.run.as_str()
        ),
        (TASK, AGENT, "run_fresh")
    );
    let (rows, leases, retries) = claimable_state(storage).await;
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&task));
    assert!(rows.contains(&run));
    assert_eq!(agent_rows(&rows), agents);
    assert_eq!(leases, [lease]);
    assert!(retries.is_empty());
}

async fn losing_local_host_capability_refuses_the_pair_until_it_is_local_again(
    storage: &dyn Storage,
) {
    let host = host_capability();
    seed_due(
        storage,
        &host,
        Agent {
            capabilities: vec![LOCAL_STORED.into()],
            ..agent(AGENT)
        },
    )
    .await;
    let desk = admit(storage, 5);
    let selected = due_pair(&desk).await;
    assert_eq!(chosen(&selected), PAIR);

    // This write changes the revision, while the host projection still picks
    // the same pair. Its refusal is a revision control.
    replace_agent(storage, |agent| agent.capabilities = vec![OTHER_CAP.into()]).await;
    refused(&desk, selected, stale).await;
    let decision = measured_pick(storage, &host, &[PAIR]).await;
    let selected = due_pair(&desk).await;
    assert_eq!(chosen(&selected), PAIR);

    // Keep the stored capability list; only the source of eligibility changes.
    let peer = remote_agent(AGENT).remote;
    replace_agent(storage, |agent| agent.remote = peer).await;
    refused(&desk, selected, stale).await;
    measured_pick(storage, OTHER_CAP, &[]).await;
    current_marks_still_require_eligible_capabilities(&desk, decision, OTHER_CAP).await;

    replace_agent(storage, |agent| agent.remote = None).await;
    measured_pick(storage, &host, &[PAIR]).await;
    fresh_claim_keeps_the_raw_agent(&desk, OTHER_CAP, false).await;
}

async fn withdrawing_a_peer_capability_refuses_the_pair_until_it_is_advertised_again(
    storage: &dyn Storage,
) {
    seed_due(storage, PEER_CAP, capable(AGENT, AGENT, &[PEER_CAP])).await;
    let desk = admit(storage, 5);
    let decision = measured_pick(storage, PEER_CAP, &[PAIR]).await;
    let selected = due_pair(&desk).await;
    assert_eq!(chosen(&selected), PAIR);

    replace_agent(storage, |agent| agent.capabilities = vec![OTHER_CAP.into()]).await;
    refused(&desk, selected, stale).await;
    measured_pick(storage, OTHER_CAP, &[]).await;
    current_marks_still_require_eligible_capabilities(&desk, decision, OTHER_CAP).await;

    replace_agent(storage, |agent| agent.capabilities = vec![PEER_CAP.into()]).await;
    measured_pick(storage, PEER_CAP, &[PAIR]).await;
    fresh_claim_keeps_the_raw_agent(&desk, PEER_CAP, true).await;
}

on_both_stores!(
    losing_local_host_capability_refuses_the_pair_until_it_is_local_again,
    withdrawing_a_peer_capability_refuses_the_pair_until_it_is_advertised_again,
);
