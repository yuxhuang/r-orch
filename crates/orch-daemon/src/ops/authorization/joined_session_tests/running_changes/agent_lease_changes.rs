//! Hosted-only evidence for the four inactive lease-aware agent changes.

use std::path::PathBuf;

use orch_core::scheduler::{
    Request as ScheduleRequest, SchedAgent, SchedTask, Scheduler, SchedulerView,
};
use orch_core::store::leases::{ClaimOutcome, LEASE_MS, NewLease};
use orch_core::store::{ConfigEntry, StoreError};
use orch_domain::{Agent, AgentConfig, AgentStatus};
use orch_engine::scheduler::LegacyScheduler;
use orch_infra::sqlite::test_support::{self, CommitFault};
use orch_proto::v3::revision::Versioned;

use super::*;
use crate::ops::authorization::joined_changes::agent_changes;
use crate::ops::authorization::tests::worker;
use crate::ops::authorization::{Authority, Subject, authorize};
use crate::ops::protocol3::execute_change;

const AGENT: &str = "agt_status";
const LEASED: &str = "agt_leased";
const EXPIRED: &str = "agt_expired";
const REMOTE: &str = "agt_remote";
const ASSIGNED: &str = "tsk_agent_reference";
const TEAM: &str = "team_agent_reference";
const GOAL: &str = "goal_agent_reference";
const HISTORY: &str = "run_agent_history";
const TIMESTAMP: &str = "2026-01-01T00:00:00.000Z";

fn decoy_agent() -> Vec<u8> {
    let Entity::Agent(decoy) = agent(AGENT, "File decoy agent", AgentStatus::Idle, None) else {
        unreachable!("the fixture constructs an agent");
    };
    serde_json::to_vec(&decoy).expect("the file decoy encodes")
}

fn historical_run() -> Entity {
    Entity::Run(Box::new(decode(json!({
        "id": HISTORY, "task_id": ASSIGNED, "agent_id": AGENT, "attempt": 1,
        "status": "succeeded", "started_at": TIMESTAMP, "finished_at": TIMESTAMP,
        "workspace_path": "invented-workspace", "prompt": "invented prompt"
    }))))
}

const CHANGES: [&str; 4] = [
    "agent.enable",
    "agent.disable",
    "agent.autonomous",
    "agent.remove",
];

fn agent(id: &str, name: &str, status: AgentStatus, current_task: Option<&str>) -> Entity {
    Entity::Agent(Box::new(Agent {
        id: id.into(),
        name: name.into(),
        adapter: "codex".into(),
        status,
        role: None,
        config: AgentConfig::default(),
        current_task: current_task.map(str::to_owned),
        autonomous: None,
        stats: Default::default(),
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    }))
}

fn request(op: &str, key: &str, args: Value) -> RequestFrame3 {
    let key = format!("joined-agent-lease-{key}");
    assert!((16..=128).contains(&key.len()));
    RequestFrame3::parse(&json!({"id": 7, "key": key, "req": {"op": op, "args": args}}).to_string())
        .expect("the fixture request decodes")
}

fn applied(result: Result<Executed, ErrorBody>) -> (String, Versioned<Agent>) {
    let Executed::Applied(text) = result.expect("the agent change commits") else {
        panic!("the first request must apply");
    };
    let row: Versioned<Agent> =
        serde_json::from_str(&text).expect("the reply is a versioned agent");
    assert_eq!(row.entity.name, "Stored agent");
    (text, row)
}

struct Fixture {
    root: tempfile::TempDir,
    served: ServedProject,
    decoy: PathBuf,
    connection: OpContext,
    authenticated: Authenticated,
}

impl Fixture {
    async fn prepare(status: AgentStatus) -> Self {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
        let served = ServedProject::from_root(root.path());
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: owner(&served.key),
            lease: None,
        };
        let decoy = Paths::new(root.path()).agent_path(AGENT).expect("valid ID");
        std::fs::create_dir_all(
            decoy
                .parent()
                .expect("the agent directory exists in the path"),
        )
        .expect("create the synthetic file agent directory");
        std::fs::write(&decoy, decoy_agent()).expect("write the file decoy");

        let fixture = Self {
            root,
            served,
            decoy,
            connection,
            authenticated,
        };
        let storage = open_storage(&fixture.data());
        storage
            .transaction(owner(&fixture.served.key), Lane::Entities, move |unit| {
                for (id, status) in [
                    (AGENT, status),
                    (LEASED, AgentStatus::Idle),
                    (EXPIRED, AgentStatus::Running),
                ] {
                    unit.create(agent(id, "Stored agent", status, Some(ASSIGNED)))?;
                }
                let Entity::Agent(mut remote) =
                    agent(REMOTE, "Stored remote", AgentStatus::Idle, None)
                else {
                    unreachable!("the fixture constructs an agent");
                };
                remote.remote = Some(orch_domain::remote::RemoteRef {
                    alias: "fixture".into(),
                    online: true,
                });
                unit.create(Entity::Agent(remote))?;
                let mut task = seed_task("Still assigned");
                task["id"] = json!(ASSIGNED);
                task["assignee"] = json!(AGENT);
                unit.create(Entity::Task(Box::new(decode(task))))?;
                unit.create(historical_run())?;
                unit.create(Entity::Team(Box::new(decode(json!({
                    "id": TEAM, "name": "Fixture team", "status": "active",
                    "members": [{"agent_id": AGENT, "role": "lead", "joined_at": "2026-01-01T00:00:00Z"}],
                    "task_pool": [ASSIGNED], "lead_agent_id": AGENT,
                    "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
                    "config": {"auto_claim": false}
                })))))?;
                unit.create(Entity::Goal(Box::new(decode(json!({
                    "id": GOAL, "title": "Fixture goal", "description": "", "status": "active",
                    "assignee": AGENT, "created_at": "2026-01-01T00:00:00Z",
                    "updated_at": "2026-01-01T00:00:00Z"
                })))))?;
                unit.create(Entity::Config(ConfigEntry { key: "preapproval".into(), value: "false".into() }))?;
                Ok(())
            })
            .await
            .expect("seed the served project");
        storage
            .transaction(owner(OTHER), Lane::Entities, |unit| {
                unit.create(agent(AGENT, "Other project agent", AgentStatus::Idle, None))
            })
            .await
            .expect("seed a same-ID agent in the other project");
        storage
            .close()
            .await
            .expect("seeding releases the database");
        fixture
    }

    fn data(&self) -> PathBuf {
        self.root.path().join("data")
    }

    async fn start(&self) -> NativeRuntime {
        start(self.root.path(), &self.data(), &self.served).await
    }

    fn facts(&self) -> Served<'_> {
        Served {
            project: &self.served.key,
            lease: None,
            now_ms: NOW,
        }
    }

    async fn change(
        &self,
        runtime: &NativeRuntime,
        request: &RequestFrame3,
    ) -> Result<Executed, ErrorBody> {
        agent_changes::run(
            &self.facts(),
            &self.connection,
            Some(&self.authenticated),
            request,
            |caller, work| runtime.write(caller, work),
        )
        .await
    }

    async fn refused_before_write(&self, request: &RequestFrame3) {
        let unexpected_write = |_, _| -> std::future::Ready<_> {
            panic!("refusal called the writer supplier");
        };
        let lease = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW + 1,
        };
        let facts = Served {
            lease: Some(&lease),
            ..self.facts()
        };
        for (kind, caller) in [
            (
                CallerKind::Agent,
                Caller {
                    project: self.served.key.clone(),
                    ..task()
                },
            ),
            (
                CallerKind::Cli,
                Caller {
                    project: self.served.key.clone(),
                    ..worker()
                },
            ),
            (CallerKind::Cli, owner(OTHER)),
        ] {
            let connection = session(kind, SessionMode::Normal);
            let authenticated = Authenticated {
                caller,
                session_id: connection.session_id,
                lease: Some(lease.clone()),
            };
            assert_error(
                agent_changes::run(
                    &facts,
                    &connection,
                    Some(&authenticated),
                    request,
                    unexpected_write,
                )
                .await,
                ErrorCode::NotPermitted,
            );
        }
        assert_error(
            agent_changes::run(&facts, &self.connection, None, request, unexpected_write).await,
            ErrorCode::NotPermitted,
        );
    }

    async fn finish(
        &self,
        runtime: NativeRuntime,
        expected: Option<(AgentStatus, u64)>,
        leases: &[Lease],
    ) {
        assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
        for op in CHANGES {
            assert_error(
                self.change(&runtime, &request(op, "after-stop", json!({"id": AGENT})))
                    .await,
                ErrorCode::ShuttingDown,
            );
        }
        let data = self.data();
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_eq!(
            std::fs::read(&self.decoy).expect("read the file decoy"),
            decoy_agent()
        );
        let storage = open_storage(&data);
        for (project, saved_leases) in [(self.served.key.as_str(), leases), (OTHER, &[][..])] {
            let view = storage
                .read(owner(project))
                .await
                .expect("reopen the stored project");
            let record = view
                .get(EntityKind::Agent, AGENT)
                .await
                .expect("read the agent row");
            if project == OTHER {
                let record = record.expect("the other project still has its same-ID agent");
                assert_eq!(
                    record.entity,
                    agent(AGENT, "Other project agent", AgentStatus::Idle, None)
                );
                assert_eq!(record.revision.get(), 1);
            } else if let Some((status, revision)) = expected {
                let record = record.expect("the served project still has its agent");
                assert_eq!(
                    record.entity,
                    agent(
                        AGENT,
                        "Stored agent",
                        status,
                        (status == AgentStatus::Running).then_some(ASSIGNED),
                    ),
                );
                assert_eq!(record.revision.get(), revision);
            } else {
                assert!(record.is_none());
            }
            let runs = view
                .list(
                    &Filter::Runs {
                        task: None,
                        agent: None,
                        finished_since: None,
                    },
                    &PageRequest::default(),
                )
                .await
                .expect("read stored runs");
            assert!(runs.next_cursor.is_none());
            if project == OTHER {
                assert!(runs.items.is_empty());
            } else {
                assert_eq!(runs.items.len(), 1);
                let run = &runs.items[0];
                assert_eq!(run.entity, historical_run());
                assert_eq!(run.revision.get(), 1);
            }
            assert_eq!(
                view.read_leases()
                    .await
                    .expect("read stored leases")
                    .as_slice(),
                saved_leases
            );
            if project != OTHER {
                let active = view
                    .get(EntityKind::Agent, LEASED)
                    .await
                    .expect("read actively leased agent")
                    .expect("the active agent remains");
                assert_eq!(
                    active.entity,
                    agent(LEASED, "Stored agent", AgentStatus::Idle, Some(ASSIGNED))
                );
                assert_eq!(active.revision.get(), 1);
                let expired = view
                    .get(EntityKind::Agent, EXPIRED)
                    .await
                    .expect("read expired agent")
                    .expect("the expired agent remains");
                let Entity::Agent(mut expected_expired) = agent(
                    EXPIRED,
                    "Stored agent",
                    AgentStatus::Running,
                    Some(ASSIGNED),
                ) else {
                    unreachable!("the fixture constructs an agent");
                };
                if !leases.is_empty() {
                    expected_expired.autonomous = Some(true);
                }
                assert_eq!(expired.entity, Entity::Agent(expected_expired));
                assert_eq!(
                    expired.revision.get(),
                    if leases.is_empty() { 1 } else { 4 }
                );
                for (kind, id) in [
                    (EntityKind::Goal, GOAL),
                    (EntityKind::Team, TEAM),
                    (EntityKind::Task, ASSIGNED),
                    (EntityKind::Config, "preapproval"),
                ] {
                    let row = view
                        .get(kind, id)
                        .await
                        .expect("read the unchanged row")
                        .expect("the unchanged row still exists");
                    assert_eq!(row.revision.get(), 1);
                    match row.entity {
                        Entity::Goal(goal) => assert_eq!(goal.assignee.as_deref(), Some(AGENT)),
                        Entity::Team(team) => {
                            assert_eq!(team.members[0].agent_id, AGENT);
                            assert_eq!(team.lead_agent_id, AGENT);
                        }
                        Entity::Task(task) => {
                            assert_eq!(task.assignee.as_deref(), Some(AGENT));
                            assert_eq!(task.status, TaskStatus::Todo);
                        }
                        Entity::Config(setting) => assert_eq!(setting.value, "false"),
                        other => panic!("unexpected stored row {other:?}"),
                    }
                }
                let goals = view
                    .list(&Filter::Goals { status: None }, &PageRequest::default())
                    .await
                    .expect("list stored goals");
                assert_eq!(goals.items.len(), 1);
                assert!(goals.next_cursor.is_none());
                let tasks = view
                    .list(
                        &Filter::Tasks {
                            status: None,
                            goal: None,
                        },
                        &PageRequest::default(),
                    )
                    .await
                    .expect("list stored tasks");
                assert_eq!(tasks.items.len(), 2);
                assert!(tasks.next_cursor.is_none());
            }
            drop(view);
        }
        storage
            .close()
            .await
            .expect("close the verification storage");
        drop(storage);
        assert_no_intents(&data, &self.served.key).await;
    }
}

fn decode<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).expect("the invented row decodes")
}

async fn assigned_agent(fixture: &Fixture, runtime: &NativeRuntime) -> Option<String> {
    runtime
        .read(owner(&fixture.served.key), |view| {
            Box::pin(async move {
                let task = view
                    .get(EntityKind::Task, ASSIGNED)
                    .await
                    .expect("read assigned task")
                    .and_then(SchedTask::from_record)
                    .expect("the assigned task exists");
                let agents = view
                    .list(&Filter::Agents, &PageRequest::default())
                    .await
                    .expect("list agents");
                assert!(agents.next_cursor.is_none());
                // Only a pure choice over stored rows. No claim, process or transport can run.
                let result = LegacyScheduler.decide(&SchedulerView {
                    request: ScheduleRequest::Launch {
                        task_id: ASSIGNED.into(),
                        override_retry_wait: false,
                    },
                    now_ms: NOW,
                    tasks: vec![task],
                    agents: agents
                        .items
                        .into_iter()
                        .filter_map(SchedAgent::from_record)
                        .collect(),
                    leases: vec![],
                    retries: vec![],
                    paused_goals: Default::default(),
                    controller: None,
                    max_local_runs: 2,
                });
                result
                    .assignments
                    .into_iter()
                    .next()
                    .map(|assignment| assignment.agent_id)
            })
        })
        .await
        .expect("the read and pure scheduler choice finish")
}

#[test]
fn family6_status_moves_only_unleased_agents_and_replays_the_original_reply() {
    within(|| async {
        let fixture = Box::pin(Fixture::prepare(AgentStatus::Running)).await;
        let runtime = Box::pin(fixture.start()).await;
        let enable = request(
            "agent.enable",
            "enable",
            json!({"id": AGENT, "expected_revision": 1}),
        );
        let (reply, row) = applied(Box::pin(fixture.change(&runtime, &enable)).await);
        assert_eq!(row.entity.status, AgentStatus::Idle);
        assert_eq!(row.entity.current_task, None);
        assert_eq!(row.revision.get(), 2);
        assert_eq!(
            assigned_agent(&fixture, &runtime).await.as_deref(),
            Some(AGENT)
        );
        let change = request(
            "agent.disable",
            "disable",
            json!({"id": AGENT, "expected_revision": 2}),
        );
        let (_, row) = applied(Box::pin(fixture.change(&runtime, &change)).await);
        assert_eq!(row.entity.status, AgentStatus::Disabled);
        assert_eq!(row.revision.get(), 3);
        assert_eq!(assigned_agent(&fixture, &runtime).await, None);
        assert_eq!(
            Box::pin(fixture.change(&runtime, &enable))
                .await
                .expect("replay after disable"),
            Executed::Replayed(Some(reply))
        );
        let same = request(
            "agent.disable",
            "noop",
            json!({"id": AGENT, "expected_revision": 3}),
        );
        assert_eq!(
            applied(Box::pin(fixture.change(&runtime, &same)).await)
                .1
                .revision
                .get(),
            3
        );
        let stale = request(
            "agent.disable",
            "stale",
            json!({"id": AGENT, "expected_revision": 2}),
        );
        assert_error(
            Box::pin(fixture.change(&runtime, &stale)).await,
            ErrorCode::StaleRevision,
        );
        Box::pin(fixture.finish(runtime, Some((AgentStatus::Disabled, 3)), &[])).await;
    });
}

#[test]
fn family6_status_clears_unleased_task_pointers_even_when_status_matches() {
    for initial in [AgentStatus::Idle, AgentStatus::Disabled] {
        for (op, status) in [
            ("agent.enable", AgentStatus::Idle),
            ("agent.disable", AgentStatus::Disabled),
        ] {
            within(move || async move {
                let fixture = Box::pin(Fixture::prepare(initial)).await;
                let runtime = Box::pin(fixture.start()).await;
                let stale = request(
                    op,
                    "stale-pointer",
                    json!({"id": AGENT, "expected_revision": 2}),
                );
                assert_error(
                    Box::pin(fixture.change(&runtime, &stale)).await,
                    ErrorCode::StaleRevision,
                );
                for (key, expected_revision) in [("repair-pointer", 1), ("clean-pointer", 2)] {
                    let change = request(
                        op,
                        key,
                        json!({"id": AGENT, "expected_revision": expected_revision}),
                    );
                    let (_, row) = applied(Box::pin(fixture.change(&runtime, &change)).await);
                    assert_eq!(row.entity.status, status, "{initial:?} via {op}");
                    assert_eq!(row.entity.current_task, None, "{initial:?} via {op}");
                    assert_eq!(row.revision.get(), 2, "{initial:?} via {op}");
                }
                Box::pin(fixture.finish(runtime, Some((status, 2)), &[])).await;
            });
        }
    }
}

#[test]
fn family6_refuses_active_and_expired_leases_but_allows_atomic_autonomous_toggles() {
    within(|| async {
        let fixture = Box::pin(Fixture::prepare(AgentStatus::Running)).await;
        let runtime = Box::pin(fixture.start()).await;
        let (send, receive) = tokio::sync::oneshot::channel();
        let receipt = Box::pin(runtime.write(
            owner(&fixture.served.key),
            Box::new(move |unit| {
                let mut leases = Vec::new();
                for (task, agent, run, granted) in [
                    ("tsk_fixture_active", LEASED, "run_fixture_active", NOW),
                    (
                        "tsk_fixture_expired",
                        EXPIRED,
                        "run_fixture_expired",
                        NOW - LEASE_MS - 1,
                    ),
                ] {
                    let claim = NewLease {
                        task: task.into(),
                        agent: agent.into(),
                        run: run.into(),
                    };
                    let ClaimOutcome::Granted(lease) = unit.claim_lease(&claim, granted)? else {
                        panic!("the invented storage lease must be new");
                    };
                    leases.push(lease);
                }
                send.send(leases)
                    .expect("collect the seeded lease identities");
                Ok(())
            }),
        ))
        .await
        .expect("lease seeding reached the owned writer");
        receipt.result.expect("the two storage-only leases commit");
        let leases = receive.await.expect("the seeded leases are known");
        assert!(leases[0].expires_at > NOW);
        assert!(leases[1].expires_at < NOW);
        for id in [LEASED, EXPIRED] {
            for (op, code) in [
                ("agent.enable", ErrorCode::Conflict),
                ("agent.disable", ErrorCode::Conflict),
                ("agent.remove", ErrorCode::InvalidArguments),
            ] {
                let change = request(op, "lease-refusal", json!({"id": id}));
                let error = Box::pin(fixture.change(&runtime, &change))
                    .await
                    .expect_err("lease refuses the change");
                assert_eq!(error.code, code);
                assert_eq!(error.execution, Execution::NotExecuted);
                let expected = if op == "agent.remove" {
                    "Cannot remove a running agent. Stop it first."
                } else {
                    "Agent has a standing lease. Stop it first."
                };
                assert_eq!(error.message.as_str(), expected);
            }
        }
        let toggle_a = request("agent.autonomous", "toggle-a", json!({"id": EXPIRED}));
        let toggle_b = request("agent.autonomous", "toggle-b", json!({"id": EXPIRED}));
        let (a, b) = tokio::join!(
            Box::pin(fixture.change(&runtime, &toggle_a)),
            Box::pin(fixture.change(&runtime, &toggle_b))
        );
        let (text, a) = applied(a);
        let (_, b) = applied(b);
        assert_ne!(a.revision, b.revision);
        for row in [a, b] {
            assert_eq!(row.entity.autonomous, Some(row.revision.get() == 2));
            assert_eq!(row.entity.status, AgentStatus::Running);
            assert_eq!(row.entity.current_task.as_deref(), Some(ASSIGNED));
        }
        assert_eq!(
            Box::pin(fixture.change(&runtime, &toggle_a))
                .await
                .expect("replay toggle"),
            Executed::Replayed(Some(text))
        );
        let different = request(
            "agent.autonomous",
            "toggle-a",
            json!({"id": EXPIRED, "enabled": true}),
        );
        assert_error(
            Box::pin(fixture.change(&runtime, &different)).await,
            ErrorCode::Conflict,
        );
        let explicit = request(
            "agent.autonomous",
            "explicit",
            json!({"id": EXPIRED, "enabled": true}),
        );
        let (_, row) = applied(Box::pin(fixture.change(&runtime, &explicit)).await);
        assert_eq!(row.entity.autonomous, Some(true));
        assert_eq!(row.revision.get(), 4);
        Box::pin(fixture.finish(runtime, Some((AgentStatus::Running, 1)), &leases)).await;
    });
}

#[test]
fn family6_removal_keeps_references_without_giving_work_to_another_agent() {
    within(|| async {
        let fixture = Box::pin(Fixture::prepare(AgentStatus::Running)).await;
        let runtime = Box::pin(fixture.start()).await;
        // The deleted agent is still marked Running, with no lease.
        let remove = request(
            "agent.remove",
            "remove",
            json!({"id": AGENT, "expected_revision": 1}),
        );
        assert_eq!(
            Box::pin(fixture.change(&runtime, &remove))
                .await
                .expect("remove stale running agent"),
            Executed::Applied("null".into())
        );
        assert_eq!(
            Box::pin(fixture.change(&runtime, &remove))
                .await
                .expect("replay removal"),
            Executed::Replayed(Some("null".into()))
        );
        let missing = request("agent.remove", "remove-again", json!({"id": AGENT}));
        let error = Box::pin(fixture.change(&runtime, &missing))
            .await
            .expect_err("a new key sees the absent agent");
        assert_eq!(error.code, ErrorCode::NotFound);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(assigned_agent(&fixture, &runtime).await, None);
        Box::pin(fixture.finish(runtime, None, &[])).await;
    });
}

fn storage_fault() -> StoreError {
    orch_core::Error::other("invented agent storage failure").into()
}

#[test]
fn family6_refuses_wrong_callers_and_remote_agents_and_preserves_standalone_write_certainty() {
    within(|| async {
        let fixture = Box::pin(Fixture::prepare(AgentStatus::Running)).await;
        let storage = open_storage(&fixture.data());
        let authority = Authority {
            project: &fixture.served.key,
            caller: &fixture.authenticated.caller,
            session: Some(&fixture.connection),
            lease: None,
        };
        let mut standalone = Vec::new();
        for op in CHANGES {
            let change = request(op, "fault", json!({"id": AGENT, "expected_revision": 1}));
            let error = Box::pin(execute_change(
                &storage,
                authority.caller.clone(),
                |_| authorize(&authority, Subject::Request(&change.req)),
                &change,
                NOW,
                |unit| {
                    let _row = unit
                        .get(EntityKind::Agent, AGENT)?
                        .expect("the same agent is present");
                    Err(storage_fault())
                },
            ))
            .await
            .expect_err("standalone storage fails inside its unit");
            assert_eq!(error.execution, Execution::NotExecuted);
            standalone.push((change, error));
        }
        storage
            .close()
            .await
            .expect("standalone releases the database");
        drop(storage);

        let runtime = Box::pin(fixture.start()).await;
        for (op, (change, expected)) in CHANGES.into_iter().zip(standalone) {
            Box::pin(fixture.refused_before_write(&change)).await;
            // Force the equivalent backend fault in the joined unit after the
            // operation staged its work, so even a remove must roll back.
            let error = Box::pin(agent_changes::run(
                &fixture.facts(),
                &fixture.connection,
                Some(&fixture.authenticated),
                &change,
                |caller, work| {
                    runtime.write(
                        caller,
                        Box::new(move |unit| {
                            work(unit)?;
                            Err(storage_fault())
                        }),
                    )
                },
            ))
            .await
            .expect_err("the joined storage failure rolls back");
            assert_eq!(error, expected, "{op}");
            for id in ["agt_status@fixture", REMOTE] {
                let remote = request(op, "remote", json!({"id": id}));
                assert_error(
                    Box::pin(fixture.change(&runtime, &remote)).await,
                    ErrorCode::InvalidArguments,
                );
            }
        }
        // A missing receipt after the unit ran must not carry rollback certainty.
        let change = request(
            "agent.enable",
            "lost-receipt",
            json!({"id": AGENT, "expected_revision": 1}),
        );
        let error = Box::pin(agent_changes::run(
            &fixture.facts(),
            &fixture.connection,
            Some(&fixture.authenticated),
            &change,
            |caller, work| {
                let runtime = &runtime;
                async move {
                    let attempt = runtime.write(caller, work).await?;
                    attempt
                        .result
                        .expect("fixture committed before losing the receipt");
                    Err(NativeReadError::Store(storage_fault()))
                }
            },
        ))
        .await
        .expect_err("the caller sees no receipt");
        assert_eq!(error, crate::ops::protocol3::store_error(&storage_fault()));
        assert_eq!(error.execution, Execution::Unknown);
        let Executed::Replayed(Some(reply)) = Box::pin(fixture.change(&runtime, &change))
            .await
            .expect("a lost receipt reconciles on the original key")
        else {
            panic!("the committed reply must replay");
        };
        let replay: Versioned<Agent> = serde_json::from_str(&reply).expect("read original reply");
        assert_eq!(replay.revision.get(), 2);
        assert_eq!(replay.entity.status, AgentStatus::Idle);
        Box::pin(fixture.finish(runtime, Some((AgentStatus::Idle, 2)), &[])).await;
    });
}

async fn standalone(
    fixture: &Fixture,
    storage: &SqliteStorage,
    request: &RequestFrame3,
) -> Result<Executed, ErrorBody> {
    let authority = Authority {
        project: &fixture.served.key,
        caller: &fixture.authenticated.caller,
        session: Some(&fixture.connection),
        lease: None,
    };
    execute_change(
        storage,
        authority.caller.clone(),
        |_| authorize(&authority, Subject::Request(&request.req)),
        request,
        NOW,
        agent_changes::standalone_lease_change(request),
    )
    .await
}

async fn joined_on_sqlite(
    fixture: &Fixture,
    storage: &SqliteStorage,
    request: &RequestFrame3,
) -> Result<Executed, ErrorBody> {
    agent_changes::run(
        &fixture.facts(),
        &fixture.connection,
        Some(&fixture.authenticated),
        request,
        |caller, work| async move {
            let deadline = std::time::Instant::now() + Duration::from_millis(200);
            storage
                .retained_write(caller, Lane::Entities, Some(deadline))
                .attempt(work)
                .await
                .map_err(NativeReadError::Store)
        },
    )
    .await
}

async fn assert_reconciled_agent(
    fixture: &Fixture,
    storage: &SqliteStorage,
    expected: Option<&Entity>,
) {
    let view = storage
        .read(fixture.authenticated.caller.clone())
        .await
        .expect("the served project is readable after reopen");
    let row = view
        .get(EntityKind::Agent, AGENT)
        .await
        .expect("read the durable agent result");
    assert_eq!(row.as_ref().map(|record| &record.entity), expected);
    assert_eq!(row.map(|record| record.revision.get()), expected.map(|_| 2));
}

async fn exercise_uncertain_agent_commit(op: &str, expected: Option<Entity>) {
    let direct = Box::pin(Fixture::prepare(AgentStatus::Running)).await;
    let joined = Box::pin(Fixture::prepare(AgentStatus::Running)).await;
    let faulted_storage = |fixture: &Fixture| {
        let data = Arc::new(
            DataDir::acquire(&fixture.data(), &holder()).expect("the seeded directory is free"),
        );
        test_support::open(data, StorageOptions::default())
            .expect("open SQLite with fixture faults")
    };
    let (direct_storage, direct_fault) = faulted_storage(&direct);
    let (joined_storage, joined_fault) = faulted_storage(&joined);
    let change = request(
        op,
        "unknown-commit",
        json!({"id": AGENT, "expected_revision": 1}),
    );

    direct_fault
        .arm(CommitFault::CommittedUnknown)
        .expect("arm the standalone COMMIT");
    let expected_error = Box::pin(standalone(&direct, &direct_storage, &change))
        .await
        .expect_err("the standalone writer reports an uncertain commit");
    joined_fault
        .arm(CommitFault::CommittedUnknown)
        .expect("arm the joined COMMIT");
    let error = Box::pin(joined_on_sqlite(&joined, &joined_storage, &change))
        .await
        .expect_err("the joined writer reports an uncertain commit");
    assert_eq!(expected_error.execution, Execution::Unknown, "{op}");
    assert_eq!(error, expected_error, "{op}");

    direct_storage
        .close()
        .await
        .expect("close the standalone writer");
    joined_storage
        .close()
        .await
        .expect("close the joined writer");
    drop(direct_storage);
    drop(joined_storage);
    let direct_storage = open_storage(&direct.data());
    let joined_storage = open_storage(&joined.data());
    let direct_replay = Box::pin(standalone(&direct, &direct_storage, &change))
        .await
        .expect("the standalone key reconciles after reopen");
    let joined_replay = Box::pin(joined_on_sqlite(&joined, &joined_storage, &change))
        .await
        .expect("the joined key reconciles after reopen");
    assert_eq!(joined_replay, direct_replay, "{op}");
    let Executed::Replayed(Some(reply)) = direct_replay else {
        panic!("the uncertain commit must replay its original reply: {direct_replay:?}");
    };
    if let Some(Entity::Agent(agent)) = &expected {
        let row: Versioned<Agent> =
            serde_json::from_str(&reply).expect("decode the replayed agent");
        // The 1.0 file store stamps local agents with the host capability
        // when it reads them for these replies. The durable row stays authored.
        let mut reply_agent = agent.as_ref().clone();
        reply_agent.capabilities = vec![orch_infra::storage::agent::host_capability()];
        assert_eq!(row.entity, reply_agent, "{op}");
        assert_eq!(row.revision.get(), 2);
    } else {
        assert_eq!(reply, "null", "{op}");
    }
    for (fixture, storage) in [(&direct, direct_storage), (&joined, joined_storage)] {
        Box::pin(assert_reconciled_agent(
            fixture,
            &storage,
            expected.as_ref(),
        ))
        .await;
        storage
            .close()
            .await
            .expect("close the verification storage");
        drop(storage);
        Box::pin(assert_no_intents(&fixture.data(), &fixture.served.key)).await;
    }
}

#[test]
fn family6_uncertain_commits_match_standalone_and_replay_all_four_operations() {
    let mut autonomous = agent(AGENT, "Stored agent", AgentStatus::Running, Some(ASSIGNED));
    let Entity::Agent(row) = &mut autonomous else {
        unreachable!("the fixture constructs an agent");
    };
    row.autonomous = Some(true);
    for (op, expected) in CHANGES.into_iter().zip([
        Some(agent(AGENT, "Stored agent", AgentStatus::Idle, None)),
        Some(agent(AGENT, "Stored agent", AgentStatus::Disabled, None)),
        Some(autonomous),
        None,
    ]) {
        within(move || Box::pin(exercise_uncertain_agent_commit(op, expected)));
    }
}
