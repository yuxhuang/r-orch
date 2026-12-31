//! Hosted evidence for the inactive agent change leaf, through W0.

use std::path::Path;

use orch_core::store::{ConfigEntry, ReadSnapshot};
use orch_domain::{Agent, AgentConfig, AgentStatus, ApprovalPolicy};
use orch_engine::NativeRuntime;
use orch_engine::agent_service::project_local_capability;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

use super::*;
use crate::ops::OpContext;
use crate::ops::authored::{agent_authored, definition_document};
use crate::ops::authorization::joined_changes::agent_changes;
use crate::ops::authorization::tests::worker;

const AGENT: &str = "agt_edit";
const RUNNING: &str = "agt_running";
const DECOY: &[u8] = br#"{"defaults":{"agent":{"adapter":"claude","max_turns":90}}}"#;

fn agent(id: &str, name: &str, status: AgentStatus) -> Agent {
    Agent {
        id: id.into(),
        name: name.into(),
        adapter: "codex".into(),
        status,
        role: None,
        config: AgentConfig {
            model: Some("fixture-model".into()),
            approval_policy: Some(ApprovalPolicy::Manual),
            ..AgentConfig::default()
        },
        current_task: None,
        autonomous: Some(false),
        stats: orch_domain::AgentStats {
            tasks_completed: 5,
            ..Default::default()
        },
        last_error: None,
        capabilities: Vec::new(),
        remote: None,
    }
}

fn frame(op: &str, key: Option<&str>, args: Value) -> RequestFrame3 {
    let mut frame = json!({"id": 1, "req": {"op": op, "args": args}});
    if let Some(key) = key {
        frame["key"] = json!(format!("agent-joined-fixture-{key}"));
    }
    RequestFrame3::parse(&frame.to_string()).expect("the fixture request decodes")
}

fn document(kind: &str, value: Value) -> Value {
    json!({"kind": kind, "input": {"format": "json", "document": value.to_string()}})
}

fn applied(result: Result<Executed, ErrorBody>) -> (String, Value) {
    let Executed::Applied(text) = result.expect("the agent change commits") else {
        panic!("the edit must be newly applied");
    };
    let body = serde_json::from_str(&text).expect("the committed reply is JSON");
    (text, body)
}

struct Fixture {
    root: tempfile::TempDir,
    served: ServedProject,
    connection: OpContext,
    authenticated: Authenticated,
    other_agent: Agent,
}

impl Fixture {
    async fn start() -> (Self, NativeRuntime) {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("the fixture marker is created");
        let served = ServedProject::from_root(root.path());
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: owner(&served.key),
            lease: None,
        };
        let fixture = Self {
            root,
            served,
            connection,
            authenticated,
            other_agent: agent(AGENT, "Other project", AgentStatus::Idle),
        };
        let config = Paths::new(fixture.root.path()).config_path();
        std::fs::write(config, DECOY).expect("the fixture file config is written");
        let decoy = Paths::new(fixture.root.path())
            .agent_path(AGENT)
            .expect("the ID is valid");
        std::fs::create_dir_all(decoy.parent().expect("agent folder"))
            .expect("create agent folder");
        std::fs::write(&decoy, fixture.agent_decoy()).expect("the fixture file agent is written");

        let data = fixture.data();
        let storage = open_storage(&data);
        storage
            .transaction(owner(&fixture.served.key), Lane::Entities, |unit| {
                for (key, value) in [
                    ("defaults.agent.adapter", r#""codex""#),
                    ("defaults.agent.max_turns", "17"),
                    ("defaults.agent.approval_policy", r#""manual""#),
                    ("prompt.template", r#""Synthetic custom template""#),
                    ("preapproval", "false"),
                ] {
                    unit.create(Entity::Config(ConfigEntry {
                        key: key.into(),
                        value: value.into(),
                    }))?;
                }
                unit.create(Entity::Agent(Box::new(agent(
                    AGENT,
                    "Own name",
                    AgentStatus::Disabled,
                ))))?;
                unit.create(Entity::Agent(Box::new(agent(
                    RUNNING,
                    "Taken",
                    AgentStatus::Running,
                ))))?;
                Ok(())
            })
            .await
            .expect("the served fixture rows commit");
        let other = fixture.other_agent.clone();
        storage
            .transaction(owner(OTHER), Lane::Entities, move |unit| {
                unit.create(Entity::Agent(Box::new(other)))
            })
            .await
            .expect("the other project's row commits");
        storage.close().await.expect("the seeding writer closes");
        drop(storage);
        let runtime = start(fixture.root.path(), &data, &fixture.served).await;
        (fixture, runtime)
    }

    fn data(&self) -> std::path::PathBuf {
        self.root.path().join("data")
    }

    fn agent_decoy(&self) -> Vec<u8> {
        serde_json::to_vec(&agent(AGENT, "File decoy", AgentStatus::Idle))
            .expect("the synthetic agent encodes")
    }

    fn facts(&self) -> Served<'_> {
        Served {
            project: &self.served.key,
            lease: None,
            now_ms: NOW,
        }
    }

    async fn edit(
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

    async fn assert_refused_before_write(&self, request: &RequestFrame3) {
        let lease = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW + 100,
        };
        let bound = Served {
            lease: Some(&lease),
            ..self.facts()
        };
        for caller in [task(), worker(), owner(OTHER)] {
            let is_owner = matches!(caller.principal, Principal::Owner { .. });
            let record = Authenticated {
                session_id: self.connection.session_id,
                caller: Caller {
                    project: if is_owner {
                        OTHER.into()
                    } else {
                        self.served.key.clone()
                    },
                    ..caller
                },
                lease: Some(lease.clone()),
            };
            assert_error(
                agent_changes::run(
                    &bound,
                    &self.connection,
                    Some(&record),
                    request,
                    never_write,
                )
                .await,
                ErrorCode::NotPermitted,
            );
        }
    }

    async fn finish(&self, expected: &[(&str, &str, u64)], edited: &[&Value]) {
        let data = self.data();
        let storage = open_storage(&data);
        let view = storage
            .read(owner(&self.served.key))
            .await
            .expect("read the served project");
        let agents = view
            .list(&Filter::Agents, &PageRequest::default())
            .await
            .expect("list served agents");
        assert!(agents.next_cursor.is_none());
        assert_eq!(
            agents.items.len(),
            expected.len() + 1,
            "plus the seeded running agent"
        );
        for (id, name, revision) in expected {
            let (agent, stored) = read_agent(view.as_ref(), id).await;
            assert_eq!(agent.name, *name);
            assert_eq!(stored, *revision);
        }
        for reply in edited {
            let id = reply["id"].as_str().expect("the edited agent has an ID");
            let (mut stored, revision) = read_agent(view.as_ref(), id).await;
            assert!(
                stored.capabilities.is_empty(),
                "the host capability is not stored"
            );
            project_local_capability(&mut stored);
            let mut stored = serde_json::to_value(stored).expect("the reopened agent encodes");
            stored["revision"] = json!(revision);
            assert_eq!(&stored, *reply);
        }
        let (running, revision) = read_agent(view.as_ref(), RUNNING).await;
        assert_eq!(revision, 1);
        assert_eq!(running, agent(RUNNING, "Taken", AgentStatus::Running));
        let setting = view
            .get(EntityKind::Config, "preapproval")
            .await
            .expect("read project preapproval")
            .expect("preapproval exists");
        assert_eq!(setting.revision.get(), 1);
        assert_eq!(
            setting.entity,
            Entity::Config(ConfigEntry {
                key: "preapproval".into(),
                value: "false".into()
            })
        );
        assert_no_work(view.as_ref()).await;
        drop(view);
        let other = storage
            .read(owner(OTHER))
            .await
            .expect("read the other project");
        let (agent, revision) = read_agent(other.as_ref(), AGENT).await;
        assert_eq!(
            other
                .list(&Filter::Agents, &PageRequest::default())
                .await
                .expect("list other agents")
                .items
                .len(),
            1
        );
        assert_eq!(agent, self.other_agent);
        assert_eq!(revision, 1);
        assert_no_work(other.as_ref()).await;
        drop(other);
        storage.close().await.expect("close the reopened storage");
        drop(storage);

        let project = self.served.key.clone();
        tokio::task::spawn_blocking(move || assert_no_intents(&data, &project))
            .await
            .expect("the read-only intent check succeeds");
        let paths = Paths::new(self.root.path());
        assert_eq!(
            std::fs::read(paths.config_path()).expect("read the file config decoy"),
            DECOY
        );
        assert_eq!(
            std::fs::read(paths.agent_path(AGENT).expect("the ID is valid"))
                .expect("read the file agent decoy"),
            self.agent_decoy()
        );
    }
}

fn never_write(
    _: Caller,
    _: WriteWork,
) -> std::future::Ready<Result<WriteAttempt, NativeReadError>> {
    panic!("refusal must precede the write factory");
}

async fn read_agent(view: &dyn ReadSnapshot, id: &str) -> (Agent, u64) {
    let row = view
        .get(EntityKind::Agent, id)
        .await
        .expect("read the agent")
        .expect("the agent exists");
    let Entity::Agent(agent) = row.entity else {
        panic!("the row is an agent")
    };
    (*agent, row.revision.get())
}

async fn assert_no_work(view: &dyn ReadSnapshot) {
    let runs = Filter::Runs {
        task: None,
        agent: None,
        finished_since: None,
    };
    assert!(
        view.list(&runs, &PageRequest::default())
            .await
            .expect("read the runs")
            .items
            .is_empty()
    );
    assert!(
        view.read_leases()
            .await
            .expect("read the leases")
            .is_empty()
    );
}

fn assert_no_intents(data: &Path, project: &str) {
    let directory = DataDir::acquire(data, &holder()).expect("reopen the fixture directory");
    let reader = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open the fixture database read-only");
    for project in [project, OTHER] {
        // A completed intent still means work was given out.
        let count: i64 = reader
            .query_row(
                "SELECT COUNT(*) FROM intents WHERE project_id = ?1",
                [project],
                |row| row.get(0),
            )
            .expect("count all fixture intents");
        assert_eq!(count, 0, "unexpected intents in project {project}");
    }
}

#[test]
fn joined_agent_create_uses_stored_defaults_and_serializes_duplicate_names() {
    within(|| async {
        let (fixture, runtime) = Fixture::start().await;
        let create = |key, name| {
            frame(
                "agent.create",
                Some(key),
                json!({"name": name, "adapter": ""}),
            )
        };
        let left = create("left", "Unique name");
        let right = create("right", "  Unique name  ");
        fixture.assert_refused_before_write(&left).await;
        let (first, second) = tokio::join!(
            fixture.edit(&runtime, &left),
            fixture.edit(&runtime, &right)
        );
        let (winner, loser, committed, refused) = if first.is_ok() {
            (&left, "right", first, second)
        } else {
            (&right, "left", second, first)
        };
        assert_error(refused, ErrorCode::InvalidArguments);
        let (payload, reply) = applied(committed);
        let agent = &reply["agent"];
        let id = agent["id"].as_str().expect("the new agent ID is text");
        assert_eq!(agent["name"], "Unique name");
        assert_eq!(agent["revision"], 1);
        assert_eq!(agent["adapter"], "codex");
        assert_eq!(agent["config"]["max_turns"], 17);
        assert_eq!(agent["config"]["approval_policy"], "manual");
        assert_eq!(
            fixture
                .edit(&runtime, winner)
                .await
                .expect("the winning key replays"),
            Executed::Replayed(Some(payload))
        );
        let winning_key = if loser == "left" { "right" } else { "left" };
        assert_error(
            fixture
                .edit(&runtime, &create(winning_key, "Another name"))
                .await,
            ErrorCode::Conflict,
        );
        let (_, retried_agent) =
            applied(fixture.edit(&runtime, &create(loser, "Retried name")).await);
        let retried = retried_agent["agent"]["id"]
            .as_str()
            .expect("the reused key creates a second agent");
        stop_and_reopen(runtime, &fixture.data()).await;
        fixture
            .finish(
                &[
                    (AGENT, "Own name", 1),
                    (id, "Unique name", 1),
                    (retried, "Retried name", 1),
                ],
                &[agent, &retried_agent["agent"]],
            )
            .await;
    });
}

#[test]
fn joined_agent_field_edits_normalize_shell_and_rollback_refusals() {
    within(|| async {
        let (fixture, runtime) = Fixture::start().await;
        let update = |key, args| frame("agent.update_fields", Some(key), args);
        let edit = update(
            "shell",
            json!({
                "id": AGENT, "name": " Own name ", "adapter": "shell", "command": "  fixture-command  ",
                "expected_revision": 1, "model": {"set": "ignored-model"}, "effort": {"set": "low"},
                "role_summary": {"set": "  Fixture summary  "}
            }),
        );
        fixture.assert_refused_before_write(&edit).await;
        for args in [
            json!({"id": AGENT, "name": "Taken"}),
            json!({"id": AGENT, "adapter": "shell"}),
            json!({"id": AGENT, "adapter": "shell", "command": "fixture-command", "effort": {"set": "xhigh"}}),
            json!({"id": AGENT, "prompt_mode": {"set": "eco"}}),
            json!({"id": AGENT, "role_summary": {"set": "   "}}),
            json!({"id": "agt_edit@remote", "name": "Other"}),
        ] {
            assert_error(
                fixture.edit(&runtime, &update("shell", args)).await,
                ErrorCode::InvalidArguments,
            );
        }
        let (payload, reply) = applied(fixture.edit(&runtime, &edit).await);
        let agent = &reply["agent"];
        assert_eq!(agent["revision"], 2);
        assert_eq!(agent["status"], "disabled");
        assert_eq!(agent["config"]["command"], "fixture-command");
        assert_eq!(agent["config"]["approval_policy"], "auto");
        assert_eq!(agent["config"]["role_summary"], "Fixture summary");
        assert!(agent["config"].get("model").is_none());
        assert!(agent["config"].get("effort").is_none());
        assert!(
            !reply["diagnostics"]
                .as_array()
                .expect("diagnostic list")
                .is_empty()
        );
        assert_eq!(
            fixture
                .edit(&runtime, &edit)
                .await
                .expect("replay precedes stale comparison"),
            Executed::Replayed(Some(payload))
        );
        assert_error(
            fixture
                .edit(
                    &runtime,
                    &update("stale", json!({"id": AGENT, "expected_revision": 1})),
                )
                .await,
            ErrorCode::StaleRevision,
        );
        stop_and_reopen(runtime, &fixture.data()).await;
        fixture.finish(&[(AGENT, "Own name", 2)], &[agent]).await;
    });
}

#[test]
fn joined_agent_definitions_compare_digest_and_revision_in_the_unit() {
    within(|| async {
        let (fixture, runtime) = Fixture::start().await;
        let initial = agent(AGENT, "Own name", AgentStatus::Disabled);
        let authored = agent_authored(&initial);
        let digest = definition_document(&authored)
            .expect("the authored digest is available")
            .digest;
        let definition = |key, id, expected, definition| {
            frame(
                "agent.definition.apply",
                key,
                json!({
                    "id": id, "definition": definition, "expected_revision": expected,
                }),
            )
        };
        let mut shown = initial.clone();
        project_local_capability(&mut shown);
        let shown = serde_json::to_value(shown).expect("the shown definition encodes");
        let no_op = definition(None, AGENT, 1, document("update", shown));
        fixture.assert_refused_before_write(&no_op).await;
        let (_, reply) = applied(fixture.edit(&runtime, &no_op).await);
        assert_eq!(reply["agent"]["revision"], 1);

        let transfer = definition(
            Some("transfer"),
            AGENT,
            1,
            json!({
                "kind": "patch", "input": {"format": "json", "input_transfer": "synthetic-transfer"},
            }),
        );
        let refusal = agent_changes::run(
            &fixture.facts(),
            &fixture.connection,
            Some(&fixture.authenticated),
            &transfer,
            never_write,
        )
        .await
        .expect_err("a keyed transfer is refused before storage");
        assert_eq!(refusal.code, ErrorCode::InvalidArguments);
        assert_eq!(refusal.execution, Execution::NotExecuted);
        assert_eq!(
            refusal.message.as_str(),
            "a request key cannot be used with a definition input transfer"
        );

        for (id, body) in [
            (RUNNING, json!({"name": "Running edit"})),
            ("agt_edit@remote", json!({"name": "Remote edit"})),
            (AGENT, json!({"id": "agt_replacement"})),
            (AGENT, json!({"capabilities": ["foreign-capability"]})),
            (AGENT, json!({"config": {"max_turns": 0}})),
            (AGENT, json!({"name": "Taken"})),
        ] {
            let refused = definition(Some("mutate"), id, 1, document("patch", body));
            assert_error(
                fixture.edit(&runtime, &refused).await,
                ErrorCode::InvalidArguments,
            );
        }
        let mut replacement = authored;
        replacement["name"] = json!("Edited name");
        let mut input = document("update", replacement);
        input["base_digest"] = json!(digest);
        let update = definition(Some("mutate"), AGENT, 1, input);
        let (payload, reply) = applied(fixture.edit(&runtime, &update).await);
        assert_eq!(reply["agent"]["revision"], 2);
        assert_eq!(reply["agent"]["stats"]["tasks_completed"], 5);
        assert_eq!(reply["agent"]["status"], "disabled");
        assert_eq!(reply["agent"]["autonomous"], false);
        assert_eq!(
            fixture
                .edit(&runtime, &update)
                .await
                .expect("the old revision and digest may replay"),
            Executed::Replayed(Some(payload))
        );

        let mut stale_digest = document("patch", json!({"role": "Changed"}));
        stale_digest["base_digest"] = json!(digest);
        assert_error(
            fixture
                .edit(&runtime, &definition(None, AGENT, 2, stale_digest))
                .await,
            ErrorCode::Conflict,
        );
        assert_error(
            fixture
                .edit(
                    &runtime,
                    &definition(None, AGENT, 1, document("patch", json!({}))),
                )
                .await,
            ErrorCode::StaleRevision,
        );
        let patch = definition(
            Some("patch"),
            AGENT,
            2,
            document("patch", json!({"role": "Changed"})),
        );
        let (_, reply) = applied(fixture.edit(&runtime, &patch).await);
        assert_eq!(reply["agent"]["revision"], 3);
        assert_eq!(reply["agent"]["role"], "Changed");
        assert_error(
            fixture
                .edit(
                    &runtime,
                    &definition(
                        Some("patch"),
                        AGENT,
                        2,
                        document("patch", json!({"role": "Another"})),
                    ),
                )
                .await,
            ErrorCode::Conflict,
        );
        stop_and_reopen(runtime, &fixture.data()).await;
        fixture
            .finish(&[(AGENT, "Edited name", 3)], &[&reply["agent"]])
            .await;
    });
}

#[test]
fn joined_agent_edit_settles_after_the_waiter_is_dropped_and_stop_begins() {
    within(|| async {
        let (fixture, runtime) = Fixture::start().await;
        let request = frame(
            "agent.update_fields",
            Some("lost-waiter"),
            json!({
                "id": AGENT, "name": "Committed after Stop", "expected_revision": 1,
            }),
        );
        let (started, entry) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        {
            let facts = fixture.facts();
            let pending = agent_changes::run(
                &facts,
                &fixture.connection,
                Some(&fixture.authenticated),
                &request,
                |caller, work| {
                    runtime.write(
                        caller,
                        Box::new(move |unit| {
                            work(unit)?;
                            started
                                .send(())
                                .expect("the test awaits the completed change callback");
                            held.recv_timeout(Duration::from_secs(3))
                                .expect("the test releases the writer");
                            Ok(())
                        }),
                    )
                },
            );
            tokio::pin!(pending);
            tokio::select! {
                result = &mut pending => panic!("the held transaction returned early: {result:?}"),
                entry = entry => entry.expect("the real change ran in the admitted unit"),
            }
        }
        let mut stop = runtime.stop();
        let data = fixture.data();
        assert!(
            DataDir::acquire(&data, &holder()).is_err(),
            "the held unit keeps the lock"
        );
        release
            .send(())
            .expect("the admitted writer still owns the unit");
        let outcome = stop
            .wait()
            .await
            .as_ref()
            .expect("the joined Stop succeeds");
        assert!(outcome.workspace_outstanding.is_empty());
        fixture
            .finish(&[(AGENT, "Committed after Stop", 2)], &[])
            .await;
    });
}
