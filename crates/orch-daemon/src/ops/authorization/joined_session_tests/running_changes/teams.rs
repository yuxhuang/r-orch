//! Team changes through the joined writer, against invented SQLite rows.
//! Nothing here gives out work.

use std::path::PathBuf;

use orch_core::store::leases::Lease;
use orch_core::store::{
    Caller, Entity, EntityKind, Filter, Lane, PageRequest, Storage, StorageExt,
};
use orch_domain::{PartialTeamConfig, Team, TeamMemberRole, TeamStatus};
use orch_engine::container::NativeRuntime;
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::v3::request::RequestFrame3;
use orch_proto::v3::revision::Versioned;
use serde_json::{Value, json};

use super::super::{ServedProject, start, stop_and_reopen, within};
use super::goal::unexpected_writer;
use super::{
    NOW, OTHER, TASK, assert_error, assert_no_intents, assert_no_work, open_storage, owner,
};
use crate::ops::OpContext;
use crate::ops::authorization::joined_changes::AdmittedChange;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::{session, task};
use crate::ops::protocol3::Executed;

pub(super) const NOW_TEXT: &str = "2026-01-01T00:00:00.000Z";
pub(super) const SEEDED: &str = "2025-12-01T00:00:00.000Z";

pub(super) fn request(op: &str, key: &str, args: Value) -> RequestFrame3 {
    RequestFrame3::parse(
        &json!({"id": 7, "key": format!("joined-team-message-fixture-{key}"), "req": {
            "op": op, "args": args
        }})
        .to_string(),
    )
    .expect("the change request decodes")
}

pub(super) fn agent_row(id: &str, status: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "status": status, "adapter": "shell", "config": {},
            "stats": {
                "tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0
            }
        }))
        .expect("the synthetic agent is valid"),
    ))
}

pub(super) fn team_row(id: &str, name: &str, lead: &str) -> Entity {
    Entity::Team(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": name, "status": "active",
            "members": [{"agent_id": lead, "role": "lead", "joined_at": SEEDED}],
            "task_pool": [], "lead_agent_id": lead, "created_at": SEEDED,
            "updated_at": SEEDED, "config": {"auto_claim": false}
        }))
        .expect("the synthetic team is valid"),
    ))
}

/// A served project and another one in the same invented database, a running
/// joined owner, and legacy files that no change may read or write.
pub(super) struct Fixture {
    root: tempfile::TempDir,
    data: PathBuf,
    served: ServedProject,
    pub(super) runtime: NativeRuntime,
    pub(super) connection: OpContext,
    authenticated: Authenticated,
    foreign: Vec<Entity>,
    decoys: Vec<(PathBuf, Vec<u8>)>,
}

impl Fixture {
    /// `foreign` shares ids and names with rows the test changes.
    pub(super) async fn new(rows: Vec<Entity>, foreign: Vec<Entity>) -> Self {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("create the project marker");
        let served = ServedProject::from_root(root.path());
        let data = root.path().join("data");

        let paths = Paths::new(root.path());
        let decoys: Vec<(PathBuf, Vec<u8>)> = [
            paths.team_path("team_edit"),
            paths.message_path("msg_seeded"),
            paths.agent_path("agt_lead"),
        ]
        .into_iter()
        .map(|path| {
            (
                path.expect("a valid decoy ID"),
                json!({"name": "File decoy"}).to_string().into_bytes(),
            )
        })
        .collect();
        for (path, bytes) in &decoys {
            std::fs::create_dir_all(path.parent().expect("the decoy has a parent"))
                .expect("create the decoy directory");
            std::fs::write(path, bytes).expect("write the decoy");
        }

        let storage = open_storage(&data);
        let other = foreign.clone();
        storage
            .transaction(owner(OTHER), Lane::Entities, move |unit| {
                for row in other {
                    unit.create(row)?;
                }
                Ok(())
            })
            .await
            .expect("seed the other project");
        storage
            .transaction(owner(&served.key), Lane::Entities, move |unit| {
                for row in rows {
                    unit.create(row)?;
                }
                Ok(())
            })
            .await
            .expect("seed the served project");
        storage.close().await.expect("close the seeding storage");
        drop(storage);
        let runtime = start(root.path(), &data, &served).await;
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: owner(&served.key),
            lease: None,
        };
        Self {
            root,
            data,
            served,
            runtime,
            connection,
            authenticated,
            foreign,
            decoys,
        }
    }

    pub(super) fn admit(&self, request: &RequestFrame3) -> AdmittedChange {
        let facts = Served {
            project: &self.served.key,
            lease: None,
            now_ms: NOW,
        };
        AdmittedChange::admit(&facts, &self.connection, Some(&self.authenticated), request)
            .expect("the owner is admitted")
    }

    /// A lease held now and the task session bound to it.
    pub(super) fn task_session(&self) -> (Lease, Authenticated) {
        let lease = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: NOW + 100,
        };
        let authenticated = Authenticated {
            session_id: self.connection.session_id,
            caller: Caller {
                project: self.served.key.clone(),
                ..task()
            },
            lease: Some(lease.clone()),
        };
        (lease, authenticated)
    }

    pub(super) fn served_key(&self) -> &str {
        &self.served.key
    }

    async fn run(&self, request: &RequestFrame3) -> Result<Option<Executed>, ErrorBody> {
        self.admit(request)
            .run_team_change(|caller, work| self.runtime.write(caller, work))
            .await
    }

    async fn applied(&self, request: &RequestFrame3) -> String {
        let Some(Executed::Applied(result)) =
            self.run(request).await.expect("the team change settles")
        else {
            panic!("the team change must apply");
        };
        result
    }

    async fn team_after(&self, request: &RequestFrame3) -> (Team, u64) {
        let reply: Versioned<Team> =
            serde_json::from_str(&self.applied(request).await).expect("a versioned team");
        (reply.entity, reply.revision.get())
    }

    /// Refused with 1.0's message, nothing executed.
    async fn refuses(&self, request: &RequestFrame3, code: ErrorCode, message: &str) {
        let outcome = self.run(request).await;
        let error = outcome.as_ref().expect_err("the change must be refused");
        assert_eq!(error.message.as_str(), message);
        assert_error(outcome, code);
    }

    async fn team(&self, id: &str) -> (Team, u64) {
        let id = id.to_owned();
        self.runtime
            .read(owner(&self.served.key), move |snapshot| {
                Box::pin(async move {
                    let row = snapshot
                        .get(EntityKind::Team, &id)
                        .await
                        .expect("the team is readable")
                        .expect("the team is stored");
                    let Entity::Team(team) = row.entity else {
                        panic!("the row is a team");
                    };
                    (*team, row.revision.get())
                })
            })
            .await
            .expect("the joined read settles")
    }

    pub(super) async fn count(&self, filter: Filter) -> usize {
        self.runtime
            .read(owner(&self.served.key), move |snapshot| {
                Box::pin(async move {
                    snapshot
                        .list(&filter, &PageRequest::default())
                        .await
                        .expect("the rows are readable")
                        .items
                        .len()
                })
            })
            .await
            .expect("the joined read settles")
    }

    /// Stop, reopen, and check what no change here may touch. What is left is
    /// the invented directory and its database, for reading back.
    pub(super) async fn finish(self) -> (tempfile::TempDir, PathBuf, String) {
        stop_and_reopen(self.runtime, &self.data).await;
        let storage = open_storage(&self.data);
        let view = storage
            .read(owner(OTHER))
            .await
            .expect("open the other project");
        for expected in &self.foreign {
            let row = view
                .get(expected.kind(), expected.id())
                .await
                .expect("read the other project")
                .expect("the other project's row exists");
            assert_eq!(row.revision.get(), 1);
            assert_eq!(&row.entity, expected);
        }
        assert_no_work(view.as_ref()).await;
        drop(view);
        let view = storage
            .read(owner(&self.served.key))
            .await
            .expect("open the served project");
        assert_no_work(view.as_ref()).await;
        drop(view);
        storage.close().await.expect("close the reopened fixture");
        drop(storage);
        assert_no_intents(&self.data, &self.served.key).await;
        for (path, bytes) in &self.decoys {
            assert_eq!(&std::fs::read(path).expect("read the file decoy"), bytes);
            let siblings = std::fs::read_dir(path.parent().expect("the decoy has a parent"))
                .expect("list the legacy directory")
                .count();
            assert_eq!(siblings, 1, "no change writes a legacy file");
        }
        (self.root, self.data, self.served.key)
    }
}

fn roles(team: &Team) -> Vec<(&str, TeamMemberRole)> {
    team.members
        .iter()
        .map(|member| (member.agent_id.as_str(), member.role))
        .collect()
}

async fn fixture() -> Fixture {
    Fixture::new(
        vec![
            agent_row("agt_lead", "idle"),
            agent_row("agt_a", "idle"),
            team_row("team_edit", "Seeded team", "agt_lead"),
        ],
        vec![
            agent_row("agt_lead", "idle"),
            team_row("team_edit", "Squad", "agt_lead"),
        ],
    )
    .await
}

async fn exercise_creation() {
    let fixture = fixture().await;
    let create = |key, args| request("team.create", key, args);

    for (args, message) in [
        (
            json!({"name": " \t", "lead_agent_id": "agt_lead"}),
            "Team name is required",
        ),
        (
            json!({"name": "New", "lead_agent_id": "agt_missing"}),
            "Lead agent not found: agt_missing",
        ),
        (
            json!({"name": "  Seeded team ", "lead_agent_id": "agt_lead"}),
            "Team \"  Seeded team \" already exists",
        ),
        (
            json!({
                "name": "New", "lead_agent_id": "agt_lead",
                "member_agent_ids": ["agt_a", "agt_missing"]
            }),
            "Member agent not found: agt_missing",
        ),
    ] {
        fixture
            .refuses(&create("first", args), ErrorCode::InvalidArguments, message)
            .await;
    }
    assert_eq!(fixture.count(Filter::Teams).await, 1);

    // No refusal stored the key. The name is free in this project although the
    // other one holds it. A repeat is dropped only when it names the lead.
    let first = create(
        "first",
        json!({
            "name": "  Squad ", "description": " body ", "lead_agent_id": "agt_lead",
            "member_agent_ids": ["agt_lead", "agt_a", "agt_a"], "max_concurrent_tasks": 3
        }),
    );
    let result = fixture.applied(&first).await;
    let reply: Versioned<Team> = serde_json::from_str(&result).expect("a versioned team");
    assert_eq!(reply.revision.get(), 1);
    let team = reply.entity;
    assert!(team.id.starts_with("team_"));
    assert_eq!(team.name, "Squad");
    assert_eq!(team.description.as_deref(), Some(" body "));
    assert_eq!(team.status, TeamStatus::Active);
    assert_eq!(
        roles(&team),
        [
            ("agt_lead", TeamMemberRole::Lead),
            ("agt_a", TeamMemberRole::Member),
            ("agt_a", TeamMemberRole::Member),
        ]
    );
    assert!(team.task_pool.is_empty());
    assert_eq!(team.lead_agent_id, "agt_lead");
    assert_eq!(team.created_at, NOW_TEXT);
    assert_eq!(team.updated_at, NOW_TEXT);
    let config = PartialTeamConfig {
        max_concurrent_tasks: Some(3),
        ..Default::default()
    };
    assert_eq!(team.config, config.resolve());
    assert_eq!(fixture.team(&team.id).await, (team.clone(), 1));

    assert_eq!(
        fixture.run(&first).await.expect("the same key replays"),
        Some(Executed::Replayed(Some(result)))
    );
    assert_error(
        fixture
            .run(&create(
                "first",
                json!({"name": "Another", "lead_agent_id": "agt_lead"}),
            ))
            .await,
        ErrorCode::Conflict,
    );
    assert_eq!(fixture.count(Filter::Teams).await, 2);

    // A task holding a live lease is refused before the writer, so before the
    // stored key is looked up.
    let (lease, authenticated) = fixture.task_session();
    let facts = Served {
        project: fixture.served_key(),
        lease: Some(&lease),
        now_ms: NOW,
    };
    let outcome =
        match AdmittedChange::admit(&facts, &fixture.connection, Some(&authenticated), &first) {
            Err(error) => Err(error),
            Ok(admitted) => admitted.run_team_change(unexpected_writer).await,
        };
    assert_error(outcome, ErrorCode::NotPermitted);
    // Another family's request is outside this cut.
    assert_eq!(
        fixture
            .admit(&request(
                "goal.create",
                "other-family",
                json!({"title": "Held"})
            ))
            .run_team_change(unexpected_writer)
            .await
            .expect("the private cut declines the request"),
        None
    );

    let (_root, data, project) = fixture.finish().await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&project))
        .await
        .expect("reopen the served project");
    let row = view
        .get(EntityKind::Team, &team.id)
        .await
        .expect("the team is readable")
        .expect("the created team survives the reopen");
    assert_eq!(row.revision.get(), 1);
    assert_eq!(row.entity, Entity::Team(Box::new(team)));
    drop(view);
    storage.close().await.expect("close the reopened fixture");
}

#[test]
fn joined_team_creation_keeps_the_1_0_rules_and_is_keyed_within_its_project() {
    within(exercise_creation);
}

async fn exercise_edits() {
    let fixture = fixture().await;
    let edit = |op: &str, key: &str, mut args: Value| {
        args["team_id"] = json!("team_edit");
        request(op, key, args)
    };
    let seeded = fixture.team("team_edit").await;

    let absent = request(
        "team.join",
        "absent",
        json!({"team_id": "team_absent", "agent_id": "agt_a"}),
    );
    fixture
        .refuses(&absent, ErrorCode::NotFound, "Team not found: team_absent")
        .await;
    for (op, args, message) in [
        (
            "team.join",
            json!({"agent_id": "agt_lead"}),
            "Agent agt_lead is already a member of team team_edit",
        ),
        (
            "team.join",
            json!({"agent_id": "agt_missing"}),
            "Agent not found: agt_missing",
        ),
        (
            "team.leave",
            json!({"agent_id": "agt_lead"}),
            "Lead cannot leave team. Disband the team or transfer lead first.",
        ),
        (
            "team.add_task",
            json!({"task_id": "tsk_absent"}),
            "Task not found: tsk_absent",
        ),
        (
            "team.set_lead",
            json!({"agent_id": "agt_a"}),
            "Agent agt_a is not a member of team team_edit",
        ),
    ] {
        fixture
            .refuses(
                &edit(op, "refused", args),
                ErrorCode::InvalidArguments,
                message,
            )
            .await;
    }
    assert_eq!(fixture.team("team_edit").await, seeded);

    let join = edit(
        "team.join",
        "join",
        json!({"agent_id": "agt_a", "expected_revision": 1}),
    );
    let joined = fixture.applied(&join).await;
    let (team, revision) = fixture.team("team_edit").await;
    assert_eq!(revision, 2);
    assert_eq!(
        roles(&team),
        [
            ("agt_lead", TeamMemberRole::Lead),
            ("agt_a", TeamMemberRole::Member),
        ]
    );
    assert_eq!(team.members[1].joined_at, NOW_TEXT);
    assert_eq!(team.created_at, SEEDED);
    assert_eq!(team.updated_at, NOW_TEXT);
    assert_eq!(
        fixture.run(&join).await.expect("the same key replays"),
        Some(Executed::Replayed(Some(joined)))
    );
    assert_error(
        fixture
            .run(&edit("team.join", "join", json!({"agent_id": "agt_lead"})))
            .await,
        ErrorCode::Conflict,
    );
    for (op, args) in [
        ("team.leave", json!({"agent_id": "agt_a"})),
        ("team.add_task", json!({"task_id": TASK})),
        ("team.remove_task", json!({"task_id": TASK})),
        ("team.set_lead", json!({"agent_id": "agt_a"})),
    ] {
        let mut args = args;
        args["expected_revision"] = json!(1);
        assert_error(
            fixture.run(&edit(op, "stale", args)).await,
            ErrorCode::StaleRevision,
        );
    }
    assert_error(
        fixture
            .run(&request(
                "team.disband",
                "stale",
                json!({"id": "team_edit", "expected_revision": 1}),
            ))
            .await,
        ErrorCode::StaleRevision,
    );
    assert_eq!(fixture.team("team_edit").await, (team, 2));

    let (team, revision) = fixture
        .team_after(&edit(
            "team.set_lead",
            "lead",
            json!({"agent_id": "agt_a", "expected_revision": 2}),
        ))
        .await;
    assert_eq!(revision, 3);
    assert_eq!(team.lead_agent_id, "agt_a");
    assert_eq!(
        roles(&team),
        [
            ("agt_lead", TeamMemberRole::Member),
            ("agt_a", TeamMemberRole::Lead),
        ]
    );
    // Naming the present lead keeps it.
    let (team, revision) = fixture
        .team_after(&edit(
            "team.set_lead",
            "same-lead",
            json!({"agent_id": "agt_a"}),
        ))
        .await;
    assert_eq!(revision, 4);
    assert_eq!(roles(&team)[1], ("agt_a", TeamMemberRole::Lead));

    let (team, revision) = fixture
        .team_after(&edit("team.add_task", "add", json!({"task_id": TASK})))
        .await;
    assert_eq!(
        (team.task_pool.clone(), revision),
        (vec![TASK.to_owned()], 5)
    );
    // A task already pooled writes nothing.
    assert_eq!(
        fixture
            .team_after(&edit("team.add_task", "again", json!({"task_id": TASK})))
            .await,
        (team, 5)
    );
    let (team, revision) = fixture
        .team_after(&edit(
            "team.remove_task",
            "remove",
            json!({"task_id": TASK}),
        ))
        .await;
    assert!(team.task_pool.is_empty());
    assert_eq!(revision, 6);

    let (team, revision) = fixture
        .team_after(&edit(
            "team.leave",
            "leave",
            json!({"agent_id": "agt_lead"}),
        ))
        .await;
    assert_eq!(roles(&team), [("agt_a", TeamMemberRole::Lead)]);
    assert_eq!(revision, 7);
    // Leaving a team one is not in still saves it, as 1.0 did.
    let (_, revision) = fixture
        .team_after(&edit(
            "team.leave",
            "non-member",
            json!({"agent_id": "agt_lead"}),
        ))
        .await;
    assert_eq!(revision, 8);

    let disband = request(
        "team.disband",
        "disband",
        json!({"id": "team_edit", "expected_revision": 8}),
    );
    assert_eq!(fixture.applied(&disband).await, "null");
    assert_eq!(
        fixture.run(&disband).await.expect("the same key replays"),
        Some(Executed::Replayed(Some("null".into())))
    );
    let (team, revision) = fixture.team("team_edit").await;
    assert_eq!(team.status, TeamStatus::Disbanded);
    assert_eq!(roles(&team), [("agt_a", TeamMemberRole::Lead)]);
    assert_eq!(revision, 9);

    let (_root, data, project) = fixture.finish().await;
    let storage = open_storage(&data);
    let view = storage
        .read(owner(&project))
        .await
        .expect("reopen the served project");
    let row = view
        .get(EntityKind::Team, "team_edit")
        .await
        .expect("the team is readable")
        .expect("the disbanded team is kept");
    assert_eq!(row.revision.get(), 9);
    assert_eq!(row.entity, Entity::Team(Box::new(team)));
    drop(view);
    storage.close().await.expect("close the reopened fixture");
}

#[test]
fn joined_team_edits_check_the_revision_and_leave_a_refused_team_unchanged() {
    within(exercise_edits);
}
