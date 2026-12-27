//! Team reads through the running owner: point reads from its admitted
//! snapshot, and `team.list` from its charged page.
use super::{
    AdmittedRead, COMMIT, Fixture, NOW, SEEDED_TASK, answer, assert_refused, cli, fixture, frame,
    holder, open_storage, owner, record, result, served_facts, start, stop_and_reopen, task,
    within, work_state, worker,
};
use crate::ops::OpContext;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::read_reply::ReadReply;
use orch_core::clock::iso_from_epoch_ms;
use orch_core::store::{Caller, Entity, Lane, StorageExt, leases::Lease};
use orch_domain::{Team, TeamMember, TeamMemberRole, TeamStatus};
use orch_engine::container::NativeRuntime;
use orch_infra::data_dir::DataDir;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_infra::storage::Paths;
use orch_proto::error::{ErrorBody, ErrorCode};
use orch_proto::ops::Request;
use orch_proto::v3::page::{MAX_LIMIT, invalid_cursor_error};
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};
use std::cell::Cell;
use std::path::PathBuf;

const OTHER: &str = "synthetic-other";
const MEMBER: &str = "agt_team_member";
const ABSENT: &str = "agt_file_only";
const FIRST: &str = "team_a";
const LAST: &str = "team_z";
const FILE_ONLY: &str = "team_file_only";
/// What a charged Team page reserves before any row: one reply's workspace.
const REPLY_WORKSPACE: usize = 8 * 1024 * 1024;

fn team(id: &str, name: &str, status: TeamStatus, member: &str) -> Team {
    Team {
        id: id.into(),
        name: name.into(),
        description: None,
        status,
        members: vec![TeamMember {
            agent_id: member.into(),
            role: TeamMemberRole::Lead,
            joined_at: iso_from_epoch_ms(NOW),
        }],
        task_pool: Vec::new(),
        lead_agent_id: member.into(),
        created_at: iso_from_epoch_ms(NOW),
        updated_at: iso_from_epoch_ms(NOW),
        config: Default::default(),
    }
}

fn team_get(id: &str) -> RequestFrame3 {
    frame("team.get", json!({ "id": id }))
}

fn for_agent(id: &str) -> RequestFrame3 {
    frame("team.for_agent", json!({ "agent_id": id }))
}

fn team_list(sort: &str, cursor: Option<&str>) -> RequestFrame3 {
    let mut args = json!({ "limit": 1, "sort": sort, "with_count": true });
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor);
    }
    frame("team.list", args)
}

/// [`answer`] for every Team read: `team.list` takes its page from the owner's
/// charged entry and the point reads take its snapshot.
async fn answer_team(
    runtime: &NativeRuntime,
    served: &Served<'_>,
    connection: &OpContext,
    authenticated: Option<&Authenticated>,
    request: &RequestFrame3,
    asked: &Cell<usize>,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::TeamList(_)) {
        return answer(
            served,
            connection,
            authenticated,
            request,
            asked,
            |caller, work| runtime.read(caller, work),
        )
        .await;
    }
    AdmittedRead::admit(served, connection, authenticated, request, COMMIT)?
        .run_team_list(|caller, page, work| {
            asked.set(asked.get() + 1);
            runtime.read_team_page(caller, page, work)
        })
        .await
}

async fn seed_teams(fixture: &Fixture, filler: u32) -> (PathBuf, Vec<u8>) {
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(&fixture.served.key), Lane::Entities, move |unit| {
            // Insert in reverse ID order. The earlier ID is a disbanded team
            // containing the same member, followed by any nonmatching teams.
            unit.create(Entity::Team(Box::new(team(
                LAST,
                "Current team",
                TeamStatus::Active,
                MEMBER,
            ))))?;
            for index in 0..filler {
                unit.create(Entity::Team(Box::new(team(
                    &format!("team_f{index:04}"),
                    "Unrelated team",
                    TeamStatus::Active,
                    "agt_unrelated",
                ))))?;
            }
            let old = unit.create(Entity::Team(Box::new(team(
                FIRST,
                "Old name",
                TeamStatus::Disbanded,
                MEMBER,
            ))))?;
            unit.update(
                Entity::Team(Box::new(team(
                    FIRST,
                    "Former team",
                    TeamStatus::Disbanded,
                    MEMBER,
                ))),
                old.revision,
            )?;
            Ok(())
        })
        .await
        .expect("the served project's teams are stored");
    storage
        .transaction(owner(OTHER), Lane::Entities, |unit| {
            unit.create(Entity::Team(Box::new(team(
                FIRST,
                "Other project's team",
                TeamStatus::Active,
                ABSENT,
            ))))
        })
        .await
        .expect("the other project has a conflicting ID");
    storage
        .close()
        .await
        .expect("seeding releases the database");

    let path = Paths::new(fixture.root.path())
        .team_path(FILE_ONLY)
        .expect("a valid Team file path");
    std::fs::create_dir_all(path.parent().expect("the Team directory"))
        .expect("the fixture's Team directory is created");
    let bytes = serde_json::to_vec(&team(
        FILE_ONLY,
        "File-only team",
        TeamStatus::Active,
        ABSENT,
    ))
    .expect("the decoy serializes");
    std::fs::write(&path, &bytes).expect("the invented decoy is written");
    (path, bytes)
}

async fn assert_untouched(fixture: &Fixture, decoy: (PathBuf, Vec<u8>)) {
    let (path, original) = decoy;
    assert_eq!(
        std::fs::read(path).expect("the decoy still exists"),
        original
    );
    let project = fixture.served.key.as_str();
    assert_eq!(
        work_state(&fixture.data, &owner(project)).await,
        (vec![(SEEDED_TASK.to_owned(), 1)], 0, 0, Some(false))
    );
    let (tasks, runs, leases, _) = work_state(&fixture.data, &owner(OTHER)).await;
    assert_eq!((tasks, runs, leases), (vec![], 0, 0));
    let directory =
        DataDir::acquire(&fixture.data, &holder()).expect("reopen after the owner stops");
    let db = open_connection(&directory, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open an offline reader");
    for project in [project, OTHER] {
        let intents: i64 = db
            .query_row(
                "SELECT count(*) FROM intents WHERE project_id = ?1",
                [project],
                |row| row.get(0),
            )
            .expect("the complete intent count is readable");
        assert_eq!(intents, 0, "{project} has a pending or completed intent");
    }
}

fn versioned(team: Team, revision: u64) -> Value {
    let mut value = serde_json::to_value(team).expect("the expected Team serializes");
    value["revision"] = json!(revision);
    value
}

async fn exercise_team_pages() {
    let fixture = fixture().await;
    let decoy = seed_teams(&fixture, 0).await;
    let runtime: NativeRuntime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let owner_record = record(&connection, owner(project), None);
    // As for the adjacent task-read fixture, these are synthetic session facts.
    let held = Lease {
        task: "tsk_1".into(),
        agent: MEMBER.into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let task_record = record(
        &connection,
        Caller {
            project: project.into(),
            ..task()
        },
        Some(held.clone()),
    );
    let asked = Cell::new(0);
    let expected = versioned(team(FIRST, "Former team", TeamStatus::Disbanded, MEMBER), 2);
    let last = versioned(team(LAST, "Current team", TeamStatus::Active, MEMBER), 1);
    for (authenticated, lease) in [(&owner_record, None), (&task_record, Some(&held))] {
        let read = async |request: RequestFrame3, current: Option<&Lease>| {
            answer_team(
                &runtime,
                &served_facts(project, current, NOW),
                &connection,
                Some(authenticated),
                &request,
                &asked,
            )
            .await
        };
        let reply = read(team_list("id", None), lease).await;
        assert!(
            reply.as_ref().is_ok_and(|reply| reply
                .charge()
                .is_some_and(|charge| charge.num_permits() >= REPLY_WORKSPACE)),
            "the reply keeps the bytes reserved for its page"
        );
        let first = result(reply);
        assert_eq!(first["items"], json!([expected]));
        assert_eq!(first["total"], 2);
        let cursor = first["next_cursor"].as_str().expect("a second Team page");
        if lease.is_some() {
            let before = asked.get();
            let reply = read(team_list("id", Some(cursor)), None).await;
            assert_refused(
                reply,
                ErrorCode::NotPermitted,
                "lease lost before continuation",
            );
            assert_eq!(asked.get(), before);
        }
        let next = result(read(team_list("id", Some(cursor)), lease).await);
        assert_eq!(next["items"], json!([last]));
        assert_eq!(next["total"], 2);
        assert!(
            next["next_cursor"].is_null(),
            "the walk ends after two rows"
        );
        assert_eq!(
            read(team_list("name", Some(cursor)), lease)
                .await
                .expect_err("the sort changed"),
            invalid_cursor_error()
        );
        assert_eq!(result(read(team_get(FIRST), lease).await), expected);
        assert_refused(
            read(team_get(FILE_ONLY), lease).await,
            ErrorCode::NotFound,
            "file-only Team",
        );
        assert_eq!(result(read(for_agent(MEMBER), lease).await), last);
        assert_eq!(result(read(for_agent(ABSENT), lease).await), Value::Null);
    }
    stop_and_reopen(runtime, &fixture.data).await;
    assert_untouched(&fixture, decoy).await;
}

#[test]
fn joined_team_reads_keep_each_callers_view_and_reauthorize_continuations() {
    within(exercise_team_pages);
}

async fn exercise_team_lookup() {
    let fixture = fixture().await;
    let decoy = seed_teams(&fixture, MAX_LIMIT).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let auth = record(&connection, owner(project), None);
    let asked = Cell::new(0);
    let reply = answer(
        &served_facts(project, None, NOW),
        &connection,
        Some(&auth),
        &for_agent(MEMBER),
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_eq!(result(reply)["id"], LAST);
    assert_eq!(asked.get(), 1, "the lookup asks the owner for one snapshot");
    stop_and_reopen(runtime, &fixture.data).await;
    assert_untouched(&fixture, decoy).await;
}

#[test]
fn joined_team_for_agent_finds_the_active_team_beyond_the_first_storage_page() {
    within(exercise_team_lookup);
}

async fn exercise_team_denials() {
    let fixture = fixture().await;
    let decoy = seed_teams(&fixture, 0).await;
    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let worker_record = record(
        &connection,
        Caller {
            project: project.into(),
            ..worker()
        },
        None,
    );
    let foreign_record = record(&connection, owner(OTHER), None);
    let other_session = record(&cli(), owner(project), None);
    let asked = Cell::new(0);

    for request in [team_get(FIRST), team_list("id", None), for_agent(MEMBER)] {
        for (scenario, auth) in [
            ("no binding", None),
            ("worker", Some(&worker_record)),
            ("foreign project", Some(&foreign_record)),
            ("different session", Some(&other_session)),
        ] {
            let reply = answer_team(
                &runtime,
                &served_facts(project, None, NOW),
                &connection,
                auth,
                &request,
                &asked,
            )
            .await;
            assert_refused(reply, ErrorCode::NotPermitted, scenario);
            assert_eq!(asked.get(), 0, "{}: {scenario}", request.req.name());
        }
    }
    let auth = record(&connection, owner(project), None);
    let served = served_facts(project, None, NOW);
    // A lent snapshot would load the page before anything reserved it.
    let reply = answer(
        &served,
        &connection,
        Some(&auth),
        &team_list("id", None),
        &asked,
        |caller, work| runtime.read(caller, work),
    )
    .await;
    assert_refused(reply, ErrorCode::InvalidArguments, "an uncharged Team list");
    assert_eq!(asked.get(), 0, "no snapshot is asked for a Team list");
    // The owner refuses a page for a project it does not serve.
    let reply = AdmittedRead::admit(
        &served,
        &connection,
        Some(&auth),
        &team_list("id", None),
        COMMIT,
    )
    .expect("the served project's owner may list teams")
    .run_team_list(|_, page, work| runtime.read_team_page(owner(OTHER), page, work))
    .await;
    assert_refused(reply, ErrorCode::NotPermitted, "another project's page");

    assert!(runtime.shutdown().await.workspace_outstanding.is_empty());
    for request in [team_get(FIRST), team_list("id", None), for_agent(MEMBER)] {
        let reply = answer_team(
            &runtime,
            &served,
            &connection,
            Some(&auth),
            &request,
            &asked,
        )
        .await;
        assert_refused(reply, ErrorCode::ShuttingDown, request.req.name());
    }
    assert_eq!(asked.get(), 3);
    stop_and_reopen(runtime, &fixture.data).await;
    assert_untouched(&fixture, decoy).await;
}

#[test]
fn joined_team_reads_refuse_unbound_sessions_and_reads_after_stop() {
    within(exercise_team_denials);
}

async fn exercise_wide_team_pages() {
    let fixture = fixture().await;
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(&fixture.served.key), Lane::Entities, |unit| {
            for id in [FIRST, LAST] {
                let mut wide = team(id, "Wide team", TeamStatus::Active, MEMBER);
                wide.description = Some("a".repeat(600_000));
                unit.create(Entity::Team(Box::new(wide)))?;
            }
            Ok(())
        })
        .await
        .expect("the wide teams are stored");
    storage
        .close()
        .await
        .expect("seeding releases the database");

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let project = fixture.served.key.as_str();
    let connection = cli();
    let auth = record(&connection, owner(project), None);
    let asked = Cell::new(0);
    let mut cursor: Option<String> = None;
    for id in [FIRST, LAST] {
        let mut args = json!({ "limit": 100, "sort": "id" });
        if let Some(cursor) = &cursor {
            args["cursor"] = json!(cursor);
        }
        let reply = answer_team(
            &runtime,
            &served_facts(project, None, NOW),
            &connection,
            Some(&auth),
            &frame("team.list", args),
            &asked,
        )
        .await;
        let page = result(reply);
        let items = page["items"].as_array().expect("a page has items");
        assert_eq!(items.len(), 1, "two wide rows do not fit one frame");
        assert_eq!(items[0]["id"], id);
        cursor = page["next_cursor"].as_str().map(str::to_owned);
    }
    assert!(cursor.is_none(), "the walk ends after both rows");
    assert_eq!(asked.get(), 2, "a shortened page asks the owner only once");
    stop_and_reopen(runtime, &fixture.data).await;
}

#[test]
fn joined_team_list_shortens_a_page_to_one_frame_and_resumes_after_it() {
    within(exercise_wide_team_pages);
}
