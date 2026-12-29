//! Bootstrap from invented projects. The production suppliers are still disconnected.

use std::cell::Cell;
use std::future::ready;
use std::path::Path;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_core::storage::GlobalConfigStore;
use orch_core::store::leases::{ClaimOutcome, NewLease};
use orch_core::store::{ConfigEntry, StoreError};
use orch_core::test_support::make_agent;
use orch_domain::{
    PromptConfig, PromptMode, ReasoningEffort, default_config, default_global_config,
};
use orch_engine::NativeRuntime;
use orch_engine::joined_controls::Sample;
use orch_engine::prompt_mode::startup_diagnostics;
use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
use orch_infra::storage::FileGlobalConfigStore;
use orch_proto::ops::results::LaunchContext;
use orch_proto::path::escape_controls;
use orch_proto::v3::bootstrap::LaunchContext3;
use orch_proto::v3::page::DEFAULT_LIMIT;

use super::registry::standalone_failure;
use super::*;
use crate::ops::authorization::joined_reads::bootstrap::{
    AdmittedBootstrap, BootstrapWork, ProjectBootstrap,
};
use crate::ops::authorization::joined_session_tests::running_changes::registry::{
    assert_registry_history, legacy_handler,
};

const OTHER: &str = "synthetic-other";
const TOO_HIGH: u64 = u32::MAX as u64 + 1;

fn sample(dispatch_on: bool) -> Sample {
    Sample {
        dispatch_on,
        batch_active: false,
    }
}

fn unreachable_sample() -> Sample {
    panic!("a failed read cannot sample the book")
}

fn request() -> RequestFrame3 {
    frame("ui.bootstrap", json!({}))
}

fn setting(key: &str, value: Value) -> Entity {
    Entity::Config(ConfigEntry {
        key: key.into(),
        value: value.to_string(),
    })
}

fn admitted_owner(project: &str) -> AdmittedBootstrap {
    let connection = cli();
    AdmittedBootstrap::admit(
        &served_facts(project, None, NOW),
        &connection,
        Some(&record(&connection, owner(project), None)),
        &request(),
        COMMIT,
    )
    .expect("the authenticated owner is admitted")
}

async fn project_read(
    data: &Path,
    caller: Caller,
    work: BootstrapWork,
) -> Result<Result<ProjectBootstrap, ErrorBody>, NativeReadError> {
    let storage = open_storage(data);
    let read = async {
        let snapshot = storage.read(caller).await?;
        Ok(work(snapshot.as_ref()).await)
    }
    .await;
    // Joining these private readers proves retirement on the signed base.
    storage.close().await?;
    read
}

async fn saved_read(data: &Path, caller: Caller) -> Result<Option<bool>, NativeReadError> {
    let storage = open_storage(data);
    let saved = storage.saved_dispatch(owner(&caller.project))?.load().await;
    storage.close().await?;
    saved.map_err(NativeReadError::from)
}

fn assert_refusal(error: ErrorBody) {
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::NotPermitted, Execution::NotExecuted)
    );
}

async fn exercise_projection() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    let config_file = Paths::new(fixture.root.path()).config_path();
    std::fs::write(&config_file, "project:\n  name: legacy-decoy\n")
        .expect("write an invented legacy config");
    let host_file = fixture.root.path().join("global.yml");
    std::fs::write(
        &host_file,
        json!({"tui": {
            "palette": "amber",
            "activity_filter": "mine\n\u{1b}",
            "notifications": {"toast": false, "bell": true}
        }})
        .to_string(),
    )
    .expect("write only the fixture's host preferences");

    let mut early = make_agent();
    early.id = "agt_z_first".into();
    early.name = "first\n".into();
    early.config.effort = Some(ReasoningEffort::Ultra);
    let mut late = early.clone();
    late.id = "agt_a_last".into();
    late.name = "last".into();
    let mut config = default_config();
    config.defaults.agent.prompt_mode = PromptMode::Eco;
    config.prompt = Some(PromptConfig {
        template: Some("invented template".into()),
        ..PromptConfig::default()
    });
    let expected: Vec<String> = startup_diagnostics(&config, &[early.clone(), late.clone()])
        .into_iter()
        .map(|d| escape_controls(&format!("{} ({}): {}", d.agent_name, d.agent_id, d.message)))
        .collect();
    assert_eq!(
        expected.len(),
        4,
        "two effort warnings, then two template warnings"
    );
    assert!(expected[0].contains("agt_z_first") && expected[1].contains("agt_a_last"));

    let storage = open_storage(&fixture.data);
    let mut twin = early.clone();
    twin.name = "other-project-agent".into();
    storage
        .transaction(owner(OTHER), Lane::Entities, move |unit| {
            unit.create(setting("project.name", json!("other-project-name")))?;
            unit.create(Entity::Agent(Box::new(twin)))?;
            Ok(())
        })
        .await
        .expect("seed an unrelated project with the same agent id");
    storage
        .transaction(owner(project), Lane::Entities, move |unit| {
            unit.create(setting("project.name", json!("stored project")))?;
            unit.create(setting("defaults.agent.adapter", json!("codex")))?;
            unit.create(setting("defaults.agent.prompt_mode", json!("eco")))?;
            unit.create(setting("prompt.template", json!("invented template")))?;
            unit.create(Entity::Agent(Box::new(early)))?;
            for index in 1..DEFAULT_LIMIT {
                let mut agent = make_agent();
                agent.id = format!("agt_filler_{index}");
                agent.name.clone_from(&agent.id);
                agent.config.prompt_mode = Some(PromptMode::Normal);
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            unit.create(Entity::Agent(Box::new(late)))?;
            Ok(())
        })
        .await
        .expect("seed diagnostics on either side of the page boundary");
    storage.close().await.expect("seeding storage closes");
    drop(storage);

    let order = Cell::new(0);
    let reply = admitted_owner(project)
        .run(
            async |caller, work| {
                assert_eq!(order.replace(1), 0);
                let read = project_read(&fixture.data, caller, work).await;
                assert_eq!(order.replace(2), 1);
                read
            },
            async |caller| {
                assert_eq!(order.replace(3), 2);
                let saved = saved_read(&fixture.data, caller).await;
                assert_eq!(order.replace(4), 3);
                saved
            },
            || {
                assert_eq!(order.replace(5), 4);
                async { FileGlobalConfigStore::at(host_file).read().await }
            },
            || {
                assert_eq!(order.replace(6), 5);
                sample(false)
            },
        )
        .await;
    let value = result(reply);
    let view: LaunchContext3 = serde_json::from_value(value.clone()).expect("decode bootstrap");
    assert_eq!(view.project_name, "stored project");
    assert_eq!(view.default_adapter, "codex");
    assert_eq!(view.prompt_mode, PromptMode::Eco);
    assert_eq!(view.version, orch_proto::BINARY_VERSION);
    assert_eq!(view.palette, orch_domain::TuiPaletteName::Amber);
    assert_eq!(view.activity_filter, r"mine\u{a}\u{1b}");
    assert!(!view.notifications.toast && view.notifications.bell);
    assert_eq!(view.startup_warnings, expected);
    assert!(!view.dispatch_on);
    assert_eq!(
        (view.max_concurrent, view.max_concurrent_default),
        (Some(6), true)
    );
    assert_eq!(order.get(), 6);

    // Existing fields retain their protocol 2 shapes at a finite cap.
    let mut v2 = value;
    v2.as_object_mut()
        .expect("bootstrap object")
        .remove("max_concurrent_default");
    let v2: LaunchContext = serde_json::from_value(v2).expect("decode the protocol 2 fields");
    assert_eq!(v2.max_concurrent, 6);
    assert_eq!(orch_proto::LOCAL_PROTOCOL, 2);
    assert_eq!(
        std::fs::read_to_string(config_file).expect("the decoy still exists"),
        "project:\n  name: legacy-decoy\n"
    );
    assert_registry_history(&fixture.data, [(project, 0), (OTHER, 0)]);
}

#[test]
fn joined_bootstrap_projects_two_pages_and_reads_host_preferences_after_retirement() {
    within(|| Box::pin(exercise_projection()));
}

async fn exercise_cap_and_switch() {
    for (cap, stored, live, on) in [
        (json!(6), true, true, true),
        (Value::Null, true, false, false),
        (json!(2), false, true, true),
    ] {
        let fixture = fixture().await;
        let project = &fixture.served.key;
        let storage = open_storage(&fixture.data);
        let row = setting("run_cap", cap.clone());
        storage
            .transaction(owner(project), Lane::Entities, |unit| unit.create(row))
            .await
            .expect("seed a stored cap");
        storage
            .saved_dispatch(owner(project))
            .expect("bind the owner")
            .save(stored)
            .await
            .expect("seed the daemon-wide switch");
        storage.close().await.expect("release the fixture database");
        drop(storage);
        let read = admitted_owner(project).run(
            |caller, work| project_read(&fixture.data, caller, work),
            |caller| saved_read(&fixture.data, caller),
            || ready(Ok(default_global_config())),
            || sample(live),
        );
        let value = result(read.await);
        assert_eq!(value["max_concurrent"], cap);
        assert_eq!(value["max_concurrent_default"], false);
        assert_eq!(value["dispatch_on"], on);
        if cap.is_null() {
            let view: LaunchContext3 = serde_json::from_value(value.clone())
                .expect("an explicit null decodes as uncapped");
            assert_eq!(view.max_concurrent, None);
            assert!(serde_json::from_value::<LaunchContext>(value.clone()).is_err());
            let mut missing_cap = value;
            missing_cap
                .as_object_mut()
                .expect("bootstrap object")
                .remove("max_concurrent");
            assert!(serde_json::from_value::<LaunchContext3>(missing_cap).is_err());
        }
        assert_registry_history(&fixture.data, [(project, 0), (OTHER, 0)]);
    }
}

#[test]
fn joined_bootstrap_distinguishes_explicit_caps_and_saved_dispatch_from_live_authority() {
    within(exercise_cap_and_switch);
}

async fn exercise_callers() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    let storage = open_storage(&fixture.data);
    let outcome = storage
        .transaction(owner(project), Lane::Entities, |unit| {
            unit.create(Entity::Task(Box::new(task_row(
                "tsk_bootstrap",
                "Invented leased task",
                "in_progress",
            ))))?;
            unit.claim_lease(
                &NewLease {
                    task: "tsk_bootstrap".into(),
                    agent: "agt_bootstrap".into(),
                    run: "run_bootstrap".into(),
                },
                NOW,
            )
        })
        .await
        .expect("seed the fixture lease through storage");
    let ClaimOutcome::Granted(lease) = outcome else {
        panic!("the invented lease was already held");
    };
    storage.close().await.expect("seeding storage closes");
    drop(storage);

    let task_session = session(CallerKind::Agent, SessionMode::Normal);
    let caller = Caller {
        project: project.clone(),
        principal: Principal::Task {
            identity: "synthetic-task".into(),
            task: lease.task.clone(),
            run: lease.run.clone(),
            lineage: lease.lineage.clone(),
            epoch: lease.epoch,
        },
    };
    let task_record = record(&task_session, caller, Some(lease.clone()));
    let admitted = AdmittedBootstrap::admit(
        &served_facts(project, Some(&lease), NOW),
        &task_session,
        Some(&task_record),
        &request(),
        COMMIT,
    )
    .expect("admit the task with the lease it holds");
    let reply = admitted
        .run(
            |caller, work| project_read(&fixture.data, caller, work),
            |caller| saved_read(&fixture.data, caller),
            || ready(Ok(default_global_config())),
            || sample(false),
        )
        .await;
    assert_eq!(result(reply)["max_concurrent"], 6);

    // The stored agent must still be the one admitted with the held fence.
    let mut different_agent = lease.clone();
    different_agent.agent = "agt_other".into();
    let inconsistent = record(
        &task_session,
        task_record.caller.clone(),
        Some(different_agent.clone()),
    );
    let admitted = AdmittedBootstrap::admit(
        &served_facts(project, Some(&different_agent), NOW),
        &task_session,
        Some(&inconsistent),
        &request(),
        COMMIT,
    )
    .expect("the daemon facts agree before the project read");
    let error = admitted
        .run(
            |caller, work| project_read(&fixture.data, caller, work),
            |_| ready(unreachable_saved()),
            || ready(unreachable_global()),
            unreachable_sample,
        )
        .await
        .expect_err("the stored lease names another agent");
    assert_refusal(error);

    let owner_session = cli();
    let mcp = session(CallerKind::Mcp, SessionMode::AllowDestructive);
    let mut worker = worker();
    worker.project.clone_from(project);
    let mut stale_lease = lease.clone();
    stale_lease.epoch += 1;
    let seen = Cell::new(0);
    for (connection, authenticated, current) in [
        (&owner_session, None, None),
        (
            &owner_session,
            Some(record(&owner_session, owner(OTHER), None)),
            None,
        ),
        (
            &owner_session,
            Some(record(&owner_session, worker, None)),
            None,
        ),
        (&mcp, Some(record(&mcp, owner(project), None)), None),
        (&task_session, Some(task_record), Some(&stale_lease)),
    ] {
        let admitted = AdmittedBootstrap::admit(
            &served_facts(project, current, NOW),
            connection,
            authenticated.as_ref(),
            &request(),
            COMMIT,
        );
        let error = match admitted {
            Err(error) => error,
            Ok(admitted) => admitted
                .run(
                    |_, _| {
                        seen.set(seen.get() + 1);
                        ready(Err(NativeReadError::Stopping))
                    },
                    |_| ready(unreachable_saved()),
                    || {
                        seen.set(seen.get() + 1);
                        ready(unreachable_global())
                    },
                    unreachable_sample,
                )
                .await
                .expect_err("a refused caller cannot get a reply"),
        };
        assert_refusal(error);
        assert_eq!(seen.get(), 0);
    }
    assert_registry_history(&fixture.data, [(project, 1), (OTHER, 0)]);
}

fn unreachable_saved() -> Result<Option<bool>, NativeReadError> {
    panic!("a failed project view cannot read the saved switch")
}

fn unreachable_global() -> orch_core::Result<orch_domain::GlobalConfig> {
    panic!("a refused bootstrap cannot read host preferences")
}

#[test]
fn joined_bootstrap_admits_the_current_task_and_refuses_other_callers_before_suppliers() {
    within(exercise_callers);
}

async fn exercise_failures() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    let legacy = legacy_handler(fixture.root.path()).await;
    let legacy_file = Paths::new(fixture.root.path()).config_path();
    let original = legacy
        .execute_request(&cli(), request().req)
        .await
        .expect("the standalone handler answers over protocol 2");
    let original: Value = serde_json::from_str(original.value.get()).expect("legacy JSON");
    assert!(original.get("max_concurrent_default").is_none());
    let original: LaunchContext = serde_json::from_value(original).expect("legacy type");
    assert_eq!(original.max_concurrent, 6);
    std::fs::write(
        &legacy_file,
        format!("project:\n  name: invented\nscheduling:\n  max_concurrent_agents: {TOO_HIGH}\n"),
    )
    .expect("seed the standalone cap above the protocol limit");
    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            unit.create(setting("run_cap", json!(TOO_HIGH)))
        })
        .await
        .expect("seed the same cap in SQLite");
    storage.close().await.expect("seeding storage closes");
    drop(storage);
    let legacy_refusal = standalone_failure(&legacy, &request()).await;
    let joined = admitted_owner(project)
        .run(
            |caller, work| project_read(&fixture.data, caller, work),
            |_| ready(unreachable_saved()),
            || ready(unreachable_global()),
            unreachable_sample,
        )
        .await
        .expect_err("the joined bootstrap refuses the same finite cap");
    assert_eq!(joined, legacy_refusal);
    assert_eq!(joined.code, ErrorCode::InvalidArguments);

    std::fs::write(&legacy_file, "project: [")
        .expect("damage the standalone project configuration");
    let expected = standalone_failure(&legacy, &request()).await;
    let joined = admitted_owner(project)
        .run(
            |_, _| {
                ready(Err(NativeReadError::Store(StoreError::Backend(
                    orch_core::Error::other("invented project read failure"),
                ))))
            },
            |_| ready(unreachable_saved()),
            || ready(unreachable_global()),
            unreachable_sample,
        )
        .await
        .expect_err("the joined bootstrap cannot read the project either");
    assert_eq!(
        (joined.code, joined.execution),
        (expected.code, Execution::NotExecuted)
    );
    assert_eq!(
        (joined.code, joined.execution),
        (ErrorCode::General, Execution::NotExecuted)
    );
    assert_eq!(joined.message.as_str(), "storage operation failed");

    let storage = open_storage(&fixture.data);
    storage
        .transaction(owner(project), Lane::Entities, |unit| {
            let before = unit
                .get(EntityKind::Config, "run_cap")?
                .expect("the cap was seeded");
            unit.update(
                setting("run_cap", json!("invented bad value")),
                before.revision,
            )
        })
        .await
        .expect("damage the cap's value");
    storage.close().await.expect("storage closes");
    drop(storage);
    std::fs::write(
        &legacy_file,
        "project:\n  name: invented\nscheduling:\n  max_concurrent_agents: invented-bad-value\n",
    )
    .expect("damage the same setting in the standalone project");
    let legacy_damage = standalone_failure(&legacy, &request()).await;
    let error = admitted_owner(project)
        .run(
            |caller, work| project_read(&fixture.data, caller, work),
            |_| ready(unreachable_saved()),
            || ready(unreachable_global()),
            unreachable_sample,
        )
        .await
        .expect_err("a damaged cap is refused");
    assert_eq!(
        (error.code, error.execution),
        (legacy_damage.code, Execution::NotExecuted)
    );
    assert_eq!(
        error.message.as_str(),
        "the stored setting scheduling.max_concurrent_agents is not valid"
    );
}

#[test]
fn joined_bootstrap_matches_standalone_over_limit_and_read_failure_certainty() {
    within(|| Box::pin(exercise_failures()));
}

async fn exercise_damaged_switch() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    {
        let directory = DataDir::acquire(&fixture.data, &holder()).expect("fixture is offline");
        let writer = open_connection(&directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the invented fixture writer");
        writer
            .execute(
                "INSERT INTO daemon_config VALUES ('dispatch', 'bad', 1)",
                [],
            )
            .expect("damage the saved switch while offline");
    }
    let error = admitted_owner(project)
        .run(
            |caller, work| project_read(&fixture.data, caller, work),
            |caller| saved_read(&fixture.data, caller),
            || ready(unreachable_global()),
            unreachable_sample,
        )
        .await
        .expect_err("a damaged switch cannot be shown as off");
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::General, Execution::NotExecuted)
    );
    assert_registry_history(&fixture.data, [(project, 0), (OTHER, 0)]);
}

#[test]
fn joined_bootstrap_refuses_a_damaged_saved_switch() {
    within(exercise_damaged_switch);
}

async fn exercise_stop() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    let runtime: NativeRuntime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    assert_eq!(
        runtime
            .saved_dispatch(&owner(project))
            .await
            .expect("read the saved switch"),
        Some(false)
    );
    assert!(matches!(
        runtime.saved_dispatch(&owner(OTHER)).await,
        Err(NativeReadError::NotPermitted)
    ));
    let outcome = runtime.shutdown().await;
    assert!(outcome.workspace_outstanding.is_empty());
    assert!(matches!(
        runtime.saved_dispatch(&owner(project)).await,
        Err(NativeReadError::Stopping)
    ));
    let error = admitted_owner(project)
        .run(
            |caller, work| runtime.read(caller, work),
            |_| ready(unreachable_saved()),
            || ready(unreachable_global()),
            unreachable_sample,
        )
        .await
        .expect_err("the sealed runtime refuses before lending a view");
    assert_eq!(
        (error.code, error.execution),
        (ErrorCode::ShuttingDown, Execution::NotExecuted)
    );
    stop_and_reopen(runtime, &fixture.data).await;
    assert_registry_history(&fixture.data, [(project, 0), (OTHER, 0)]);
}

#[test]
fn joined_bootstrap_stops_before_opening_a_view_and_leaves_no_work_on_reopen() {
    within(|| Box::pin(exercise_stop()));
}

async fn exercise_streamed_reply() {
    let fixture = fixture().await;
    let project = &fixture.served.key;
    let filter = "a".repeat(MAX_FRAME_BYTES);
    let reply = admitted_owner(project)
        .run(
            |caller, work| project_read(&fixture.data, caller, work),
            |caller| saved_read(&fixture.data, caller),
            || {
                let mut global = default_global_config();
                global.tui.activity_filter.clone_from(&filter);
                ready(Ok(global))
            },
            || sample(false),
        )
        .await
        .expect("a bootstrap over one frame streams");
    let mut bytes = Vec::new();
    let mut terminal = false;
    let mut lines = reply.lines().peekable();
    while let Some(line) = lines.next() {
        assert!(line.len() <= MAX_FRAME_BYTES + 1);
        let frame: Value = serde_json::from_slice(&line).expect("a JSON frame");
        assert_eq!(frame["id"], 7);
        if let Some(part) = frame.get("part") {
            assert_eq!(part["kind"], "result_chunk");
            bytes.extend(
                STANDARD
                    .decode(part["data"].as_str().expect("part data"))
                    .expect("a base64 part"),
            );
        } else {
            assert!(lines.peek().is_none(), "the summary is terminal");
            terminal = true;
            assert_eq!(frame["commit_seq"], COMMIT);
            assert_eq!(frame["ok"]["streamed"], true);
            assert_eq!(frame["ok"]["bytes"], bytes.len());
            assert_eq!(
                frame["ok"]["sha256"],
                format!("{:x}", Sha256::digest(&bytes))
            );
        }
    }
    assert!(terminal, "the stream has a terminal summary");
    let view: LaunchContext3 = serde_json::from_slice(&bytes).expect("assemble the result");
    assert_eq!(view.activity_filter, filter);
    assert_registry_history(&fixture.data, [(project, 0), (OTHER, 0)]);
}

#[test]
fn joined_bootstrap_streams_a_reply_above_one_frame() {
    within(|| Box::pin(exercise_streamed_reply()));
}
