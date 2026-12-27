//! Exercise settings admission and replies through the NativeRuntime test harness.

use orch_core::store::ConfigEntry;

use super::{
    Cell, Entity, EntityKind, ErrorCode, Lane, Lease, NOW, Paths, RequestFrame3, SEEDED_TASK,
    Sha256, Storage, StorageExt, Value, answer, assert_refused, cli, fixture, frame, json,
    open_storage, owner, record, result, served_facts, start, stop_and_reopen, task, within,
    work_state, worker,
};
use sha2::Digest;

const OTHER: &str = "synthetic-other";
const SETTINGS: [(&str, &str); 4] = [
    ("project.description", r#""served SQLite setting""#),
    ("defaults.agent.prompt_mode", r#""eco""#),
    ("run_cap", "null"),
    ("legacy.config", r#"{"hidden":"invented private value"}"#),
];

fn setting(key: &str, value: &str) -> Entity {
    Entity::Config(ConfigEntry {
        key: key.into(),
        value: value.into(),
    })
}

#[test]
fn a_running_joined_owner_answers_only_the_public_settings_of_its_project() {
    within(exercise_settings);
}

async fn exercise_settings() {
    let fixture = fixture().await;
    let project = fixture.served.key.as_str();
    let caller = owner(project);
    let other = owner(OTHER);
    let storage = open_storage(&fixture.data);
    storage
        .transaction(caller.clone(), Lane::Entities, |unit| {
            for (key, value) in SETTINGS {
                unit.create(setting(key, value))?;
            }
            Ok(())
        })
        .await
        .expect("the served project has its invented settings");
    storage
        .transaction(other.clone(), Lane::Entities, |unit| {
            unit.create(setting(
                "project.description",
                r#""another SQLite project""#,
            ))
        })
        .await
        .expect("the other project has the same setting key");
    storage.close().await.expect("the seeding storage closes");

    let decoy = Paths::new(fixture.root.path()).config_path();
    let decoy_bytes = b"project:\n  description: file settings decoy\n";
    std::fs::write(&decoy, decoy_bytes).expect("the file decoy is written only in the fixture");

    let runtime = start(fixture.root.path(), &fixture.data, &fixture.served).await;
    let connection = cli();
    let owner_record = record(&connection, caller.clone(), None);
    let other_record = record(&connection, other.clone(), None);
    let worker_record = record(
        &connection,
        orch_core::store::Caller {
            project: project.into(),
            ..worker()
        },
        None,
    );
    let lease = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: NOW + 100,
    };
    let task_record = record(
        &connection,
        orch_core::store::Caller {
            project: project.into(),
            ..task()
        },
        Some(lease.clone()),
    );
    let replaced = Lease {
        epoch: 2,
        ..lease.clone()
    };

    let get = frame("config.get", json!({"key": "project"}));
    let definition = frame("config.definition.get", json!({}));
    let mode = frame("config.prompt_mode.get", json!({}));
    let asked = Cell::new(0);
    for request in [&get, &definition, &mode] {
        for (auth, held) in [
            (None, None),
            (Some(&other_record), None),
            (Some(&worker_record), None),
            (Some(&task_record), Some(&replaced)),
        ] {
            let served = served_facts(project, held, NOW);
            assert_refused(
                answer(
                    &served,
                    &connection,
                    auth,
                    request,
                    &asked,
                    |caller, work| runtime.read(caller, work),
                )
                .await,
                ErrorCode::NotPermitted,
                "an unauthenticated, wrong-project, worker or stale task read is refused",
            );
            assert_eq!(asked.get(), 0, "refused settings reads never open storage");
        }
    }

    for (auth, held) in [(&owner_record, None), (&task_record, Some(&lease))] {
        let served = served_facts(project, held, NOW);
        let read = async |request: RequestFrame3| {
            answer(
                &served,
                &connection,
                Some(auth),
                &request,
                &asked,
                |caller, work| runtime.read(caller, work),
            )
            .await
        };
        let project_view = result(read(get.clone()).await);
        assert_eq!(project_view["key"], "project");
        assert_eq!(
            project_view["value"]["description"],
            "served SQLite setting"
        );

        let cap = frame(
            "config.get",
            json!({"key": "scheduling.max_concurrent_agents"}),
        );
        assert_eq!(result(read(cap).await).get("value"), Some(&Value::Null));
        assert_eq!(result(read(mode.clone()).await), "eco");

        let document = result(read(definition.clone()).await);
        let bytes = document["document"]
            .as_str()
            .expect("the definition carries the decoded document");
        assert_eq!(
            document["digest"],
            format!("{:x}", Sha256::digest(bytes.as_bytes()))
        );
        let public: Value = serde_json::from_str(bytes).expect("the definition contains JSON");
        assert_eq!(document["agent_limit_source"], "stored");
        assert_eq!(public["project"], project_view["value"]);
        assert_eq!(public["defaults"]["agent"]["prompt_mode"], "eco");
        assert_eq!(
            public["scheduling"].get("max_concurrent_agents"),
            Some(&Value::Null)
        );
        assert!(!bytes.contains("legacy"));
        assert!(!bytes.contains("invented private value"));
        assert!(!bytes.contains("another SQLite project"));
        assert!(!bytes.contains("file settings decoy"));

        for key in ["legacy.config", "run_cap"] {
            let unknown = frame("config.get", json!({"key": key}));
            assert_refused(
                read(unknown).await,
                ErrorCode::InvalidArguments,
                "inert or daemon-owned setting is outside the public view",
            );
        }
    }
    assert_eq!(asked.get(), 12, "one snapshot request per admitted read");
    stop_and_reopen(runtime, &fixture.data).await;

    assert_eq!(
        std::fs::read(decoy).expect("read the fixture decoy"),
        decoy_bytes
    );
    assert_eq!(
        work_state(&fixture.data, &caller).await,
        (vec![(SEEDED_TASK.into(), 1)], 0, 0, Some(false)),
    );

    let storage = open_storage(&fixture.data);
    for project_caller in [caller, other] {
        let records = storage
            .database_records(project_caller.clone())
            .await
            .expect("the reopened database counts all stored rows");
        for table in ["runs", "leases", "intents", "request_keys"] {
            assert!(records.project_rows.contains(&(table, 0)), "{table}");
        }

        let view = storage
            .read(project_caller.clone())
            .await
            .expect("open the original project's settings");
        let expected = if project_caller.project == project {
            SETTINGS.as_slice()
        } else {
            &[("project.description", r#""another SQLite project""#)]
        };
        for &(key, value) in expected {
            let row = view
                .get(EntityKind::Config, key)
                .await
                .expect("read the saved setting")
                .expect("the original setting remains");
            let Entity::Config(config) = row.entity else {
                panic!("a setting reads back as a settings entity");
            };
            assert_eq!(config.value, value);
            assert_eq!(row.revision.get(), 1);
        }
    }
    storage.close().await.expect("the reopened database closes");
}
