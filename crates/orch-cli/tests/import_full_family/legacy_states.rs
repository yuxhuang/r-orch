//! Hosted Linux regression for 1.0 states that current authoring cannot create.

use super::legacy_runs::run;
use orch_core::store::retries::Retry;
use orch_core::store::{Caller, Entity, EntityKind, Principal, ReadSnapshot, Record};
use orch_core::test_support::{make_agent, make_task};
use orch_domain::{
    ApprovalPolicy, EffortRejection as R, PromptMode, ReasoningEffort as E, TaskStatus,
    validate_effort_authoring,
};
use orch_engine::container::{EngineSeams, NativeRuntime};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::process::EnvSnapshot;
use serde::Serialize;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, path::Path, sync::Arc, time::Duration};

const TASKS: [(&str, TaskStatus, u32, u32); 3] = [
    ("tsk_review", TaskStatus::Review, 1, 3),
    ("tsk_failed", TaskStatus::Failed, 2, 2),
    ("tsk_retrying", TaskStatus::Retrying, 1, 3),
];
const RETRY_TASK: &str = "tsk_retrying";
const RETRY_ERROR: &str = "invented transient failure";
const RETRY_DUE_MS: i64 = 4_102_444_800_000;
const TEMPLATE: &str = "Invented prompt for {{ task.title }}";
const DEADLINE: Duration = Duration::from_secs(30);

// Stored invalid combinations cover every static authoring refusal, including
// legacy values that would be ignored or forwarded. The OpenCode runtime wire
// probe failure depends on an executable and is not a stored invalid class.
type EffortCase = (&'static str, &'static str, Option<&'static str>, E, R);
const AGENTS: [EffortCase; 9] = [
    (
        "agt_unknown_adapter",
        "invented-adapter",
        None,
        E::High,
        R::UnknownAdapter,
    ),
    (
        "agt_unsupported",
        "shell",
        None,
        E::High,
        R::AdapterUnsupported,
    ),
    (
        "agt_adapter_level",
        "codex",
        Some("gpt-6.1-sol"),
        E::Off,
        R::LevelNotOnAdapter,
    ),
    ("agt_grok_gap", "grok", None, E::Xhigh, R::GrokEvidenceGap),
    (
        "agt_model_level",
        "opencode",
        Some("openrouter/google/gemini-2.5-flash"),
        E::High,
        R::LevelNotOnModel,
    ),
    (
        "agt_ultra",
        "codex",
        None,
        E::Ultra,
        R::UltraNeedsKnownModel,
    ),
    (
        "agt_missing_model",
        "opencode",
        None,
        E::High,
        R::ModelRequired,
    ),
    (
        "agt_conflicting_suffix",
        "opencode",
        Some("openrouter/anthropic/claude-opus-5.5#high"),
        E::Low,
        R::SuffixConflict,
    ),
    (
        "agt_suffixed_model",
        "antigravity",
        Some("gemini-3.8-flash-high"),
        E::Low,
        R::SuffixedModel,
    ),
];

fn write_legacy(path: &Path, value: &impl Serialize) {
    // JSON documents are valid inputs to the legacy YAML readers.
    fs::write(
        path,
        serde_json::to_vec(value).expect("serialize invented legacy record"),
    )
    .unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
}

async fn required(
    snapshot: &dyn ReadSnapshot,
    kind: EntityKind,
    id: &str,
) -> Result<Record, String> {
    snapshot
        .get(kind, id)
        .await
        .map_err(|error| format!("read imported {kind:?} {id}: {error}"))?
        .ok_or_else(|| format!("missing imported {kind:?} {id}"))
}

fn seed_legacy_project(source: &Path) {
    let legacy = source.join(".orchestry");
    for dir in [legacy.join("tasks"), legacy.join("agents")] {
        fs::create_dir_all(dir).expect("create invented project directories");
    }
    for (id, status, attempts, max_attempts) in TASKS {
        let task = orch_domain::Task {
            id: id.into(),
            status,
            attempts,
            max_attempts,
            ..make_task()
        };
        write_legacy(&legacy.join(format!("tasks/{id}.yml")), &task);
    }
    for (id, adapter, model, effort, rejection) in AGENTS {
        let error = validate_effort_authoring(adapter, model, Some(effort))
            .expect_err("fixture effort must be invalid for current authoring");
        assert_eq!(error.rejection, rejection, "{id}");
        let mut agent = make_agent();
        agent.id = id.into();
        agent.name = id.into();
        agent.adapter = adapter.into();
        agent.config.model = model.map(str::to_owned);
        agent.config.effort = Some(effort);
        agent.config.approval_policy = Some(ApprovalPolicy::Manual);
        write_legacy(&legacy.join(format!("agents/{id}.yml")), &agent);
    }
    write_legacy(
        &legacy.join("config.yml"),
        &json!({
            "project": { "name": "Invented legacy project" },
            "defaults": { "agent": { "prompt_mode": "eco" } },
            "prompt": { "template": TEMPLATE }
        }),
    );
    write_legacy(
        &legacy.join("state.json"),
        &json!({
            "retry_queue": [{
                "task_id": RETRY_TASK, "attempt": 2,
                "due_at": "2100-01-01T00:00:00.000Z", "error": RETRY_ERROR
            }]
        }),
    );
}

#[tokio::test]
async fn legacy_task_states_and_incompatible_agent_settings_survive_import() {
    let fixture = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .expect("fresh private project");
    let private_root = fixture
        .path()
        .canonicalize()
        .expect("resolve private project");
    let root = private_root.as_path();
    let source = root.join("source");
    fs::create_dir(root.join("home")).expect("private child home");
    seed_legacy_project(&source);

    let report = run(root, &[], 0);
    assert_eq!(report["unfinished"], false, "{report}");
    assert_eq!(report["detail"], "import complete", "{report}");
    let pointer =
        fs::read_to_string(source.join(".orch-project")).expect("import published pointer");
    let project = pointer.trim();
    let destination = orch_client::resolve_data_dir(None, &root.join("data"), project)
        .expect("resolve imported project through client discovery");
    assert_eq!(destination, root.join("data").join(project));
    assert!(
        destination.join("orch.db").is_file(),
        "import wrote the database"
    );

    // Main's installed daemon still serves files. Use the existing native
    // runtime directly so none of these reads can see the legacy source files.
    let lock = DataDir::acquire_existing(
        &destination,
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "legacy import test".into(),
        },
    )
    .expect("acquire imported data directory");
    let caller = Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    };
    let image = root.join("held-image");
    fs::copy(env!("CARGO_BIN_EXE_orch"), &image).expect("copy bootstrap into the private fixture");
    fs::set_permissions(&image, fs::Permissions::from_mode(0o500))
        .expect("make the fixture bootstrap read-only and executable");
    let runtime = tokio::time::timeout(
        DEADLINE,
        NativeRuntime::build(
            source,
            Arc::new(lock),
            caller.clone(),
            image,
            EnvSnapshot {
                base: vec![
                    ("HOME".into(), root.join("home").into_os_string()),
                    ("TMPDIR".into(), root.as_os_str().into()),
                    ("PATH".into(), root.as_os_str().into()),
                ],
                forced: vec![],
            },
            EngineSeams {
                global_config_path: Some(root.join("global.yml")),
                ..EngineSeams::default()
            },
        ),
    )
    .await
    .expect("native startup deadline")
    .expect("native startup accepts imported state");
    let saved_dispatch = tokio::time::timeout(DEADLINE, runtime.saved_dispatch(&caller)).await;
    let settings = tokio::time::timeout(DEADLINE, runtime.settings_source().read()).await;
    let observation = tokio::time::timeout(
        DEADLINE,
        runtime.read(caller, |snapshot| {
            Box::pin(async move {
                let mut tasks = Vec::new();
                for (id, ..) in TASKS {
                    tasks.push(required(snapshot, EntityKind::Task, id).await?);
                }
                let mut agents = Vec::new();
                for (id, ..) in AGENTS {
                    agents.push(required(snapshot, EntityKind::Agent, id).await?);
                }
                let retry = snapshot
                    .read_retry(RETRY_TASK)
                    .await
                    .map_err(|error| format!("read imported retry for {RETRY_TASK}: {error}"))?;
                Ok::<_, String>((tasks, agents, retry))
            })
        }),
    )
    .await;
    let mut stop = runtime.stop();
    tokio::time::timeout(DEADLINE, stop.wait())
        .await
        .expect("native stop deadline")
        .as_ref()
        .expect("stop the native owner");

    assert_eq!(
        saved_dispatch
            .expect("saved dispatch read deadline")
            .expect("read saved dispatch after startup"),
        Some(false)
    );
    let (tasks, agents, retry) = observation
        .expect("snapshot read deadline")
        .expect("native runtime snapshot")
        .expect("read all imported fixture records");
    for ((id, status, attempts, max_attempts), record) in TASKS.into_iter().zip(tasks) {
        let Entity::Task(task) = record.entity else {
            panic!("expected imported task {id}")
        };
        assert_eq!(task.id, id);
        assert_eq!(task.status, status, "{id}");
        assert_eq!(task.attempts, attempts, "{id}");
        assert_eq!(task.max_attempts, max_attempts, "{id}");
    }
    for ((id, adapter, model, effort, _), record) in AGENTS.into_iter().zip(agents) {
        let Entity::Agent(agent) = record.entity else {
            panic!("expected imported agent {id}")
        };
        assert_eq!(agent.id, id);
        assert_eq!(agent.adapter, adapter, "{id}");
        assert_eq!(agent.config.model.as_deref(), model, "{id}");
        assert_eq!(agent.config.effort, Some(effort), "{id}");
    }
    assert_eq!(
        retry,
        Some(Retry {
            task: RETRY_TASK.into(),
            attempt: 2,
            due_at: RETRY_DUE_MS,
            error: RETRY_ERROR.into(),
        })
    );
    let config = settings
        .expect("project settings read deadline")
        .expect("read imported settings through the native config store");
    assert_eq!(config.defaults.agent.prompt_mode, PromptMode::Eco);
    let prompt = config
        .prompt
        .expect("preserve imported custom prompt configuration");
    assert_eq!(prompt.template.as_deref(), Some(TEMPLATE));
}
