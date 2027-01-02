use super::{CancellationToken, LocalWorkspace, Task, criterion_params};
use orch_core::{
    adapter::ExecuteParams,
    process::{EnvInheritance, secret_env_names},
    test_support::make_task,
};
use std::ffi::{OsStr, OsString};

fn launch_params(task: &Task) -> ExecuteParams {
    let workspace = LocalWorkspace::SharedRoot {
        project_root: "synthetic-workspace".into(),
    };
    criterion_params(
        task,
        "synthetic-agent",
        &workspace,
        CancellationToken::new(),
    )
}

#[test]
fn remote_criterion_launch_filters_inheritance_and_keeps_explicit_variables() {
    let mut task = make_task();
    for label in ["remote-ctl:synthetic", "remote-ctl:"] {
        task.labels = vec![label.into()];
        let params = launch_params(&task);
        assert_eq!(params.inherit_env, EnvInheritance::WithoutSecrets);
        assert_eq!(params.env["ORCH_TASK_ID"], task.id);
        assert_eq!(params.env["ORCH_AGENT_ID"], "synthetic-agent");
    }
}

#[test]
fn local_criterion_launch_inherits_fully_and_differs_from_a_mirror() {
    let mut task = make_task();
    task.labels = vec!["note:remote-ctl:synthetic".into()];
    let local = launch_params(&task).inherit_env;
    assert_eq!(local, EnvInheritance::Full);

    task.labels.push("remote-ctl:synthetic".into());
    assert_ne!(launch_params(&task).inherit_env, local);
}

#[test]
fn remote_criterion_launch_policy_keeps_the_exact_passthrough_name() {
    let mut task = make_task();
    task.labels.push("remote-ctl:synthetic".into());
    let params = launch_params(&task);
    // Exercise the shared name filter with invented inputs only.
    let inherited = [
        ("EXAMPLE_ALLOWED_TOKEN", "allowed"),
        ("example_allowed_token", "filtered"),
        ("EXAMPLE_OTHER_TOKEN", "filtered"),
        ("EXAMPLE_LOCALE", "ordinary"),
    ]
    .map(|(name, value)| (OsString::from(name), OsString::from(value)));
    let removed = match params.inherit_env {
        EnvInheritance::Full => Vec::new(),
        EnvInheritance::WithoutSecrets => {
            secret_env_names(inherited, Some(OsStr::new("EXAMPLE_ALLOWED_TOKEN")))
        }
    };
    assert_eq!(
        removed,
        ["example_allowed_token", "EXAMPLE_OTHER_TOKEN"].map(OsString::from),
    );
}

#[test]
fn mirror_criterion_overlays_identity_and_an_empty_prompt() {
    let mut task = make_task();
    task.labels.push("remote-ctl:synthetic".into());
    let params = launch_params(&task);
    assert_eq!(params.inherit_env, EnvInheritance::WithoutSecrets);
    assert_eq!(
        params.env,
        [
            ("ORCH_AGENT_ID".into(), "synthetic-agent".into()),
            ("ORCH_TASK_ID".into(), task.id),
            ("ORCHESTRY_TASK_PROMPT".into(), String::new()),
        ]
        .into(),
    );
}
