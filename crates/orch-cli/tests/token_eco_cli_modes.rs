//! D1-2 .. D1-5, D5-6, D5-8 — the prompt-mode and effort CLI surfaces, driven
//! through the real binary against disposable stores.
//!
//! Where a behaviour must stay what it was (full-replacement `update -f`,
//! ordinary `status --json` shape) the *baseline* `d8c2319` binary is the
//! oracle (`ORCH_T1_OLD_BIN`); those comparisons print `SKIPPED` without it.

mod e747_import;
mod token_eco_support;

use std::fs;

use orch_domain::Agent;
use orch_proto::{bounded::Id, ops::args::TaskGetArgs};
use serde_json::{Value, json};
use token_eco_support::{Sandbox, new_reader, old_reader};

const ECO_HINT: &str = "Keep progress and final reporting concise";

fn project_mode(sb: &Sandbox) -> String {
    let out = sb.run(
        &new_reader(),
        &["--json", "config", "get", "defaults.agent.prompt_mode"],
        None,
    );
    assert!(out.ok(), "{}", out.all());
    serde_json::from_str::<Value>(&out.stdout).unwrap()["value"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn agent_file(sb: &Sandbox, id: &str) -> String {
    fs::read_to_string(sb.agents_dir().join(format!("{id}.yml"))).unwrap()
}

fn dispatch(sb: &Sandbox, agent: &str, title: &str) -> String {
    let new = new_reader();
    let before = sb.recorded("codex").len();
    let task = sb.run(
        &new,
        &["task", "add", title, "--assignee", agent, "--quiet"],
        None,
    );
    assert!(task.ok(), "{}", task.all());
    let run = sb.run(&new, &["run", task.stdout.trim()], None);
    assert!(run.ok(), "dispatch failed: {}", run.all());
    sb.recorded_stdin("codex", before)
        .expect("a prompt was delivered")
}

// ── D1-5: surfaces ─────────────────────────────────────────────────────────

#[test]
fn an_omitted_project_mode_reads_as_normal_and_init_writes_it_explicitly() {
    let sb = Sandbox::new_owned(&new_reader());
    assert_eq!(project_mode(&sb), "normal");
    let setting = setting(&sb, "defaults.agent.prompt_mode");
    assert_eq!(setting.value, Some(json!("normal")));
    assert!(
        setting.revision.is_some(),
        "init must write the default explicitly"
    );
    assert_eq!(project_mode(&sb), "normal");
}

#[test]
fn init_with_a_mode_flag_stores_it_and_an_existing_project_keeps_its_mode() {
    let new = new_reader();
    for flag in ["--prompt-mode", "--mode"] {
        let mut sb = Sandbox::new_with_init_args(&new, &["init", flag, "eco"]);
        sb.start_daemon("2.1.2");
        assert_eq!(project_mode(&sb), "eco", "{flag}");
        let before = definition(&sb);
        sb.stop_daemon();

        let again = sb.run(&new, &["init", flag, "normal"], None);
        assert!(again.ok(), "{flag}: {}", again.all());
        sb.start_daemon("2.1.2");
        assert_eq!(project_mode(&sb), "eco", "{flag}: re-init changed the mode");
        assert_eq!(
            definition(&sb),
            before,
            "{flag}: re-init changed the definition"
        );
    }
}

#[test]
fn agent_add_stores_only_an_explicit_override_never_a_copy_of_the_project_mode() {
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let configured = sb.run(
        &new,
        &["config", "set", "defaults.agent.prompt_mode", "eco"],
        None,
    );
    assert!(configured.ok(), "{}", configured.all());
    assert_eq!(project_mode(&sb), "eco");
    for (name, flag, expected) in [
        ("Plain", None, Value::Null),
        ("Inherit", Some("inherit"), Value::Null),
        ("Normal", Some("normal"), json!("normal")),
        ("Eco", Some("eco"), json!("eco")),
    ] {
        let mut args = vec!["--model", "gpt-6.1-sol"];
        if let Some(flag) = flag {
            args.extend(["--prompt-mode", flag]);
        }
        let id = sb.add_agent(name, "codex", &args);
        let agent = sb.read_json(&["agent", "show", &id]);
        assert_eq!(agent["id"], id);
        assert_eq!(agent["config"]["prompt_mode"], expected, "{name}");
    }
}

#[test]
fn flag_only_update_is_a_locked_merge_patch_that_touches_only_the_named_fields() {
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let id = sb
        .run(
            &new,
            &[
                "agent",
                "add",
                "Subject",
                "--adapter",
                "codex",
                "--model",
                "gpt-6.1-sol",
                "--role",
                "Keeps this role.",
                "--max-turns",
                "9",
                "--quiet",
            ],
            None,
        )
        .stdout
        .trim()
        .to_owned();
    let before = sb.agent_snapshot(&id);
    let out = sb.run(
        &new,
        &[
            "agent",
            "update",
            &id,
            "--prompt-mode",
            "eco",
            "--role-summary",
            "Short hint.",
            "--effort",
            "high",
        ],
        None,
    );
    assert!(out.ok(), "{}", out.all());
    let after = sb.agent_snapshot(&id);
    assert_eq!(after["config"]["prompt_mode"], "eco");
    assert_eq!(after["config"]["role_summary"], "Short hint.");
    assert_eq!(after["config"]["effort"], "high");
    for (path, was) in [("role", &before["role"]), ("name", &before["name"])] {
        assert_eq!(&after[path], was, "{path} must be untouched");
    }
    assert_eq!(after["config"]["max_turns"], before["config"]["max_turns"]);
    assert_eq!(after["config"]["model"], before["config"]["model"]);
    // `inherit` and `default` clear, atomically, in one write.
    let clear = sb.run(
        &new,
        &[
            "agent",
            "update",
            &id,
            "--prompt-mode",
            "inherit",
            "--effort",
            "default",
            "--role-summary",
            "Second.",
        ],
        None,
    );
    assert!(clear.ok(), "{}", clear.all());
    let cleared = sb.agent_snapshot(&id);
    assert!(cleared["config"]["prompt_mode"].is_null() && cleared["config"]["effort"].is_null());
    assert_eq!(cleared["config"]["role_summary"], "Second.");
}

#[test]
fn mixing_a_file_with_flags_fails_before_any_io_and_neither_form_fails_too() {
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let id = sb
        .run(
            &new,
            &[
                "agent",
                "add",
                "Subject",
                "--adapter",
                "codex",
                "--model",
                "gpt-6.1-sol",
                "--quiet",
            ],
            None,
        )
        .stdout
        .trim()
        .to_owned();
    let before = sb.agent_snapshot(&id);
    let doc = r#"{"name":"Subject","adapter":"codex","config":{"model":"gpt-6.1-sol"}}"#.to_owned();
    for args in [
        vec!["agent", "update", &id, "-f", "-", "--prompt-mode", "eco"],
        vec!["agent", "update", &id, "-f", "-", "--effort", "high"],
        vec!["agent", "update", &id, "-f", "-", "--role-summary", "x"],
        vec![
            "agent",
            "update",
            &id,
            "--input-format",
            "json",
            "--effort",
            "high",
        ],
        vec!["agent", "update", &id],
    ] {
        let out = sb.run(&new, &args, Some(&doc));
        // Every usage error exits 1: `routing::report_parse_error`.
        assert_eq!(out.code, 1, "{args:?}: {}", out.all());
        let diagnostic = if args.len() == 3 {
            "the following required arguments were not provided"
        } else {
            "cannot be used with"
        };
        assert!(out.all().contains(diagnostic), "{args:?}: {}", out.all());
        assert_eq!(sb.agent_snapshot(&id), before, "{args:?} changed the agent");
    }
}

#[test]
fn file_update_keeps_its_full_replacement_semantics_exactly_as_the_baseline() {
    let Some(old) = old_reader() else { return };
    let new = new_reader();
    let doc = r#"{"name":"Subject","adapter":"codex","role":"Replaced role.","config":{"model":"gpt-6.1-sol","max_turns":7}}"#;
    let normalised = |sb: &Sandbox, id: &str| agent_file(sb, id).replace(id, "<id>");
    let mut results = Vec::new();
    for reader in [&old, &new] {
        let sb = Sandbox::new_owned(reader);
        let id = sb
            .run(
                reader,
                &[
                    "agent",
                    "add",
                    "Subject",
                    "--adapter",
                    "codex",
                    "--model",
                    "gpt-5",
                    "--role",
                    "Original.",
                    "--skills",
                    "review",
                    "--quiet",
                ],
                None,
            )
            .stdout
            .trim()
            .to_owned();
        let out = sb.run(
            reader,
            &["--json", "agent", "update", &id, "-f", "-"],
            Some(doc),
        );
        assert!(out.ok(), "{}: {}", reader.name, out.all());
        let shown: Value = serde_json::from_str(&out.stdout).unwrap();
        let keys: Vec<_> = shown.as_object().unwrap().keys().cloned().collect();
        results.push((normalised(&sb, &id), keys, shown["config"].clone()));
    }
    assert_eq!(
        results[0].0, results[1].0,
        "replaced definition differs between baseline and new binary"
    );
    assert_eq!(
        results[0].1, results[1].1,
        "update --json top-level shape changed"
    );
    assert_eq!(results[0].2, results[1].2, "update --json config changed");
}

#[test]
fn ordinary_status_and_list_json_keep_the_baseline_shape() {
    let Some(old) = old_reader() else { return };
    let new = new_reader();
    let mut shapes = Vec::new();
    for reader in [&old, &new] {
        let sb = Sandbox::new_owned(reader);
        let id = sb
            .run(
                reader,
                &[
                    "agent",
                    "add",
                    "Subject",
                    "--adapter",
                    "codex",
                    "--model",
                    "gpt-6.1-sol",
                    "--quiet",
                ],
                None,
            )
            .stdout
            .trim()
            .to_owned();
        let status: Value = serde_json::from_str(
            &sb.run(reader, &["--json", "agent", "status", &id], None)
                .stdout,
        )
        .unwrap();
        let list: Value =
            serde_json::from_str(&sb.run(reader, &["--json", "agent", "list"], None).stdout)
                .unwrap();
        let keys = |v: &Value| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        let cfg = |v: &Value| {
            v["config"]
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect::<Vec<_>>()
        };
        let listed = list
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == id.as_str())
            .unwrap()
            .clone();
        shapes.push((keys(&status), cfg(&status), keys(&listed), cfg(&listed)));
    }
    assert_eq!(
        shapes[0], shapes[1],
        "ordinary agent JSON must not gain fields"
    );
}

#[test]
fn effective_json_reports_the_resolved_mode_and_its_source_without_touching_the_stored_agent() {
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    sb.run(
        &new,
        &["config", "set", "defaults.agent.prompt_mode", "eco"],
        None,
    );
    let inherited = sb
        .run(
            &new,
            &[
                "agent",
                "add",
                "I",
                "--adapter",
                "codex",
                "--model",
                "gpt-6.1-sol",
                "--quiet",
            ],
            None,
        )
        .stdout
        .trim()
        .to_owned();
    let overridden = sb
        .run(
            &new,
            &[
                "agent",
                "add",
                "O",
                "--adapter",
                "codex",
                "--model",
                "gpt-6.1-sol",
                "--prompt-mode",
                "normal",
                "--quiet",
            ],
            None,
        )
        .stdout
        .trim()
        .to_owned();
    for (id, mode, source) in [
        (&inherited, "eco", "project"),
        (&overridden, "normal", "agent"),
    ] {
        let out = sb.run(&new, &["--json", "agent", "show", id, "--effective"], None);
        assert!(out.ok(), "{}", out.all());
        let v: Value = serde_json::from_str(&out.stdout).expect("stdout is pure JSON");
        assert_eq!(
            v["effective_config"],
            json!({"prompt_mode": mode, "prompt_mode_source": source})
        );
        let mut top: Vec<_> = v.as_object().unwrap().keys().cloned().collect();
        top.sort();
        assert_eq!(top, ["agent", "effective_config"]);
        assert_eq!(v["agent"]["id"], id.as_str());
        let stored = &v["agent"]["config"]["prompt_mode"];
        assert_eq!(
            stored.is_null(),
            id == &inherited,
            "agent JSON must show the stored override only"
        );
    }
}

// ── D1-4 / D1-2 (project config) ───────────────────────────────────────────

fn setting(sb: &Sandbox, key: &str) -> orch_proto::v3::revision::ConfigValue3 {
    sb.client(async |client| {
        client
            .config_get(orch_proto::ops::args::ConfigGetArgs {
                key: orch_proto::bounded::Id::new(key).expect("setting key"),
            })
            .await
            .expect("versioned setting")
    })
}

fn definition(sb: &Sandbox) -> orch_proto::v3::config_definition::DefinitionDocument3 {
    sb.client(async |client| {
        client
            .config_definition_get(orch_proto::ops::args::ConfigDefinitionGetArgs {})
            .await
            .expect("config definition")
    })
}

fn set_custom_template(sb: &Sandbox, field: &str) {
    let key = format!("prompt.{field}");
    let template = "custom {{ task.title }}";
    let out = sb.run(&new_reader(), &["config", "set", &key, template], None);
    assert!(out.ok(), "{}", out.all());
    assert_eq!(sb.read_json(&["config", "get", &key])["value"], template);
}

#[test]
fn switching_the_project_to_eco_with_custom_templates_lists_every_offender_and_writes_nothing() {
    let new = new_reader();
    for field in ["template", "system_template", "user_template"] {
        let sb = Sandbox::new_owned(&new);
        let a = sb.seed_agent(&new, "Alpha", "codex", Some("gpt-6.1-sol"), None);
        let b = sb.seed_agent(&new, "Beta", "claude", Some("claude-sonnet-5-5"), None);
        let c = sb.add_agent(
            "Gamma",
            "codex",
            &["--model", "gpt-6.1-sol", "--prompt-mode", "normal"],
        );
        assert_eq!(
            sb.read_json(&["agent", "show", &c])["config"]["prompt_mode"],
            "normal"
        );
        set_custom_template(&sb, field);
        let ids = [a.as_str(), b.as_str(), c.as_str(), "agt_creator"];
        let agents = || ids.map(|id| sb.agent_snapshot(id));
        let mode = "defaults.agent.prompt_mode";
        let prompt = format!("prompt.{field}");
        let read_config = || (definition(&sb), setting(&sb, mode), setting(&sb, &prompt));
        let (cfg, baseline) = (read_config(), agents());
        let out = sb.run(&new, &["config", "set", mode, "eco"], None);
        assert_eq!(out.code, 2, "{field}: {}", out.all());
        let text = out.all();
        // The bootstrap agent inherits the project mode too, so it is an offender.
        for needle in [
            a.as_str(),
            b.as_str(),
            "agt_creator",
            &prompt,
            "--prompt-mode normal",
        ] {
            assert!(
                text.contains(needle),
                "{field}: message lacks `{needle}`: {text}"
            );
        }
        assert!(
            !text.contains(&c),
            "{field}: the normal-override agent is not an offender: {text}"
        );
        assert_eq!(read_config(), cfg, "{field}: config or revision changed");
        assert_eq!(agents(), baseline, "{field}: agents or revisions changed");
        // Remedy: per-agent normal overrides make the switch legal.
        for id in [a.as_str(), b.as_str(), "agt_creator"] {
            sb.update_fields(json!({"id": id, "prompt_mode": {"set": "normal"}}))
                .expect("set normal override");
            assert_eq!(
                sb.read_json(&["agent", "show", id])["config"]["prompt_mode"],
                "normal"
            );
        }
        let ok = sb.run(&new, &["config", "set", mode, "eco"], None);
        assert!(ok.ok(), "{field}: remedy should work: {}", ok.all());
        assert_eq!(project_mode(&sb), "eco");
    }
}

#[test]
fn an_agent_edit_that_would_make_a_custom_template_agent_eco_is_refused_with_bytes_preserved() {
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let a = sb.seed_agent(&new, "Alpha", "codex", Some("gpt-6.1-sol"), None);
    set_custom_template(&sb, "template");
    let before = sb.agent_snapshot(&a);
    let refused = sb
        .update_fields(json!({"id": a, "prompt_mode": {"set": "eco"}}))
        .expect_err("typed update must reject eco with a custom template");
    let orch_client::ClientError::Remote(body) = refused else {
        panic!("expected the candidate validator's refusal: {refused}");
    };
    assert_eq!(body.execution, orch_proto::error::Execution::NotExecuted);
    assert!(
        body.message.as_str().contains("custom templates"),
        "{body:?}"
    );
    assert_eq!(sb.agent_snapshot(&a), before);

    // Keep the independent CLI surfaces pinned until client apply reaches them.
    let flag = sb.run(&new, &["agent", "update", &a, "--prompt-mode", "eco"], None);
    let patch = sb.run(
        &new,
        &["agent", "patch", &a, "-f", "-"],
        Some(r#"{"config":{"prompt_mode":"eco"}}"#),
    );
    for out in [flag, patch] {
        assert!(!out.ok());
        assert!(out.all().contains("custom templates"), "{}", out.all());
        assert_eq!(sb.agent_snapshot(&a), before);
    }
}

/// A 1.0 `config.yml` hand edited to eco beside a custom template, with what
/// `init` wrote that the case depends on and the back-off `new_owned` set.
const HAND_EDITED_ECO: &str = "project:\n  name: proj\ndefaults:\n  agent:\n    prompt_mode: eco\n\
     scheduling:\n  retry_base_delay_ms: 1\nprompt:\n  template: custom {{ task.title }}\n";

/// An owned sandbox whose project is imported from 1.0 files: no operation of
/// 1.1 can set a project to eco beside a custom template.
fn imported(config: &str, agents: &[Agent]) -> Sandbox {
    let new = new_reader();
    // Not `init`: the destination database has to be the import's own.
    let mut sb = Sandbox::new_with_init_args(&new, &["--version"]);
    let legacy = sb.root();
    e747_import::write_config(&legacy, config);
    for agent in agents {
        e747_import::write_record(&legacy, "agents", &agent.id, agent);
    }
    let project = sb.project.to_str().expect("utf-8 project path");
    let scratch = sb.project.parent().and_then(|dir| dir.to_str());
    let out = sb.run_env(
        &new,
        // `--yes`: `agent add` stored an automatic approval policy.
        &["--json", "import", "--from", project, "--yes"],
        None,
        &[("TMPDIR", scratch.expect("a scratch directory"))],
    );
    let completion = if agents.is_empty() {
        e747_import::Completion::Plain
    } else {
        e747_import::Completion::Preapproved
    };
    e747_import::assert_import_complete(out.ok(), out.stdout.as_bytes(), completion, &out.all());
    sb.start_daemon("2.1.2");
    sb
}

#[test]
fn a_hand_edited_eco_plus_custom_template_project_fails_dispatch_before_any_model_child() {
    let new = new_reader();
    let a = "agt_alpha".to_owned();
    let alpha = e747_import::legacy_agent(&a, "Alpha", "codex", Some("gpt-6.1-sol"), None);
    let sb = imported(HAND_EDITED_ECO, &[alpha]);
    // Both halves of the incompatible state arrived, and the agent inherits.
    let mode = setting(&sb, "defaults.agent.prompt_mode");
    assert_eq!(mode.value, Some(json!("eco")));
    let template = setting(&sb, "prompt.template");
    assert_eq!(template.value, Some(json!("custom {{ task.title }}")));
    let imported_agent = sb.agent_snapshot(&a);
    assert_eq!(imported_agent["adapter"], "codex");
    assert_eq!(imported_agent["config"]["model"], "gpt-6.1-sol");
    assert_eq!(imported_agent["config"]["prompt_mode"], Value::Null);
    let added = sb.run(
        &new,
        &["task", "add", "t", "--assignee", &a, "--quiet"],
        None,
    );
    assert!(added.ok(), "{}", added.all());
    let task = added.stdout.trim().to_owned();
    let queued = sb.client(async |client| {
        client
            .task_get(TaskGetArgs {
                id: Id::new(&task).expect("task id"),
            })
            .await
            .expect("versioned task")
    });
    let queued = json!(queued.entity);
    assert_eq!(queued["status"], "todo", "{queued}");
    assert_eq!(queued["attempts"], 0, "{queued}");
    assert_eq!(queued["assignee"], json!(a), "{queued}");
    let run = sb.run(&new, &["run", &task], None);
    assert!(
        sb.recorded("codex").is_empty(),
        "no model child may be spawned"
    );
    let text = run.all();
    assert!(!run.ok(), "run must fail: {text}");
    assert!(
        text.contains("eco prompt mode is incompatible with custom templates"),
        "Eco custom-template refusal must be visible: {text}"
    );
    let agent = sb.run(&new, &["--json", "agent", "status", &a], None);
    assert_eq!(
        serde_json::from_str::<Value>(&agent.stdout).unwrap()["status"],
        "idle",
        "agent must be released"
    );
    let released = sb.agent_snapshot(&a);
    assert_eq!(released["config"], imported_agent["config"]);
    assert_eq!(released["current_task"], Value::Null, "{released}");
    for (key, before) in [
        ("defaults.agent.prompt_mode", &mode),
        ("prompt.template", &template),
    ] {
        assert_eq!(setting(&sb, key), *before, "{key} must not be rewritten");
    }
}

/// What `init` wrote that the two cases below depend on, the back-off
/// `new_owned` set, and a key 1.1 does not name. Only an import stores one.
const EXTENDED: &str = "project:\n  name: proj\nscheduling:\n  retry_base_delay_ms: 1\n\
     x_extension:\n  keep: me\n";

/// An imported project holding the extension key, with what was stored for it.
fn extended() -> (Sandbox, Value) {
    let mut sb = imported(EXTENDED, &[]);
    let kept = sb.extension_keys();
    assert_eq!(kept["x_extension"], json!({"keep": "me"}), "{kept}");
    (sb, kept)
}

#[test]
fn config_set_and_patch_preserve_unknown_extension_keys_and_round_trip_through_get() {
    let new = new_reader();
    let (mut sb, kept) = extended();
    assert!(
        sb.run(
            &new,
            &["config", "set", "defaults.agent.prompt_mode", "eco"],
            None
        )
        .ok()
    );
    assert_eq!(project_mode(&sb), "eco");
    let patch = sb.run(
        &new,
        &["config", "patch", "-f", "-"],
        Some(r#"{"defaults":{"agent":{"prompt_mode":"normal"}}}"#),
    );
    assert!(patch.ok(), "{}", patch.all());
    assert_eq!(project_mode(&sb), "normal");
    assert_eq!(sb.extension_keys(), kept, "extension key lost");
    let mode = "defaults.agent.prompt_mode";
    for bad in ["turbo", "ECO", ""] {
        let before = (definition(&sb), setting(&sb, mode));
        let out = sb.run(
            &new,
            &["config", "set", "defaults.agent.prompt_mode", bad],
            None,
        );
        assert!(!out.ok(), "`{bad}` must be rejected");
        assert_eq!(
            (definition(&sb), setting(&sb, mode)),
            before,
            "`{bad}` changed the configuration"
        );
    }
}

#[test]
fn concurrent_mode_toggles_and_unrelated_patches_never_corrupt_or_lose_either_write() {
    let new = new_reader();
    let (mut sb, kept) = extended();
    std::thread::scope(|scope| {
        for i in 0..4 {
            let sb = &sb;
            let new = &new;
            scope.spawn(move || {
                for round in 0..3 {
                    let mode = if (i + round) % 2 == 0 {
                        "eco"
                    } else {
                        "normal"
                    };
                    let out = sb.run(
                        new,
                        &["config", "set", "defaults.agent.prompt_mode", mode],
                        None,
                    );
                    assert!(out.ok(), "toggle {i}.{round}: {}", out.all());
                    let patch =
                        format!(r#"{{"scheduling":{{"max_concurrent_agents":{}}}}}"#, 3 + i);
                    let out = sb.run(new, &["config", "patch", "-f", "-"], Some(&patch));
                    assert!(out.ok(), "patch {i}.{round}: {}", out.all());
                }
            });
        }
    });
    // The typed definition must still decode as a whole.
    let _ = definition(&sb);
    assert!(["eco", "normal"].contains(&project_mode(&sb).as_str()));
    let cap = setting(&sb, "scheduling.max_concurrent_agents").value;
    assert!((3..=6).any(|n| cap == Some(json!(n))), "{cap:?}");
    assert_eq!(sb.extension_keys(), kept, "extension key lost");
}

// ── D1-3: dispatch honours override / inheritance next dispatch ────────────

#[test]
fn an_agent_override_wins_over_the_project_mode_and_an_inheriting_agent_follows_the_next_switch() {
    let new = new_reader();
    // `dispatch` below runs `orch run`, a daemon RPC since S2a-cli.
    let sb = Sandbox::new_owned(&new);
    let fixed = sb.seed_agent(&new, "Fixed", "codex", Some("gpt-6.1-sol"), None);
    let follower = sb.seed_agent(&new, "Follower", "codex", Some("gpt-6.1-sol"), None);
    assert!(
        sb.run(
            &new,
            &["agent", "update", &fixed, "--prompt-mode", "normal"],
            None
        )
        .ok()
    );
    assert!(
        sb.run(
            &new,
            &["config", "set", "defaults.agent.prompt_mode", "eco"],
            None
        )
        .ok()
    );

    let fixed_prompt = dispatch(&sb, &fixed, "t1");
    let follower_prompt = dispatch(&sb, &follower, "t2");
    assert!(
        !fixed_prompt.contains(ECO_HINT),
        "override normal must render normal under project eco"
    );
    assert!(
        follower_prompt.contains(ECO_HINT),
        "inheriting agent must render eco"
    );

    // The switch lands on the *next* dispatch of the same agent, no restart.
    assert!(
        sb.run(
            &new,
            &["config", "set", "defaults.agent.prompt_mode", "normal"],
            None
        )
        .ok()
    );
    assert!(
        !dispatch(&sb, &follower, "t3").contains(ECO_HINT),
        "next dispatch must follow the new project mode"
    );
    // Overrides are retained across the switch.
    assert_eq!(sb.agent_snapshot(&fixed)["config"]["prompt_mode"], "normal");
}

// ── D5-6 / D5-8 ────────────────────────────────────────────────────────────

#[test]
fn clearing_the_generic_effort_keeps_a_native_model_suffix_and_never_resurrects_an_override() {
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let model = "openrouter/anthropic/claude-opus-5.5#high";
    let id = sb
        .run(
            &new,
            &[
                "agent",
                "add",
                "Suffixed",
                "--adapter",
                "opencode",
                "--model",
                model,
                "--quiet",
            ],
            None,
        )
        .stdout
        .trim()
        .to_owned();
    assert!(
        sb.run(
            &new,
            &[
                "agent",
                "update",
                &id,
                "--prompt-mode",
                "eco",
                "--effort",
                "high"
            ],
            None
        )
        .ok()
    );
    let out = sb.run(&new, &["agent", "update", &id, "--effort", "default"], None);
    assert!(out.ok(), "{}", out.all());
    let row = sb.agent_snapshot(&id);
    assert_eq!(
        row["config"]["model"], model,
        "native suffix must survive: {row}"
    );
    assert!(
        row["config"]["effort"].is_null(),
        "generic effort must be gone: {row}"
    );
    assert_eq!(
        row["config"]["prompt_mode"], "eco",
        "an unrelated override must not be resurrected or lost: {row}"
    );
    // A conflicting suffix + generic effort is refused at authoring.
    let conflict = sb.run(&new, &["agent", "update", &id, "--effort", "low"], None);
    assert!(
        !conflict.ok(),
        "suffix #high with generic low must conflict: {}",
        conflict.all()
    );
}

#[test]
fn changing_adapter_while_keeping_an_incompatible_effort_is_refused_and_clearing_it_in_the_same_edit_succeeds()
 {
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let flags = ["--model", "claude-sonnet-5-5", "--effort", "xhigh"];
    let id = sb.add_agent("Mover", "claude", &flags);
    let typed_id = sb.add_agent("TypedMover", "claude", &flags);
    let needles = [
        "xhigh",
        "antigravity",
        "low, medium, high",
        "--effort default",
    ];
    sb.check_adapter_switch(&typed_id, "antigravity", Some("gemini-4-argon"), &needles);

    let before = sb.agent_snapshot(&id);
    assert_eq!(before["config"]["effort"], "xhigh");
    let refused = sb.run(
        &new,
        &["agent", "patch", &id, "-f", "-"],
        Some(r#"{"adapter":"antigravity","config":{"model":"gemini-4-argon"}}"#),
    );
    assert!(!refused.ok());
    let text = refused.all();
    for needle in needles {
        assert!(text.contains(needle), "message lacks `{needle}`: {text}");
    }
    assert_eq!(sb.agent_snapshot(&id), before);
    let ok = sb.run(
        &new,
        &["agent", "patch", &id, "-f", "-"],
        Some(r#"{"adapter":"antigravity","config":{"model":"gemini-4-argon","effort":null}}"#),
    );
    assert!(ok.ok(), "{}", ok.all());
    let after = sb.agent_snapshot(&id);
    assert_eq!(after["adapter"], "antigravity");
    assert_eq!(after["config"]["model"], "gemini-4-argon");
    assert!(after["config"]["effort"].is_null());
}
