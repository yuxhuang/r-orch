//! T1 / F4 — effort preparation, failure cleanup and the single production
//! caller (D5-9 dispatch side, D7, production-path audit).
//!
//! Dispatch awaits `Adapter::prepare_effort` before `execute`; every failure
//! goes through the existing run-failure path so no agent is stranded
//! `running`, no claim leaks and no model child is spawned.

mod token_eco_support;

use std::borrow::Cow;
use std::path::{Path, PathBuf};

use orch_domain::{
    AgentStatus, OrchestratorEvent, ReasoningEffort, RunEventType, RunStatus, TaskStatus,
};
use serde_json::json;
use token_eco_support::{Rig, RigSpec, claude_agent, config_with, failed_run, task};

async fn rig_for(effort: Option<ReasoningEffort>, mode: &str) -> Rig {
    let mut agent = claude_agent("agt_a", "Alpha");
    agent.config.effort = effort;
    agent.config.model = Some("claude-opus-5-5".into());
    Rig::new(RigSpec {
        raw_config: config_with(Some(mode), json!({})),
        agents: vec![agent],
        tasks: vec![task("tsk_1", Some("agt_a"))],
        skills: vec![],
        config_store: true,
    })
    .await
}

async fn assert_released(rig: &Rig, why: &str) {
    let state = rig.engine.state.read().await.unwrap();
    assert!(
        state.claimed.is_empty(),
        "{why}: claim leaked {:?}",
        state.claimed
    );
    assert!(
        state.running.is_empty(),
        "{why}: slot leaked {:?}",
        state.running
    );
    assert_eq!(
        rig.agent("agt_a").await.status,
        AgentStatus::Idle,
        "{why}: agent stranded"
    );
    assert_eq!(rig.agent("agt_a").await.current_task, None, "{why}");
}

async fn run_event_text(rig: &Rig, run_id: &str) -> Vec<String> {
    rig.engine
        .runs
        .read_events(run_id)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.data.to_string())
        .collect()
}

// ── ordering and the happy path ─────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn preparation_is_awaited_exactly_once_before_each_execute_in_both_modes() {
    for mode in ["normal", "eco"] {
        let rig = rig_for(Some(ReasoningEffort::High), mode).await;
        rig.dispatch().await;
        assert_eq!(rig.adapter.order(), vec!["prepare", "execute"], "{mode}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_legacy_ignore_clears_only_the_invocation_effort_and_records_the_diagnostic() {
    let rig = rig_for(Some(ReasoningEffort::High), "normal").await;
    rig.adapter
        .prepare_diagnostics(&["legacy-ignored: opencode wire check failed"], true);

    rig.dispatch().await;

    let call = rig.adapter.for_task("tsk_1");
    assert_eq!(
        call.config.effort, None,
        "the invocation copy has the effort cleared"
    );
    assert_eq!(
        call.config.model.as_deref(),
        Some("claude-opus-5-5"),
        "model byte-for-byte"
    );
    assert_eq!(
        rig.agent("agt_a").await.config.effort,
        Some(ReasoningEffort::High),
        "the authored definition is never rewritten"
    );
    let run = &rig.runs().await[0];
    assert_eq!(run.status, RunStatus::Succeeded);
    // Ruling 8: the diagnostic is operator information on the pre-spawn
    // surface, never a run event, so it cannot reach retry `previous_output`
    // or `final_result`.
    let events = rig.engine.runs.read_events(&run.id).await.unwrap();
    assert!(
        events
            .iter()
            .all(|e| !e.data.to_string().contains("legacy-ignored")),
        "the diagnostic leaked into the run log: {events:?}"
    );
    let reported: Vec<(String, String)> = rig
        .events()
        .into_iter()
        .filter_map(|e| match e {
            OrchestratorEvent::OrchestratorError {
                error,
                context,
                fatal: false,
            } if context.starts_with("effort preparation") => Some((context, error)),
            _ => None,
        })
        .collect();
    assert_eq!(
        reported,
        vec![(
            format!("effort preparation for run {} (agent agt_a)", run.id),
            "legacy-ignored: opencode wire check failed".to_owned()
        )],
        "exactly one pre-spawn diagnostic, verbatim"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn with_no_diagnostics_the_run_log_has_only_model_events() {
    let rig = rig_for(None, "normal").await;
    rig.dispatch().await;
    let run = &rig.runs().await[0];
    let text = run_event_text(&rig, &run.id).await.join("\n");
    assert!(!text.contains("effort preparation"), "{text}");
}

// ── failure cleanup ─────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_preparation_error_fails_the_run_releases_everything_and_spawns_no_child() {
    for mode in ["normal", "eco"] {
        let rig = rig_for(Some(ReasoningEffort::Xhigh), mode).await;
        rig.adapter
            .fail_preparation("opencode wire check: unsupported major 3");

        let _ = rig.dispatch_result().await;

        assert_eq!(
            rig.adapter.order(),
            vec!["prepare"],
            "{mode}: execute must never run"
        );
        assert!(rig.adapter.calls().is_empty(), "{mode}: no model child");
        let runs = rig.runs().await;
        assert_eq!(runs.len(), 1, "{mode}");
        assert_eq!(runs[0].status, RunStatus::Failed, "{mode}");
        let error = runs[0].error.clone().unwrap_or_default();
        assert!(
            error.contains("effort preparation failed") && error.contains("unsupported major 3"),
            "{mode}: {error}"
        );
        assert_released(&rig, mode).await;
        let last = rig
            .agent("agt_a")
            .await
            .last_error
            .expect("last_error recorded");
        assert!(
            last.message.contains("effort preparation failed"),
            "{mode}: {last:?}"
        );
        // Normal retry policy: the task is not left in_progress.
        assert_ne!(
            rig.task("tsk_1").await.status,
            TaskStatus::InProgress,
            "{mode}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spawn_error_after_preparation_is_cleaned_up_the_same_way() {
    let rig = rig_for(Some(ReasoningEffort::High), "normal").await;
    rig.adapter.fail_execute("spawn failed: ENOENT");

    let _ = rig.dispatch_result().await;

    assert_eq!(rig.adapter.order(), vec!["prepare", "execute"]);
    let runs = rig.runs().await;
    assert_eq!(runs[0].status, RunStatus::Failed);
    assert_released(&rig, "execute error").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_preparation_that_rewrites_the_model_is_refused_before_execute() {
    let rig = rig_for(Some(ReasoningEffort::High), "normal").await;
    rig.adapter.rewrite_model_in_preparation("some-other-model");

    let _ = rig.dispatch_result().await;

    assert!(
        rig.adapter.calls().is_empty(),
        "a contract violation never reaches execute"
    );
    let runs = rig.runs().await;
    assert_eq!(runs[0].status, RunStatus::Failed);
    assert!(
        runs[0]
            .error
            .clone()
            .unwrap_or_default()
            .contains("changed more than the generic effort"),
        "{:?}",
        runs[0].error
    );
    assert_released(&rig, "contract violation").await;
    assert_eq!(
        rig.agent("agt_a").await.config.model.as_deref(),
        Some("claude-opus-5-5")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_preparation_leaves_the_task_retryable_and_the_next_dispatch_recovers() {
    let rig = rig_for(Some(ReasoningEffort::High), "normal").await;
    rig.adapter.fail_preparation("transient probe failure");
    let _ = rig.dispatch_result().await;
    let after_failure = rig.task("tsk_1").await;
    assert_ne!(after_failure.status, TaskStatus::InProgress);
    assert_eq!(
        after_failure.attempts, 1,
        "the failure consumed one attempt under the normal policy"
    );

    // The operator fixes the environment; the very next dispatch works.
    rig.adapter.fail_preparation_none();
    rig.engine.task_service.retry("tsk_1").await.ok();
    let mut t = rig.task("tsk_1").await;
    t.status = TaskStatus::Todo;
    rig.reseed_task(t).await;
    rig.dispatch().await;
    assert_eq!(
        rig.adapter.order().last().map(String::as_str),
        Some("execute")
    );
    assert_eq!(rig.adapter.calls().len(), 1);
}

// ── D7 engine side: no session, no resume, no shared history ─────────────

#[tokio::test(flavor = "multi_thread")]
async fn prior_runs_with_provider_thread_ids_never_leak_into_the_next_invocation() {
    let rig = rig_for(None, "eco").await;
    // A previous failed run of the same task whose non-output events carry
    // provider session identifiers.
    let mut prior = failed_run(
        "run_prev",
        "tsk_1",
        "agt_a",
        "2025-10-13T16:20:00.000Z",
        "E",
    );
    prior.attempt = 1;
    rig.engine.runs.save(&prior).await.unwrap();
    for (kind, data) in [
        (
            RunEventType::ToolCall,
            json!({"thread_id": "thr_SECRET_123", "session_id": "ses_SECRET_456"}),
        ),
        (
            RunEventType::CommandRun,
            json!({"resume": "--resume ses_SECRET_456"}),
        ),
        (RunEventType::AgentOutput, json!("visible output")),
    ] {
        rig.engine
            .runs
            .append_event(
                "run_prev",
                &orch_domain::RunEvent {
                    timestamp: "2025-10-13T16:00:00.000Z".into(),
                    event_type: kind,
                    data,
                },
            )
            .await
            .unwrap();
    }
    let mut t = task("tsk_1", Some("agt_a"));
    t.attempts = 1;
    rig.reseed_task(t).await;

    rig.dispatch().await;

    let call = rig.adapter.for_task("tsk_1");
    let everything = format!(
        "{}\n{:?}\n{:?}\n{:?}",
        call.all_text(),
        call.env,
        call.config,
        call.workspace
    );
    for forbidden in [
        "thr_SECRET_123",
        "ses_SECRET_456",
        "--resume",
        "--continue",
        "resume",
    ] {
        assert!(
            !everything.contains(forbidden),
            "`{forbidden}` leaked into: {everything}"
        );
    }
    let mut env_keys: Vec<&str> = call.env.keys().map(String::as_str).collect();
    env_keys.sort();
    assert_eq!(
        env_keys,
        ["ORCH_AGENT_ID", "ORCH_AGENT_NAME", "ORCH_TASK_ID"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unrelated_earlier_runs_output_is_not_in_the_next_tasks_prompt() {
    for mode in ["normal", "eco"] {
        let rig = Rig::new(RigSpec {
            raw_config: config_with(Some(mode), json!({})),
            agents: vec![
                claude_agent("agt_a", "Alpha"),
                claude_agent("agt_b", "Beta"),
            ],
            tasks: vec![task("tsk_old", Some("agt_a"))],
            skills: vec![],
            config_store: true,
        })
        .await;
        rig.adapter.push_script(vec![
            Ok(orch_core::test_support::output_event(
                "2025-10-13T16:37:33.426Z",
                "NONCE-7f3a91 remember this",
            )),
            Ok(orch_core::test_support::done_event(
                "2025-10-13T16:37:33.426Z",
            )),
        ]);
        rig.dispatch().await;
        rig.reseed_task(task("tsk_new_a", Some("agt_a"))).await;
        rig.reseed_task(task("tsk_new_b", Some("agt_b"))).await;
        rig.dispatch().await;

        for id in ["tsk_new_a", "tsk_new_b"] {
            let text = rig.adapter.for_task(id).all_text();
            assert!(
                !text.contains("NONCE-7f3a91"),
                "{mode}/{id}: previous conversation leaked"
            );
            assert!(text.contains(&format!("Title of {id}")), "{mode}/{id}");
        }
        // Concurrent unrelated tasks each see only their own task text.
        let a = rig.adapter.for_task("tsk_new_a").prompt;
        let b = rig.adapter.for_task("tsk_new_b").prompt;
        assert!(
            !a.contains("Title of tsk_new_b") && !b.contains("Title of tsk_new_a"),
            "{mode}"
        );
    }
}

// ── production-path audit ───────────────────────────────────────────────

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            if path
                .file_name()
                .is_some_and(|n| n == "tests" || n == "target")
            {
                continue;
            }
            rust_files(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

/// Everything up to the first column-zero `#[cfg(test)]` module or
/// `#[cfg(test)] #[allow]` item. Production code after that point is not
/// returned; the audit reads `container.rs` with [`without_test_modules`].
fn production_part(source: &str) -> &str {
    let mut cut = source.len();
    for marker in [
        "\n#[cfg(test)]\nmod ",
        "\n#[cfg(test)]\npub(crate) mod ",
        "\n#[cfg(test)]\n#[allow",
    ] {
        if let Some(at) = source.find(marker) {
            cut = cut.min(at);
        }
    }
    &source[..cut]
}

// Mask comments and literals without changing byte offsets or line numbers.
// This structural scan is local to container.rs. The caller audit still uses
// its existing method spelling and SQL argument checks.
fn source_code(source: &str) -> String {
    let bytes = source.as_bytes();
    let mut code = bytes.to_vec();
    let mut at = 0;
    while at < bytes.len() {
        let rest = &bytes[at..];
        let len = if rest.starts_with(b"//") {
            rest.iter()
                .position(|&byte| byte == b'\n')
                .unwrap_or(rest.len())
        } else if rest.starts_with(b"/*") {
            block_comment_len(rest)
        } else if let Some(len) = raw_string_len(rest) {
            len
        } else if rest[0] == b'"' {
            cooked_string_len(rest)
        } else if rest[0] == b'\'' {
            // A lifetime or label has no closing quote after a character.
            char_literal_len(&source[at..]).unwrap_or(0)
        } else {
            0
        };
        if len == 0 {
            at += 1;
            continue;
        }
        for byte in &mut code[at..at + len] {
            if *byte != b'\n' {
                *byte = b' ';
            }
        }
        at += len;
    }
    String::from_utf8(code).expect("masking leaves valid UTF-8")
}

fn block_comment_len(rest: &[u8]) -> usize {
    let mut depth = 1;
    let mut at = 2;
    while at < rest.len() {
        if rest[at..].starts_with(b"/*") {
            depth += 1;
            at += 2;
        } else if rest[at..].starts_with(b"*/") {
            depth -= 1;
            at += 2;
            if depth == 0 {
                return at;
            }
        } else {
            at += 1;
        }
    }
    panic!("block comment does not close")
}

fn raw_string_len(rest: &[u8]) -> Option<usize> {
    // The byte and C string prefixes leave their leading b/c in the mask.
    // They carry no structural punctuation, and the r delimiter is identical.
    let delimiter = rest.strip_prefix(b"r")?;
    let hashes = delimiter.iter().take_while(|&&byte| byte == b'#').count();
    let opener = hashes + 1;
    if delimiter.get(hashes) != Some(&b'"') {
        return None;
    }
    let closing = delimiter[opener..]
        .iter()
        .enumerate()
        .find(|&(at, &byte)| {
            byte == b'"' && delimiter[opener + at + 1..].starts_with(&delimiter[..hashes])
        })
        .expect("raw string does not close");
    Some(1 + opener + closing.0 + 1 + hashes)
}

fn cooked_string_len(rest: &[u8]) -> usize {
    let mut at = 1;
    while at < rest.len() {
        match rest[at] {
            b'"' => return at + 1,
            b'\\' => at += 2,
            _ => at += 1,
        }
    }
    panic!("string does not close")
}

fn char_literal_len(rest: &str) -> Option<usize> {
    let value = &rest[1..];
    let len = match value.as_bytes() {
        [b'\\', b'x', ..] => 4,
        [b'\\', b'u', b'{', ..] => value.find('}')? + 1,
        [b'\\', _, ..] => 2,
        [b'\'', ..] => return None,
        _ => value.chars().next()?.len_utf8(),
    };
    (value.as_bytes().get(len) == Some(&b'\'')).then_some(len + 2)
}

fn closing_delimiter(block: &str, open: u8, close: u8) -> Option<usize> {
    let mut depth = 0;
    for (at, byte) in block.bytes().enumerate() {
        match byte {
            byte if byte == open => depth += 1,
            byte if byte == close => {
                depth -= 1;
                if depth == 0 {
                    return Some(at);
                }
            }
            _ => {}
        }
    }
    None
}

/// Blank each rustfmt-style `#[cfg(test)]` module in container.rs while
/// keeping its line numbers and all nonmodule items. Find the end of each
/// body by balancing braces in code, with comments and literals masked.
/// Return both the filtered source and its mask. Filtering a line can remove
/// the start of a trailing block comment, so masking must happen first.
fn without_test_modules(source: &str) -> (String, String) {
    let code = source_code(source);
    let mut kept: Vec<&str> = source.split('\n').collect();
    let mut kept_code: Vec<&str> = code.split('\n').collect();
    let mut next = 0;
    let mut offset = 0;
    for (start, line) in code.split_inclusive('\n').enumerate() {
        offset += line.len();
        if start < next || line.trim() != "#[cfg(test)]" {
            continue;
        }
        let mut item = code[offset..].trim_start();
        while let Some(attribute) = item.strip_prefix("#[") {
            let close = closing_delimiter(&item[1..], b'[', b']')
                .expect("attribute after #[cfg(test)] does not close");
            item = attribute[close..].trim_start();
        }
        assert!(!item.is_empty(), "an item follows #[cfg(test)]");
        let bare = ["pub(crate) ", "pub(super) ", "pub "]
            .iter()
            .find_map(|visibility| item.strip_prefix(visibility))
            .unwrap_or(item);
        if !bare.starts_with("mod ") {
            continue;
        }
        let opener = bare
            .find(['{', ';'])
            .expect("test module has a body or is external");
        let end = if bare.as_bytes()[opener] == b'{' {
            let close = closing_delimiter(&bare[opener..], b'{', b'}').unwrap_or_else(|| {
                panic!("the test module after line {} does not close", start + 1)
            });
            &bare[opener + close + 1..]
        } else {
            &bare[opener + 1..]
        };
        assert!(
            end.split('\n').next().unwrap().trim().is_empty(),
            "a test module must end on its own line"
        );
        // These are suffixes of the same byte-aligned mask, so the distance
        // from the cfg line through the closing delimiter preserves newlines.
        let end_offset = code.len() - end.len();
        let end_line = start
            + 1
            + code[offset..end_offset]
                .bytes()
                .filter(|&b| b == b'\n')
                .count();
        kept[start..=end_line].fill("");
        kept_code[start..=end_line].fill("");
        next = end_line + 1;
    }
    // If an unclosed nested module consumed its parent's brace, the kept
    // parent will now be unbalanced. Fail the audit instead of hiding code.
    let mut depth = 0;
    for line in &kept_code {
        for byte in line.bytes() {
            match byte {
                b'{' => depth += 1,
                b'}' => {
                    assert!(depth > 0, "unexpected closing brace in the filtered source");
                    depth -= 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!(depth, 0, "a block in the filtered source does not close");
    (kept.join("\n"), kept_code.join("\n"))
}

const ITEM_METHOD: &str = ".execute_observing_items(";
const HELD_ITEM_CALL: &str = "adapter.execute_observing_items(";

fn held_launch_item_call_lines(code: &str) -> Vec<usize> {
    let (start, declaration) = code
        .match_indices("pub(crate) mod held_launch {")
        .find(|&(start, _)| {
            // The filtered mask never closes an unopened brace, so equal
            // counts put the declaration at the top level.
            let before = &code[..start];
            (start == 0 || before.ends_with('\n'))
                && before.matches('{').count() == before.matches('}').count()
        })
        .expect("held launch module");
    let open = start + declaration.len() - 1;
    let block = &code[open..];
    let close = closing_delimiter(block, b'{', b'}').expect("held launch module does not close");
    let first_line = 1 + code[..open].bytes().filter(|&byte| byte == b'\n').count();
    block[..close]
        .match_indices(HELD_ITEM_CALL)
        .map(|(at, _)| first_line + block[..at].bytes().filter(|&byte| byte == b'\n').count())
        .collect()
}

#[test]
fn production_code_after_a_test_module_stays_in_the_scan() {
    let source = r#"fn before() {}
#[cfg(test)]
mod tests {
    fn call() { adapter.execute(params) }
}
pub(crate) mod held {
    fn launch() { adapter.execute(params) }
    #[cfg(test)]
    pub(crate) mod tests {
        mod deeper {
        }
        fn call() { adapter.execute(params) }
    }
    fn after() {}
}
"#;
    assert_eq!(
        without_test_modules(source)
            .0
            .split('\n')
            .collect::<Vec<_>>(),
        [
            "fn before() {}",
            "",
            "",
            "",
            "",
            "pub(crate) mod held {",
            "    fn launch() { adapter.execute(params) }",
            "",
            "",
            "",
            "",
            "",
            "",
            "    fn after() {}",
            "}",
            "",
        ]
    );
}

#[test]
fn a_test_module_in_another_file_or_behind_more_attributes_removes_only_itself() {
    let source = r#"#[cfg(test)]
#[path = "external.rs"]
pub(crate) mod external;
fn between() {}
#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "fixture"
)]
mod tests {
} // mod tests
fn after() {}
"#;
    let (scanned, _) = without_test_modules(source);
    let kept: Vec<&str> = scanned.lines().filter(|line| !line.is_empty()).collect();
    assert_eq!(kept, ["fn between() {}", "fn after() {}"]);
}

#[test]
fn a_test_only_item_that_is_not_a_module_stays_in_the_scan() {
    let source = "fn launch() {\n    #[cfg(test)]\n    probe.execute(params);\n}\n";
    assert_eq!(without_test_modules(source).0, source);
}

#[test]
#[should_panic(expected = "does not close")]
fn a_test_module_that_does_not_close_fails_the_audit() {
    without_test_modules("#[cfg(test)]\nmod tests {\n    fn call() {}\n");
}

#[test]
fn test_module_ends_at_its_code_brace_after_multiline_literals_and_nested_comments() {
    let source = r####"#[cfg(test)]
/* attributes can contain a bracket in a string */
#[allow(dead_code, reason = "]")]
mod tests {
    const RAW: &str = r##"
} "# still in the raw string
#[cfg(test)]
mod fake {
"##;
    const COOKED: &str = "escaped quote: \"
} and another line";
    const RAW_BYTES: &[u8] = br"}";
    const RAW_C: &CStr = cr#"}"#;
    const COOKED_BYTES: &[u8] = b"}";
    const COOKED_C: &CStr = c"}";
    const CHAR: char = '}';
    const ESCAPED_CHAR: char = '\'';
    const UNICODE_CHAR: char = '🦀';
    const UNICODE_ESCAPE: char = '\u{7D}';
    const BYTE: u8 = b'\x7d';
    /* comment with a nested /* comment */
} still in the outer comment */
    // }
    fn hidden<'a>() { probe.execute(params); }
}
fn kept() {}
"####;
    let (scanned, _) = without_test_modules(source);
    let kept: Vec<_> = scanned
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.is_empty())
        .collect();
    assert_eq!(kept, [(source.lines().count() - 1, "fn kept() {}")]);
}

#[test]
#[should_panic(expected = "does not close")]
fn a_missing_nested_test_module_close_cannot_consume_the_parent_close() {
    without_test_modules(
        "mod parent {\n    #[cfg(test)]\n    mod tests {\n        fn hidden() {}\n}\n",
    );
}

#[test]
fn held_launch_locator_ignores_comments_literals_excluded_tests_and_later_modules() {
    let source = r##"/* pub(crate) mod held_launch { adapter.execute_observing_items() } */
pub(crate) mod held_launch {
    // adapter.execute_observing_items()
    const SPELLING: &str = r#"adapter.execute_observing_items( }"#;
    /*
}
adapter.execute_observing_items();
    */
    #[cfg(test)]
    mod tests { fn ignored() { adapter.execute_observing_items(); } } /*
}
*/
    fn launch() { adapter.execute_observing_items(); }
}
mod later { fn moved() { adapter.execute_observing_items(); } }
"##;
    assert_eq!(
        held_launch_item_call_lines(&without_test_modules(source).1),
        [13]
    );
}

#[test]
fn calls_in_sibling_modules_do_not_match_held_launch() {
    let source = r"mod sibling {
    pub(crate) mod held_launch {
        fn moved() { adapter.execute_observing_items(); }
    }
}
pub(crate) mod held_launch {
    // adapter.execute_observing_items()
}
mod later { fn moved() { adapter.execute_observing_items(); } }
";
    assert!(held_launch_item_call_lines(&without_test_modules(source).1).is_empty());
}

#[test]
fn a_column_zero_nested_module_is_not_mistaken_for_held_launch() {
    let source = r"mod sibling {
pub(crate) mod held_launch {
    fn moved() { adapter.execute_observing_items(); }
}
}
pub(crate) mod held_launch {
    fn launch() { adapter.execute_observing_items(); }
}
";
    assert_eq!(
        held_launch_item_call_lines(&without_test_modules(source).1),
        [7]
    );
}

// Recognise only a borrowed format! with one complete cooked string literal,
// followed by the second execute argument. This covers captured SQL identifiers
// without exempting a receiver or arbitrary expressions containing format!.
fn is_closed_borrowed_format_sql(argument: &str) -> bool {
    let Some(literal) = argument
        .strip_prefix('&')
        .and_then(|s| s.trim_start().strip_prefix("format!"))
        .and_then(|s| s.trim_start().strip_prefix('('))
        .and_then(|s| s.trim_start().strip_prefix('"'))
    else {
        return false;
    };
    let mut escaped = false;
    for (at, ch) in literal.char_indices() {
        if escaped {
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return literal[at + 1..]
                .trim_start()
                .strip_prefix(')')
                .is_some_and(|rest| rest.trim_start().starts_with(','));
        }
    }
    false
}

fn is_adapter_execute_candidate(source: &str) -> bool {
    let first_line = source.lines().next().unwrap_or_default();
    first_line.match_indices(".execute(").any(|(at, _)| {
        let argument = source[at + ".execute(".len()..].trim_start();
        // rusqlite shares this method name, but a string literal cannot be
        // Adapter's ExecuteParams. A closed borrowed format! SQL string also
        // cannot be ExecuteParams; keep every other argument/receiver a candidate.
        let string_literal = argument.starts_with('"')
            || argument
                .strip_prefix('r')
                .is_some_and(|rest| rest.trim_start_matches('#').starts_with('"'));
        !string_literal && !is_closed_borrowed_format_sql(argument)
    })
}

#[test]
fn execute_audit_distinguishes_sql_literals_from_adapter_params() {
    for line in [
        "adapter.execute(params)",
        "other.execute(params)",
        "sp.execute(params)",
        "conn.execute(r#params)",
        "conn.execute(\"SELECT 1\", []); adapter.execute(params)",
        "adapter.execute(params); // conn.execute(\"SELECT 1\", [])",
    ] {
        assert!(is_adapter_execute_candidate(line), "{line}");
    }
    for line in [
        "sp.execute(\"INSERT INTO blobs VALUES (?1)\", params![hash])",
        "sp.execute(\n  \"INSERT INTO blobs VALUES (?1)\", params![hash])",
        "conn.execute(  \"UPDATE runs SET prompt_sha256=?1\", params![hash])",
        "conn.execute(r\"DELETE FROM blobs\", [])",
        "conn.execute(r###\"UPDATE task_attachments SET name=?1\"###, [name])",
    ] {
        assert!(!is_adapter_execute_candidate(line), "{line}");
    }
}

#[test]
fn execute_audit_excludes_closed_borrowed_format_sql() {
    for source in [
        r#"this.sql.tx.execute(&format!("DELETE FROM {table} WHERE task_id=?1"), params![id])"#,
        "this.sql.tx.execute(\n &format!(\"INSERT INTO {table} VALUES(?1,?2,?3)\"), params![id])",
        r#"other.execute(&format!("SELECT \"quoted\" FROM {table}"), [])"#,
    ] {
        assert!(!is_adapter_execute_candidate(source), "{source}");
    }
}

#[test]
fn execute_audit_keeps_adapter_calls_beside_formatted_sql() {
    for source in [
        "this.sql.tx.execute(params)",
        "adapter.execute(ExecuteParams { prompt: format!(\"{text}\"), ..params })",
        r#"conn.execute(&format!("SELECT {column}"), []); other.execute(params)"#,
        r#"other.execute(params); conn.execute(&format!("SELECT {column}"), [])"#,
        r#"conn.execute(&format!("SELECT {column}").into())"#,
        r#"conn.execute(&format!(sql), [])"#,
        r#"conn.execute(&format!("SELECT {column}""#,
        r#"conn.execute(&format!("SELECT {}", column), [])"#,
    ] {
        assert!(is_adapter_execute_candidate(source), "{source}");
    }
}

#[test]
fn dispatch_is_the_only_production_caller_of_adapter_execute_and_awaits_preparation_first() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(&crates).unwrap().flatten() {
        let src = entry.path().join("src");
        if src.is_dir() {
            rust_files(&src, &mut files);
        }
    }
    assert!(
        files.len() > 100,
        "scanner found only {} files",
        files.len()
    );

    let mut callers = Vec::new();
    let mut wrapper_callers = Vec::new();
    let mut observing_callers = Vec::new();
    let mut item_callers = Vec::new();
    let mut version_fills = Vec::new();
    let mut held_item_call_lines = Vec::new();
    for file in &files {
        // A whole file that is test support (e.g. core/test_support, tests/ modules).
        let rel = file
            .strip_prefix(&crates)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if rel.contains("/test_support/") || rel.contains("/orchestrator/tests/") {
            continue;
        }
        let text = std::fs::read_to_string(file).unwrap();
        // container.rs keeps production code, the held launch among it, after
        // its test modules.
        let in_container = rel == "orch-engine/src/container.rs";
        let (prod, code) = if in_container {
            let (prod, code) = without_test_modules(&text);
            (Cow::Owned(prod), Some(code))
        } else {
            (Cow::Borrowed(production_part(&text)), None)
        };
        if rel == "orch-engine/src/orchestrator/collect.rs" {
            assert!(
                prod.contains("async fn collect_items_observing("),
                "the test-module cut must leave the inactive collector in the scan"
            );
        }
        if let Some(code) = &code {
            held_item_call_lines = held_launch_item_call_lines(code);
        }
        let mut code_lines = code.as_deref().unwrap_or(&prod).split_inclusive('\n');
        let mut offset = 0;
        for (n, line) in prod.split_inclusive('\n').enumerate() {
            let code_line = code_lines.next().expect("mask preserves lines");
            let remaining = &prod[offset..];
            offset += line.len();
            let t = line.trim_start();
            if t.starts_with("//") || t.starts_with("///") {
                continue;
            }
            // The held launch's wrapper shares the method name. It takes two
            // arguments, so this exact call cannot be `Adapter::execute`, and
            // the wrapper's body is scanned like any other production code.
            if in_container && t.trim_end() == "launched.execute(adapter.as_ref(), params)" {
                wrapper_callers.push((rel.clone(), n + 1));
                continue;
            }
            if line.contains(".execute(")
                && !line.contains("sqlx")
                && !line.contains("query")
                && is_adapter_execute_candidate(remaining)
            {
                callers.push((rel.clone(), n + 1, line.trim().to_owned()));
            }
            if line.contains(".execute_observing(") {
                observing_callers.push((rel.clone(), n + 1, line.trim().to_owned()));
            }
            for _ in code_line.match_indices(ITEM_METHOD) {
                item_callers.push((rel.clone(), n + 1, line.trim().to_owned()));
                if !in_container {
                    break; // Keep the existing line heuristic in the other files.
                }
            }
            if line.contains(".fill_adapter_version(") {
                version_fills.push((rel.clone(), n + 1, line.trim().to_owned()));
            }
        }
    }

    // Amendment 6: the launch calls the provided `execute_observing`, whose
    // default is the only remaining `execute` call. Amendment 7: the provided
    // `execute_observing_items` delegates to it by default, and only the held
    // launch calls the item method.
    assert_eq!(
        callers.len(),
        1,
        "exactly one production Adapter::execute call is allowed; found {callers:#?}"
    );
    let (rel, _line, text) = &callers[0];
    assert!(rel.ends_with("orch-core/src/adapter.rs"), "{rel}");
    assert!(text.contains("self.execute("), "{text}");
    assert_eq!(
        observing_callers.len(),
        2,
        "only the launch and the item default may call Adapter::execute_observing; found {observing_callers:#?}"
    );
    for (file, call) in [
        (
            "orch-engine/src/orchestrator/dispatch.rs",
            "adapter.execute_observing(",
        ),
        ("orch-core/src/adapter.rs", "self.execute_observing("),
    ] {
        assert!(
            observing_callers
                .iter()
                .any(|(rel, _, text)| rel.ends_with(file) && text.contains(call)),
            "{file}: {observing_callers:#?}"
        );
    }
    assert_eq!(wrapper_callers.len(), 1, "{wrapper_callers:#?}");
    assert_eq!(item_callers.len(), 1, "{item_callers:#?}");
    assert_eq!(item_callers[0].0, "orch-engine/src/container.rs");
    // Bind the counted occurrence to the same line in the filtered module.
    assert_eq!(
        held_item_call_lines,
        [item_callers[0].1],
        "the sole item call belongs to the inactive held launch"
    );
    // E401: no run is given a probed CLI version in 1.1.
    assert!(version_fills.is_empty(), "{version_fills:#?}");

    // The only execute call stays shared. Both launch paths must await the
    // hook and install its checked config before handing off to that helper.
    for (file, entry) in [
        ("dispatch.rs", "async fn dispatch_claimed("),
        ("daemon.rs", "async fn daemon_launch_task_with_guard("),
    ] {
        let source =
            std::fs::read_to_string(crates.join("orch-engine/src/orchestrator").join(file))
                .unwrap();
        let launch = &source[source.find(entry).expect("launch entry point")..];
        let execute_at = launch
            .find("self.execute_prepared(")
            .expect("launch hands off to the shared execute helper");
        let prepare_at = launch[..execute_at]
            .find(".prepare_effort(&params)")
            .expect("launch invokes the preparation hook before execute_prepared");
        let between = &launch[prepare_at..execute_at];
        if file == "daemon.rs" {
            assert!(
                between
                    .trim_start_matches(".prepare_effort(&params)")
                    .trim_start()
                    .starts_with(".await"),
                "the daemon launch must await the hook result"
            );
        } else {
            // The retained unit-test scheduler polls its pinned hook future in
            // select!, so cancellation can settle before a model is spawned.
            assert!(between.contains("tokio::pin!(preparation)"));
            assert!(between.contains("prepared = &mut preparation => prepared"));
        }
        assert!(
            between.contains("check_preparation"),
            "{file}: the contract guard sits between hook and spawn"
        );
        assert!(
            between.contains("params.config = preparation.config"),
            "{file}: the prepared config is what executes"
        );
    }
}

#[test]
fn only_the_opencode_adapter_overrides_the_preparation_hook() {
    let infra = Path::new(env!("CARGO_MANIFEST_DIR")).join("../orch-infra/src/adapters");
    let mut overriders = Vec::new();
    for entry in std::fs::read_dir(&infra).unwrap().flatten() {
        let path = entry.path();
        if path.extension().is_some_and(|e| e == "rs") {
            let text = std::fs::read_to_string(&path).unwrap();
            if production_part(&text).contains("fn prepare_effort") {
                overriders.push(path.file_name().unwrap().to_string_lossy().into_owned());
            }
        }
    }
    overriders.sort();
    assert_eq!(
        overriders,
        ["opencode.rs"],
        "ruling 7: only OpenCode overrides the identity hook"
    );
}
