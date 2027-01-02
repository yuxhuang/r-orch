//! The serving daemon must not gain another uncoordinated process builder.
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

// These constructions have reviewed admission, execute in other processes,
// or run only in test binaries.
// Counts are deliberate: adding a second construction to an allowed file fails.
const EXCEPTIONS: &[(&str, usize, &str)] = &[
    (
        "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/cascade_events/protected_recovery/cuts.rs",
        2,
        "cfg(test) process cuts: one compile of the sync witness and one re-execution of \
         the test binary, each in a cleared environment under a private temporary root",
    ),
    (
        "orch-infra/src/sqlite/restore/facade/tests/killed.rs",
        1,
        "cfg(test) R138 crash child: the test binary re-executes one exact test that \
         restores an invented project under a private temporary folder and kills itself",
    ),
    (
        "orch-cli/src/held_bootstrap.rs",
        1,
        "held child validates RELEASE before same-process CommandExt::exec",
    ),
    (
        "orch-cli/src/spawn_subscriber_tests.rs",
        1,
        "cfg(test) fresh-process production subscriber fixture",
    ),
    (
        "orch-cli/src/commands/task/attachment.rs",
        1,
        "cfg(test) attachment client fixtures: exact re-execution of the test binary in a \
         cleared environment with a private home and data directory; bounded, killed at the \
         bound and reaped",
    ),
    (
        "orch-cli/src/commands/init.rs",
        1,
        "adapter version probe in the explicit initialization client",
    ),
    (
        "orch-daemon/src/bootstrap.rs",
        1,
        "offline init git helper; serving lifecycle never calls initialize",
    ),
    ("orch-cli/src/editor.rs", 1, "editor runs in the CLI client"),
    (
        "orch-daemon/src/detach.rs",
        1,
        "explicit starter re-executes before serving; lifecycle never calls it",
    ),
    (
        "orch-daemon/src/discovery.rs",
        2,
        "cfg(test) current_exe stale-socket child is reaped without passing its listener \
         to the test runner; Git checks stage visibility in a disposable repository with a cleared environment",
    ),
    (
        "orch-daemon/src/import.rs",
        1,
        "cfg(test) system python3 edits a synthetic SQLite fixture while the import is paused; the serving daemon never reaches it",
    ),
    (
        "orch-engine/src/review_runner.rs",
        1,
        "fallback runner; daemon injects SnapshotCommandRunner in lifecycle::Running::build",
    ),
    (
        "orch-infra/src/adapters/claude.rs",
        3,
        "cfg(test) two child cleanup fixtures and the fresh-process child of the default-prompt-directory equivalence test",
    ),
    (
        "orch-infra/src/adapters/util.rs",
        1,
        "cfg(test) ETXTBSY-safe version-probe script writer",
    ),
    (
        "orch-infra/src/data_dir/confined.rs",
        1,
        "cfg(test) exact crash-child re-exec with a cleared environment and private fixture; parent waits for exit 73",
    ),
    (
        "orch-infra/src/data_dir/backup/restore/manifest/archive/pack/tests.rs",
        2,
        "cfg(test) system_tar_lists_the_emitted_members_in_order invokes system tar on one synthetic archive; \
         publication_survives_the_after_link_cut_and_preserves_mode_in_each_umask re-executes one exact test \
         that sets its own umask and ends at a publication boundary. Both clear the environment and bound and reap their children.",
    ),
    (
        "orch-infra/src/process/held.rs",
        2,
        "cfg(test) /bin/sleep holds a duplicate descriptor in the fixture; \
         /usr/bin/python3 runs the fixture supervisor that waits for adopted children",
    ),
    (
        "orch-infra/src/data_dir/spool.rs",
        1,
        "cfg(test) synthetic SIGKILL child; parent reaps it before fixture cleanup",
    ),
    (
        "orch-infra/src/sqlite/backup/tests.rs",
        2,
        "cfg(test) exact libtest re-exec for private backup fixtures and fixed /bin/sh \
         wrapper that sets the descriptor limit only in the child before exec. Both clear \
         the inherited environment, pass the test TMPDIR and wait synchronously.",
    ),
    (
        "orch-infra/src/sqlite/leases/restart_tests.rs",
        2,
        "cfg(test) exact self-test executable proves committed/uncommitted SQLite WAL exit/reopen; \
         env_clear with private HOME/TMPDIR/global config and synchronous status wait reaps each child",
    ),
    (
        "orch-infra/src/sqlite/writer/tests/mod.rs",
        1,
        "cfg(test) bounded writer scenario; child is killed and reaped before fixture cleanup",
    ),
    (
        "orch-infra/src/storage/message.rs",
        1,
        "cfg(test) cross-process append fixture",
    ),
    (
        "orch-infra/src/storage/remote.rs",
        1,
        "cfg(test) process-liveness fixture; production hostname must be gated",
    ),
    (
        "orch-infra/src/workspace/tests.rs",
        1,
        "cfg(test) workspace git setup",
    ),
    (
        "orch-infra/src/workspace/test_support.rs",
        2,
        "cfg(test) scripted/real process fake",
    ),
    (
        "orch-engine/src/orchestrator/claim_v2/tests/sqlite.rs",
        1,
        "cfg(test) self-test executable selects the exact interrupted_reservation_child test; \
         env_clear and private fixture paths isolate it; a 30-second output wait and \
         kill-on-drop bound cleanup",
    ),
    (
        RECONCILIATION,
        1,
        "cfg(test) reconciliation::FixtureChild::spawn re-executes the current libtest binary \
         with an exact selector, a cleared environment and a private root. The owner collects \
         the direct child on success and kills and reaps it on timeout or unwind.",
    ),
    (
        "orch-engine/src/container.rs",
        1,
        "cfg(test) restart_authority::tests::FileFixture::document runs /usr/bin/sha256sum \
         with a path argument inside a #[cfg(test)] module whose parent is inactive, \
         cfg(target_os = \"linux\") restart_authority; only test bodies call it, the \
         synchronous output wait reaps the child, and the non-test library holds no such command. \
         The exception is bound to that exact function body: a construction anywhere else in the \
         mixed-build file, or in the fixture module once its #[cfg(test)] is gone, is rejected \
         even when the file count stays one",
    ),
    (
        "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests.rs",
        2,
        "cfg(test) synthetic Git setup, two sites; env_clear, private HOME and disabled global config; synchronous output wait. \
         The second is NativeFixture::new in the #[cfg(test)] file_native module (the file is itself #[cfg(test)] pub(super) mod tests): \
         /usr/bin/git init and an empty base commit in the fixture root with env_clear, HOME set to that root and GIT_CONFIG_NOSYSTEM; \
         only test bodies construct the fixture",
    ),
    (
        R37_USAGE,
        1,
        "cfg(test) LateUsageWriter::new creates one private mode-0600 FIFO with mkfifo, \
         clears the environment and waits for exit. The synthetic Pi starts one background \
         Bash writer through the held launch, with an independent timed FIFO read and no \
         further children",
    ),
    (
        "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/regressions.rs",
        2,
        "cfg(test) synthetic Git setup and private criteria-race FIFO; synchronous output waits",
    ),
    (
        "orch-engine/src/container/assembly/workspace_tests.rs",
        2,
        "cfg(test) fixture, two sites. (1) closed-environment synthetic Git setup and query: \
         env_clear, private HOME, disabled global and system configuration, the project root as \
         working directory, synchronous output wait. (2) exact self-test re-exec as the fixture \
         parent the controller judges and kills: env_clear with a private HOME, TMPDIR and \
         working directory under a root the controller owns, null output, a piped standard input \
         the controller holds open so that the parent ends if the controller does. A guard owns \
         the child from the instant it exists; on every exit (an explicit close, a failed \
         assertion, an unwind) one cleanup runs whose steps never panic and are independent: it \
         reads the parent's announcement fallibly, so that valid JSON that is not an identity \
         (a process id that is zero or above the signed range included) is named as a failure \
         and the rest still runs, asks the parent's own owner to stop the \
         held start it announced, kills the parent and waits for it, retrying a failed wait, \
         and confirms the announced helper's identity gone. The root, which the guard owns as a \
         path and which holds the parent's own project (the parent never removes it, not even \
         when it unwinds), is removed only when the parent's wait returned and the helper is \
         confirmed gone, or the parent never began the dispatch that launches one; otherwise it \
         is kept and named, as it is for a helper that may exist unannounced, cannot be \
         observed or whose announcement is unreadable. The helper is never signalled by number",
    ),
    (
        "orch-engine/src/orchestrator/tests/resilience.rs",
        1,
        "cfg(test) process existence assertion",
    ),
    (
        "orch-engine/src/orchestrator/tests/remote.rs",
        1,
        "cfg(test) fake remote child",
    ),
    (
        "orch-peer/src/worker_env_tests.rs",
        1,
        "cfg(test) environment isolation subprocess",
    ),
    (
        "orch-infra/src/workspace/owned_refs.rs",
        1,
        "cfg(test) Git fixture factory; env_clear with private HOME/TMPDIR and synchronous output wait",
    ),
];

// Files that start a process through a constructor counted above but build no
// `Command`, so hold no count there: the file, the helper that reaches the
// constructor (data_dir/spool.rs `crash_command`, sqlite/writer/tests/mod.rs
// `in_scenario_child`) and the header of the module holding the tests, empty
// when they sit at file level. BORROWED must name every call to the helper in
// the file, so a missing row fails even when it was the file's last.
const BORROWERS: &[(&str, &str, &[&str])] = &[
    (
        "orch-infra/src/data_dir/stop_record.rs",
        "crash_command",
        &["#", "[", "cfg", "(", "test", ")", "]", "mod", "tests"],
    ),
    (WRITER_STOP, "in_scenario_child", &[]),
    (R119_CONSENT, ".launch", &[]),
    (
        "orch-engine/tests/usage_accounting_absence.rs",
        "ClaudeAdapter",
        &[],
    ),
];

const WRITER_STOP: &str = "orch-infra/src/sqlite/writer/tests/stop.rs";
const R119_CONSENT: &str = "orch-cli/tests/import_typed_consent.rs";
const OFFLINE_RECOVERY: (&str, &str) = (
    "orch-cli/tests/import_offline.rs",
    "written_agent_limit_recovery_finishes_after_an_early_and_a_late_stop",
);
const R119_CHILD: &str = "Project::launch starts the real import CLI only, in its own process \
     group with a cleared environment and private root, PTY and output. Waits are bounded and \
     the child is killed and reaped on failure.";
const WRITER_SCENARIO: &str = "cfg(test) writer stop scenario in a re-executed test binary; \
     in_scenario_child bounds, kills and reaps it";

// Each row is a BORROWERS file, a test in it and its true number of calls.
const BORROWED: &[(&str, &str, usize, &str)] = &[
    (
        R119_CONSENT,
        "fixed_phrase_restarts_after_unlock_and_covers_a_changed_named_pid_and_preapproval",
        1,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "wrong_partial_and_eof_answers_leave_the_source_unimported",
        1,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "interrupt_and_terminate_cancel_the_question",
        1,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "both_signals_exit_when_the_final_stdout_pipe_is_full",
        1,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "dry_run_redirection_and_hard_refusals_do_not_prompt",
        4,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "an_explicitly_named_run_that_becomes_live_is_covered_without_a_second_question",
        1,
        R119_CHILD,
    ),
    (R119_CONSENT, "yes_confirms_without_asking", 1, R119_CHILD),
    (
        R119_CONSENT,
        "new_unnamed_local_remote_and_missing_names_refuse_the_second_pass",
        1,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "second_pass_rechecks_the_listener_and_destination",
        1,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "typed_consent_refuses_a_retargeted_alias_or_replaced_source_directory",
        1,
        R119_CHILD,
    ),
    (
        R119_CONSENT,
        "unfinished_resume_asks_again_after_releasing_the_retained_lock",
        2,
        R119_CHILD,
    ),
    (
        "orch-infra/src/data_dir/stop_record.rs",
        "a_stop_record_is_whole_after_a_kill_at_each_step_of_its_publication",
        1,
        "cfg(test) synthetic self-killing child; a bounded wait reaps each one, killing it first at the bound",
    ),
    (
        WRITER_STOP,
        "the_transaction_in_progress_commits_and_queued_work_is_not_run_after_the_drain_deadline",
        1,
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "queued_work_is_drained_before_the_deadline",
        1,
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "a_retried_commit_is_given_up_at_the_drain_deadline",
        1,
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "a_retried_begin_is_given_up_at_the_drain_deadline",
        1,
        WRITER_SCENARIO,
    ),
    (
        WRITER_STOP,
        "a_writer_still_running_at_the_bound_gives_no_proof_until_it_has_ended",
        1,
        WRITER_SCENARIO,
    ),
    (
        "orch-engine/tests/usage_accounting_absence.rs",
        "native_claude_finish_starts_no_version_probe_before_any_diagnostic",
        1,
        "test binary only: a native held launch of a private fake claude, then its version \
         diagnostic; private PATH and HOME in a cleared environment under a 30-second bound",
    ),
];

fn sources(dir: &Path, paths: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, paths);
        } else if path.extension().is_some_and(|s| s == "rs") {
            paths.push(path);
        }
    }
}

// Tokenize only what this guard needs. Comments and string/character literals
// cannot invent a construction or unbalance a closure. The scoped fix permits
// no new parser dependency, so this guard uses only the tokens it checks.
fn tokens(source: &str) -> Vec<String> {
    scan_tokens(source, false)
}

fn scan_tokens(source: &str, keep_literals: bool) -> Vec<String> {
    let b = source.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b[i..].starts_with(b"//") {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b[i..].starts_with(b"/*") {
            let mut depth = 1;
            i += 2;
            while i < b.len() && depth > 0 {
                if b[i..].starts_with(b"/*") {
                    depth += 1;
                    i += 2;
                } else if b[i..].starts_with(b"*/") {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Raw strings (also catches the r in br#"..."# on the next iteration).
        if b[i] == b'r' {
            let start = i;
            let mut quote = i + 1;
            while quote < b.len() && b[quote] == b'#' {
                quote += 1;
            }
            if quote < b.len() && b[quote] == b'"' {
                let end = format!("\"{}", "#".repeat(quote - start - 1));
                i = source[quote + 1..]
                    .find(&end)
                    .map_or(b.len(), |n| quote + 1 + n + end.len());
                if keep_literals {
                    out.push(source[start..i].into());
                }
                continue;
            }
        }
        let character =
            b[i] == b'\'' && (b.get(i + 2) == Some(&b'\'') || b.get(i + 1) == Some(&b'\\'));
        if b[i] == b'"' || character {
            let start = i;
            let quote = b[i];
            i += 1;
            while i < b.len() {
                if b[i] == b'\\' {
                    i = (i + 2).min(b.len());
                } else if b[i] == quote {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
            if keep_literals {
                out.push(source[start..i].into());
            }
            continue;
        }
        if b[i].is_ascii_alphanumeric() || b[i] == b'_' {
            let start = i;
            i += 1;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            out.push(source[start..i].into());
        } else {
            out.push(char::from(b[i]).to_string());
            i += 1;
        }
    }
    out
}

fn gated_sections(t: &[String]) -> Vec<std::ops::Range<usize>> {
    let mut ranges = Vec::new();
    for i in 0..t.len().saturating_sub(4) {
        if t[i..i + 5] != ["with_spawn_gate", "(", "|", "|", "{"] {
            continue;
        }
        let mut depth = 1;
        let mut end = i + 5;
        while depth > 0 && end < t.len() {
            if t[end] == "{" {
                depth += 1;
            }
            if t[end] == "}" {
                depth -= 1;
            }
            end += 1;
        }
        assert_eq!(depth, 0, "unterminated spawn section");
        let body = &t[i + 5..end - 1];
        assert!(
            !body.iter().any(|s| s == "await"),
            "spawn gate held across await"
        );
        assert!(
            !body.windows(3).any(|w| w[0] == "."
                && ["output", "wait", "wait_with_output", "status"].contains(&w[1].as_str())
                && w[2] == "("),
            "spawn gate held across child wait"
        );
        ranges.push(i + 5..end - 1);
    }
    ranges
}

fn command_names(streams: &[&[String]]) -> BTreeSet<String> {
    let mut names = BTreeSet::from(["Command".to_owned(), "CommandBuilder".to_owned()]);
    loop {
        let before = names.len();
        for t in streams {
            for w in t.windows(3) {
                if names.contains(&w[0]) && w[1] == "as" {
                    names.insert(w[2].clone());
                }
            }
            for (i, w) in t.windows(3).enumerate() {
                if w[0] == "type" && w[2] == "=" {
                    let end = t[i..].iter().position(|s| s == ";").unwrap_or(t.len() - i) + i;
                    if t[i..end].iter().any(|s| names.contains(s)) {
                        names.insert(w[1].clone());
                    }
                }
            }
        }
        if names.len() == before {
            return names;
        }
    }
}

fn constructions(t: &[String], names: &BTreeSet<String>) -> Vec<usize> {
    // Also reject constructor function references passed to an indirect caller.
    t.windows(4)
        .enumerate()
        .filter_map(|(i, w)| {
            (names.contains(&w[0])
                && w[1] == ":"
                && w[2] == ":"
                && ["new", "default"].contains(&w[3].as_str()))
            .then_some(i)
        })
        .collect()
}

const CONTAINER: &str = "orch-engine/src/container.rs";
const START: &str = "orch-engine/src/orchestrator/lifecycle_v2/start.rs";
const LIFECYCLE_COORDINATOR: &str = "orch-engine/src/orchestrator/lifecycle_v2/coordinator.rs";
const LIFECYCLE_TESTS: &str = "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests.rs";
const R37_USAGE: &str =
    "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/interrupted_usage.rs";
const RECONCILIATION: &str = "orch-engine/src/orchestrator/lifecycle_v2/start/tests.rs";

// R37_USAGE cases whose fixture child starts through the native held manager.
// They build no `Command`, and BORROWED reads only `#[test] fn`, so each row is
// a test and the whole body that takes it to the shared launch.
const HELD_OUTCOMES: &[(&str, &str)] = &[
    (
        "reported_terminal_outcomes_exit_one_file",
        r#"assert_reported_terminal_outcomes("file", Some(1)).await;"#,
    ),
    (
        "reported_terminal_outcomes_exit_one_sqlite",
        r#"assert_reported_terminal_outcomes("sqlite", Some(1)).await;"#,
    ),
    (
        "reported_terminal_outcomes_signalled_file",
        r#"assert_reported_terminal_outcomes("file", None).await;"#,
    ),
    (
        "reported_terminal_outcomes_signalled_sqlite",
        r#"assert_reported_terminal_outcomes("sqlite", None).await;"#,
    ),
];

// Index of the brace that closes the one opened at `open`.
fn closing(t: &[String], open: usize) -> usize {
    let mut depth = 0;
    for (i, s) in t.iter().enumerate().skip(open) {
        if s == "{" {
            depth += 1;
        } else if s == "}" {
            depth -= 1;
            if depth == 0 {
                return i;
            }
        }
    }
    panic!("unterminated block opened at token {open}");
}

// Bodies of the items whose header tokens, then `{`, sit directly in `within`
// (not inside any nested block). Like the other guards, this reads tokens, so a
// comment or string cannot supply a header and an attribute cannot be implied.
fn direct_bodies(
    t: &[String],
    within: std::ops::Range<usize>,
    header: &[&str],
) -> Vec<std::ops::Range<usize>> {
    let mut bodies = Vec::new();
    let mut depth = 0usize;
    let mut i = within.start;
    while i < within.end {
        let end = i + header.len();
        if depth == 0
            && end < within.end
            && t[i..end].iter().zip(header).all(|(a, b)| a == b)
            && t[end] == "{"
        {
            let close = closing(t, end);
            bodies.push(end + 1..close);
            i = close + 1;
            continue;
        }
        match t[i].as_str() {
            "{" => depth += 1,
            "}" => depth = depth.saturating_sub(1),
            _ => {}
        }
        i += 1;
    }
    bodies
}

// Match statements at brace depth zero so a declaration or call inside a
// nested item does not stand in for the reviewed one.
fn direct_statements(
    t: &[String],
    within: std::ops::Range<usize>,
    statement: &str,
) -> Vec<std::ops::Range<usize>> {
    matching_direct_statements(t, within, &tokens(statement))
}

fn matching_direct_statements(
    t: &[String],
    within: std::ops::Range<usize>,
    statement: &[String],
) -> Vec<std::ops::Range<usize>> {
    let mut sites = Vec::new();
    let mut i = within.start;
    while i < within.end {
        if t[i..within.end].starts_with(statement) {
            sites.push(i..i + statement.len());
        }
        i = if t[i] == "{" {
            closing(t, i) + 1
        } else {
            i + 1
        };
    }
    sites
}

// start/tests.rs is a separate source file. Its test boundary is the
// out-of-line declaration in start.rs, not the fixture's Linux cfg.
fn reconciliation_fixture_scope(
    t: &[String],
    start: Option<&[String]>,
) -> Vec<std::ops::Range<usize>> {
    let Some(start) = start else {
        return Vec::new();
    };
    if direct_statements(start, 0..start.len(), "#[cfg(test)] mod tests;").len() != 1 {
        return Vec::new();
    }

    let [module] = &direct_bodies(t, 0..t.len(), &["mod", "reconciliation"])[..] else {
        return Vec::new();
    };
    let [fixture] = &direct_bodies(t, module.clone(), &["impl", "FixtureChild"])[..] else {
        return Vec::new();
    };
    let spawn = [
        "fn", "spawn", "(", "name", ":", "&", "str", ",", "limit", ":", "Duration", ")", "-", ">",
        "Self",
    ];
    let [body] = &direct_bodies(t, fixture.clone(), &spawn)[..] else {
        return Vec::new();
    };
    direct_statements(
        t,
        body.clone(),
        "Command::new(std::env::current_exe().unwrap());",
    )
}

// The mixed-build file `container.rs` may hold one construction, and only inside
// `restart_authority::tests::FileFixture::document`: a `#[cfg(test)]` module
// whose attribute sits directly on its header, one `impl FileFixture` and that
// one function. The count alone would accept the same single construction
// moved to production code, so the site must lie inside this body. A construction
// elsewhere in the file, or in the module once its cfg(test) is removed, lies outside.
fn reviewed_fixture_scope(
    relative: &str,
    t: &[String],
    start: Option<&[String]>,
) -> Option<Vec<std::ops::Range<usize>>> {
    if relative == RECONCILIATION {
        return Some(reconciliation_fixture_scope(t, start));
    }
    if relative == R37_USAGE {
        let new = [
            "fn", "new", "(", "bin", ":", "&", "Path", ")", "-", ">", "Self",
        ];
        let scope = direct_bodies(t, 0..t.len(), &["impl", "LateUsageWriter"])
            .into_iter()
            .flat_map(|body| direct_bodies(t, body, &new))
            .flat_map(|body| {
                direct_statements(t, body, r#"std::process::Command::new("/usr/bin/mkfifo")"#)
            })
            .collect();
        return Some(scope);
    }
    if relative != CONTAINER {
        return None;
    }
    let module = ["pub", "(", "crate", ")", "mod", "restart_authority"];
    let tests = ["#", "[", "cfg", "(", "test", ")", "]", "mod", "tests"];
    let document = [
        "fn", "document", "(", "&", "self", ")", "-", ">", "(", "String", ",", "u64", ")",
    ];
    let mut scope = Vec::new();
    for module in direct_bodies(t, 0..t.len(), &module) {
        for tests in direct_bodies(t, module, &tests) {
            for fixture in direct_bodies(t, tests, &["impl", "FileFixture"]) {
                scope.extend(direct_bodies(t, fixture, &document));
            }
        }
    }
    Some(scope)
}

// The R37 cancel before the acknowledgement builds no `Command`: its shell
// child starts through the native held manager via run_with_attempts and
// run_requesting. Keep the literal arguments as opaque tokens for this check.
fn assert_held_before_acknowledgement(source: &str) {
    let t = scan_tokens(source, true);
    let body = |within, header: &str| {
        let header_tokens = tokens(header);
        let header_tokens: Vec<_> = header_tokens.iter().map(String::as_str).collect();
        let bodies = direct_bodies(&t, within, &header_tokens);
        let [body] = bodies.as_slice() else {
            panic!("{R37_USAGE}: expected one direct body for {header}");
        };
        body.clone()
    };
    let file = 0..t.len();
    let test = body(
        file.clone(),
        "#[tokio::test] async fn a_cancel_before_the_acknowledgement_numbers_no_later_line()",
    );
    let backend = body(test.clone(), "for kind in BACKENDS");
    let wrapper = body(
        file.clone(),
        "async fn run_with_attempts(kind: &str, adapter: &str, command: &str, body: &str, \
         max_attempts: u32, interrupt: Interrupt,) -> Seen",
    );
    let launch = body(
        file,
        "async fn run_requesting(requested: Option<&'static str>, kind: &str, adapter: &str, \
         command: &str, body: &str, max_attempts: u32, interrupt: Interrupt,) -> Seen",
    );

    for (scope, direct, callee, statement) in [
        (
            test,
            backend,
            "run_with_attempts",
            r#"let Seen { settled, replayed, reopened, .. } =
                run_with_attempts(kind, "pi", "pi", &body, 1, Interrupt::CancelEarly).await;"#,
        ),
        (
            wrapper.clone(),
            wrapper,
            "run_requesting",
            "run_requesting(Some(REQUESTED), kind, adapter, command, body, max_attempts, interrupt,).await",
        ),
        (
            launch.clone(),
            launch,
            "real",
            "let (manager, work, seal) = real(root.path());",
        ),
    ] {
        assert_eq!(
            t[scope].iter().filter(|token| *token == callee).count(),
            1,
            "{R37_USAGE}: expected one reference to {callee} in its caller"
        );
        let statement_tokens = scan_tokens(statement, true);
        assert_eq!(
            matching_direct_statements(&t, direct, &statement_tokens).len(),
            1,
            "{R37_USAGE}: expected one direct launch-path statement: {statement}"
        );
    }
}

// The left-run cases build no `Command`: each shell child, and the synthetic npm
// of a criterion case, starts through the native held manager in `left_after`,
// which then observes the child by its PID. BORROWED reads only `#[test] fn`,
// so each row is a function of the file, the helper through which it reaches
// that launch and its number of calls.
const LEFT_RUNS: &str =
    "orch-engine/src/orchestrator/lifecycle_v2/coordinator/expiry/tests/retention.rs";
const HELD_LEFT_RUNS: &[(&str, &str, usize)] = &[
    ("left_by_worker", "left_after", 1),
    ("through_expiry", "left_by_worker", 1),
    (
        "e1_an_unresolved_agent_reap_keeps_its_line_through_expiry",
        "through_expiry",
        1,
    ),
    (
        "e2_an_unresolved_criterion_reap_keeps_its_line_through_expiry",
        "through_expiry",
        1,
    ),
    ("e3_r37_after_the_join_stores_the_line", "left_by_worker", 1),
    (
        "e4_the_newest_lines_are_stored_and_one_gap_names_the_rest",
        "left_by_worker",
        1,
    ),
    (
        "e10_lines_after_a_failed_cancel_are_all_named",
        "left_after",
        1,
    ),
    (
        "an_abandoned_cancel_retires_the_left_run_before_its_holds_drop",
        "left_by_worker",
        1,
    ),
    (
        "a_cancel_passes_over_the_stale_entry_of_an_earlier_run",
        "left_by_worker",
        1,
    ),
    (
        "a_join_held_across_the_release_leaves_no_entry_on_sqlite",
        "left_after",
        1,
    ),
    (
        "a_join_held_across_the_release_leaves_no_entry_on_native_files",
        "left_after",
        1,
    ),
    (
        "a_cancel_whose_reply_is_lost_retires_the_left_run",
        "left_after",
        1,
    ),
    (
        "a_cancel_keeps_the_left_run_while_its_lease_may_stand",
        "left_after",
        2,
    ),
    (
        "a_cancel_keeps_the_left_run_while_its_lease_may_stand",
        "left_by_worker",
        1,
    ),
    (
        "a_lost_reply_over_a_replaced_lease_retires_only_the_old_run",
        "left_after",
        1,
    ),
    (
        "an_abandoned_cancel_of_an_unleased_task_retires_its_stale_run",
        "left_by_worker",
        1,
    ),
];

// Every route to the left runs' launch and PID observation is named above.
fn assert_held_left_runs(crates: &Path) {
    let t = tokens(&std::fs::read_to_string(crates.join(LEFT_RUNS)).unwrap());
    let count = |t: &[String], site: &str| {
        let site = tokens(site);
        t.windows(site.len()).filter(|w| *w == site).count()
    };
    let body = |name: &str| {
        let header = tokens(&format!("fn {name}("));
        let at: Vec<_> = (0..t.len())
            .filter(|&i| t[i..].starts_with(&header))
            .collect();
        let [at] = at[..] else {
            panic!("{LEFT_RUNS}: {name} is not one function there");
        };
        let open = at + t[at..].iter().position(|s| s == "{").unwrap();
        &t[open + 1..closing(&t, open)]
    };
    for helper in ["left_after", "left_by_worker", "through_expiry"] {
        let call = format!("{helper}(");
        let mut named = BTreeMap::new();
        for (function, _, calls) in HELD_LEFT_RUNS.iter().filter(|row| row.1 == helper) {
            assert_eq!(
                count(body(function), &call),
                *calls,
                "{LEFT_RUNS}: calls to {helper} in {function}"
            );
            assert!(
                named.insert(*function, *calls).is_none(),
                "{LEFT_RUNS}: {function} has two rows for {helper}"
            );
        }
        // The one more is the helper's own declaration.
        assert_eq!(
            count(&t, &call),
            named.values().sum::<usize>() + 1,
            "{LEFT_RUNS}: every call to {helper} must be named in HELD_LEFT_RUNS, which names \
             {named:?}"
        );
    }
    for site in [
        "let (manager, _work, seal) = real_returning(root.path(), Some(Duration::from_secs(2)));",
        "runtime.deps.process.observe(pid)",
    ] {
        assert_eq!(
            (count(body("left_after"), site), count(&t, site)),
            (1, 1),
            "{LEFT_RUNS}: the left runs have one launch and one observation: {site}"
        );
    }
    assert_eq!(
        count(&t, "real_returning("),
        1,
        "{LEFT_RUNS}: a second launch"
    );
    assert_eq!(
        count(&t, ".observe("),
        1,
        "{LEFT_RUNS}: a second observation"
    );
}

const JOINED_IMPORT: &str = "orch-cli/tests/import_full_family/consumer.rs";
const JOINED_IMPORT_TEST: &str = concat!(
    "#[tokio::test] async fn ",
    "a_resumed_import_is_read_by_the_joined_owner_with_dispatch_still_off()",
);
const LEGACY_RUNS: &str = "orch-cli/tests/import_full_family/legacy_runs.rs";
const UNFINISHED_AT: &str = concat!(
    "pub(super) fn unfinished_at(",
    "root: &Path, destination: &Path, import: impl FnOnce() -> Value,) -> Value",
);

// Observation paths through the real SQLite assembly. These grant no
// constructor exception and are independent of BORROWERS.
const JOINED_RUNTIME_OBSERVATIONS: &[(&str, &str, &str, usize, usize)] = &[
    (
        "orch-engine/src/container/assembly/joined_dispatch_tests.rs",
        "#[test] fn a_saved_off_survives_a_joined_stop_and_a_new_runtime()",
        "fixture_root(",
        1,
        1,
    ),
    (
        "orch-engine/src/container/assembly/joined_dispatch_tests.rs",
        "#[test] fn a_saved_off_survives_a_joined_stop_and_a_new_runtime()",
        "open(&path, lock(&path)).await",
        3,
        3,
    ),
    (
        "orch-engine/src/container/assembly/joined_dispatch_tests.rs",
        "async fn open(root: &Path, data: Arc<DataDir>) -> NativeRuntime",
        "NativeRuntime::build(",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests.rs",
        "#[test] fn joined_owner_session_refuses_before_read_and_retires_on_disconnect()",
        "exercise_session",
        1,
        2, // Includes the declaration.
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests.rs",
        "#[test] fn joined_owner_session_returns_one_bounded_status_frame()",
        "exercise_bounded_status",
        1,
        2, // Includes the declaration.
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests.rs",
        "fn within<F: Future<Output = ()>>(exercise: impl FnOnce() -> F + Send + 'static)",
        "exercise()",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests.rs",
        "async fn exercise_session()",
        "start(",
        1,
        3, // Includes the declaration and the status exercise's call.
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests.rs",
        "async fn exercise_bounded_status()",
        "start(",
        1,
        3, // Includes the declaration and the session exercise's call.
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests.rs",
        "async fn start(root: &Path, data: &Path, served: &ServedProject) -> NativeRuntime",
        "NativeRuntime::build(",
        1,
        1,
    ),
    // The other seven calls are the file's stop tests.
    (
        "orch-engine/src/container/assembly/stop_tests.rs",
        "#[test] fn seeded_event_reads_survive_a_joined_drain_and_prune_only_the_eligible_run()",
        "open(root.path()).await",
        1,
        12,
    ),
    (
        "orch-engine/src/container/assembly/stop_tests.rs",
        "#[test] fn a_live_joined_owner_exports_its_snapshot_and_leaves_the_seeded_records_unchanged()",
        "open(root.path()).await",
        1,
        12,
    ),
    (
        "orch-engine/src/container/assembly/stop_tests.rs",
        "#[test] fn a_joined_export_refuses_live_check_damage_and_keeps_seeded_evidence()",
        "open(root.path()).await",
        1,
        12,
    ),
    (
        "orch-engine/src/container/assembly/stop_tests.rs",
        "async fn open_runtime(root: &Path, owner: Caller, image: PathBuf, env: EnvSnapshot,) -> NativeRuntime",
        "NativeRuntime::build(",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t19.rs",
        "#[test] fn off_dispatch_warning_is_absent_before_ten_minutes_and_open_at_ten()",
        "within(exercise_ten_minute_boundary)",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t19.rs",
        "async fn exercise_ten_minute_boundary()",
        "stopped_owner(",
        1,
        4,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t19.rs",
        "#[test] fn off_dispatch_warning_resolves_once_the_waiting_task_is_cancelled()",
        "within(exercise_cancelled_work)",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t19.rs",
        "async fn exercise_cancelled_work()",
        "stopped_owner(",
        1,
        4,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t19.rs",
        "#[test] fn unreadable_stored_warning_is_an_error_and_never_an_empty_queue()",
        "within(exercise_unreadable_warning)",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t19.rs",
        "async fn exercise_unreadable_warning()",
        "stopped_owner(",
        1,
        4,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t19.rs",
        "async fn stopped_owner() -> Stopped",
        "start(",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t22/mod.rs",
        "#[test] fn joined_status_reports_scoped_facts_and_preserves_the_seeded_records()",
        "within(exercise_status_facts)",
        1,
        1,
    ),
    (
        "orch-daemon/src/ops/authorization/joined_session_tests/t22/mod.rs",
        "async fn exercise_status_facts()",
        "start(",
        1,
        1,
    ),
    // The resume fixture reaches the importer and Python through shared helpers.
    (
        JOINED_IMPORT,
        JOINED_IMPORT_TEST,
        "NativeRuntime::build(",
        1,
        1,
    ),
    (JOINED_IMPORT, JOINED_IMPORT_TEST, "unfinished(", 1, 1),
    (JOINED_IMPORT, JOINED_IMPORT_TEST, "run(", 2, 2),
    (JOINED_IMPORT, JOINED_IMPORT_TEST, "all_rows(", 4, 4),
    (
        LEGACY_RUNS,
        "pub(super) fn unfinished(root: &Path, args: &[&str]) -> Value",
        "unfinished_at(root, &destination, ||",
        1,
        1,
    ),
    (
        LEGACY_RUNS,
        "pub(super) fn unfinished(root: &Path, args: &[&str]) -> Value",
        "run(root, &arguments, 1)",
        1,
        1,
    ),
    (
        LEGACY_RUNS,
        "pub(super) fn run(root: &Path, args: &[&str], exit: i32) -> Value",
        "Command::new(",
        1,
        2,
    ),
    (LEGACY_RUNS, UNFINISHED_AT, "Command::new(", 1, 2),
    (LEGACY_RUNS, UNFINISHED_AT, "sql(", 2, 2),
    (LEGACY_RUNS, UNFINISHED_AT, "import()", 1, 1),
    (
        "orch-cli/tests/import_full_family/completion.rs",
        "pub(super) fn all_rows(db: &Path) -> Value",
        "Command::new(",
        1,
        10,
    ),
];

fn assert_joined_runtime_observations(crates: &Path) {
    for &(path, header, site, body_count, file_count) in JOINED_RUNTIME_OBSERVATIONS {
        let source = std::fs::read_to_string(crates.join(path)).unwrap();
        let source = tokens(&source);
        let header = tokens(header);
        let header: Vec<_> = header.iter().map(String::as_str).collect();
        let bodies = direct_bodies(&source, 0..source.len(), &header);
        let [body] = bodies.as_slice() else {
            panic!("{path}: expected one observation scope {header:?}");
        };
        let site = tokens(site);
        let count = |scope: &[String]| scope.windows(site.len()).filter(|w| *w == site).count();
        assert_eq!(
            (count(&source[body.clone()]), count(&source)),
            (body_count, file_count),
            "{path}: changed observation site {site:?} in {header:?}"
        );
    }
}

#[test]
fn daemon_linked_process_constructions_are_gated_or_explicitly_excluded() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    assert_joined_runtime_observations(crates);
    // The synthetic shell launch and the mkfifo path are invisible to the tokenizer.
    let coordinator = std::fs::read_to_string(crates.join(LIFECYCLE_COORDINATOR)).unwrap();
    let coordinator = tokens(&coordinator);
    assert_eq!(
        direct_statements(
            &coordinator,
            0..coordinator.len(),
            "#[cfg(test)] pub(super) mod tests;",
        )
        .len(),
        1,
        "the R37 writer must stay under the coordinator's cfg(test) module"
    );
    let tests = std::fs::read_to_string(crates.join(LIFECYCLE_TESTS)).unwrap();
    let tests = tokens(&tests);
    assert_eq!(
        direct_statements(&tests, 0..tests.len(), "mod interrupted_usage;").len(),
        1,
        "the reviewed writer must belong to the test module"
    );
    let usage = std::fs::read_to_string(crates.join(R37_USAGE)).unwrap();
    assert_eq!(
        usage.matches(r#"Command::new("/usr/bin/mkfifo")"#).count(),
        1
    );
    assert_eq!(
        usage
            .lines()
            .filter(|line| line.trim() == ") & exit 0")
            .count(),
        1,
        "the reviewed R37 fixture starts one background writer"
    );
    assert_held_before_acknowledgement(&usage);
    let mut paths = Vec::new();
    for entry in std::fs::read_dir(crates).unwrap() {
        let src = entry.unwrap().path().join("src");
        if src.is_dir() {
            sources(&src, &mut paths);
        }
    }
    paths.sort();
    let parsed: Vec<_> = paths
        .iter()
        .map(|path| {
            (
                path.strip_prefix(crates)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned(),
                tokens(&std::fs::read_to_string(path).unwrap()),
            )
        })
        .collect();
    // Track aliases across files and re-exports, not just at a call site.
    let streams: Vec<_> = parsed.iter().map(|(_, t)| t.as_slice()).collect();
    let names = command_names(&streams);
    let start = parsed
        .iter()
        .find_map(|(relative, tokens)| (relative == START).then_some(tokens.as_slice()));
    let mut excluded = BTreeMap::<String, usize>::new();
    let mut gated = BTreeMap::<String, usize>::new();
    for (relative, t) in &parsed {
        let ranges = gated_sections(t);
        let fixture = reviewed_fixture_scope(relative, t, start);
        for site in constructions(t, &names) {
            if ranges.iter().any(|r| r.contains(&site)) {
                *gated.entry(relative.clone()).or_default() += 1;
                continue;
            }
            // PTY is a separate client process, like its editor and clipboard.
            if relative == "orch-cli/src/web/pty.rs" {
                *excluded.entry(relative.clone()).or_default() += 1;
                continue;
            }
            assert!(
                EXCEPTIONS
                    .iter()
                    .any(|(file, _, _)| *file == relative.as_str()),
                "ungated process Command construction in {relative}, token {site}"
            );
            if let Some(fixture) = &fixture {
                assert!(
                    fixture.iter().any(|r| r.contains(&site)),
                    "process Command construction in {relative}, token {site}, is outside its \
                     reviewed cfg(test) fixture function"
                );
            }
            *excluded.entry(relative.clone()).or_default() += 1;
        }
    }
    for (file, count, reason) in EXCEPTIONS {
        assert_eq!(
            excluded.remove(*file),
            Some(*count),
            "unreviewed process construction count: {file}: {reason}"
        );
    }
    assert_eq!(
        excluded.remove("orch-cli/src/web/pty.rs"),
        Some(1),
        "only the client PTY may use portable_pty::CommandBuilder"
    );
    assert!(excluded.is_empty(), "unreviewed exceptions: {excluded:?}");
    assert_eq!(
        gated,
        BTreeMap::from([
            ("orch-infra/src/process/held.rs".into(), 1),
            ("orch-infra/src/process/manager.rs".into(), 1),
            ("orch-infra/src/models/discovery.rs".into(), 1),
            ("orch-infra/src/storage/remote.rs".into(), 1),
            // cfg(test): the fresh child that probes SQLite's heap-limit refusal.
            ("orch-infra/src/sqlite/import_integrity.rs".into(), 1),
            // cfg(test) fresh-process heap fixture; it waits after the gate ends.
            ("orch-infra/src/sqlite/heap.rs".into(), 1),
        ])
    );
}

#[test]
fn a_test_that_borrows_a_counted_constructor_is_named() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    // The integration test runs the offline CLI and uses the SQLite trigger
    // helper to stop each import. Pin the call sites through the shared helpers.
    let (file, test) = OFFLINE_RECOVERY;
    let recovery = tokens(&std::fs::read_to_string(crates.join(file)).unwrap());
    for (header, sites) in [
        (
            format!("#[test] fn {test}()"),
            &[
                ("unfinished(", 1),
                ("stopped_at(", 1),
                ("run(", 2),
                ("command_at_home(", 2),
                (".output(", 2),
            ][..],
        ),
        (
            "fn unfinished".into(),
            &[("unfinished_at(", 1), ("run(", 1)],
        ),
        ("fn unfinished_at".into(), &[("stopped_at(", 1)]),
        ("fn run".into(), &[("run_at_home(", 1)]),
        (
            "fn run_at_home".into(),
            &[("command_at_home(", 1), (".output(", 1)],
        ),
        (
            "fn command_at_home".into(),
            &[("Command::new(env!())", 1), (".env_clear()", 1)],
        ),
        (
            "fn stopped_at".into(),
            &[
                ("Command::new(\"/usr/bin/python3\").env_clear()", 1),
                (".arg(&database).arg(statement).output()", 1),
                ("sql(", 2),
                ("import()", 1),
            ],
        ),
    ] {
        let signature = tokens(&header);
        let start = recovery
            .windows(signature.len())
            .position(|w| w == signature)
            .unwrap_or_else(|| panic!("{file}: missing {header:?}"));
        let open = start + recovery[start..].iter().position(|t| t == "{").unwrap();
        let body = &recovery[open + 1..closing(&recovery, open)];
        for (site, count) in sites {
            let needle = tokens(site);
            assert_eq!(
                body.windows(needle.len()).filter(|w| *w == needle).count(),
                *count,
                "{file}: changed recovery launch path at {header:?}: {site}"
            );
        }
    }
    // R39 borrows the native process gate for both Git and the offline CLI.
    // The observer owns the child's exit and confines the environment.
    let imported_r39 = tokens(&std::fs::read_to_string(crates.join(
        "orch-engine/src/orchestrator/lifecycle_v2/coordinator/tests/cascade_events/replay/imported.rs",
    )).unwrap());
    assert_eq!(
        imported_r39
            .windows(6)
            .filter(|window| *window == ["gated_processes", "(", ")", ".", "spawn", "("])
            .count(),
        1,
        "the imported R39 fixture has one gated CLI and Git launch site"
    );
    assert_held_left_runs(crates);
    let pause_cases = std::fs::read_to_string(
        crates.join("orch-engine/src/orchestrator/lifecycle_v2/pause/retention.rs"),
    )
    .unwrap();
    assert_eq!(pause_cases.matches("real(root.path())").count(), 1);
    assert_eq!(pause_cases.matches(".dispatch(Dispatch {").count(), 1);
    let pause_launches = [
        ("p1_pause_settles_selected_controls_before_release", 2),
        (
            "p2_refused_second_settlement_preserves_both_leases_and_intake",
            2,
        ),
        ("p3_pause_reselects_before_writing_anything", 2),
        ("p7_abandoned_pause_retires_left_entries_before_shutdown", 1),
        (
            "p10_assembled_pause_holds_the_claim_gate_across_a_finish",
            1,
        ),
    ];
    for (test, count) in pause_launches {
        let header = format!("#[tokio::test]\nasync fn {test}() {{");
        let body = pause_cases
            .split_once(&header)
            .unwrap()
            .1
            .split("\n}")
            .next()
            .unwrap();
        assert_eq!(body.matches("fixture.start(").count(), count, "{test}");
    }
    assert_eq!(pause_cases.matches("fixture.start(").count(), 8);
    assert_eq!(pause_cases.matches(".launch(").count(), 2);
    assert_eq!(pause_cases.matches("self.launch(task).await").count(), 1);
    let gate_case = pause_cases
        .split_once("async fn p10_assembled_pause_holds_the_claim_gate_across_a_finish() {")
        .unwrap()
        .1
        .split("\n}")
        .next()
        .unwrap();
    assert_eq!(gate_case.matches("fixture.launch(OTHER)").count(), 1);
    // The exit 1 and signalled outcome cases share one native held launch, in
    // `run_requesting` via `run_with_attempts`. Its fixture seals PATH and HOME.
    let usage = std::fs::read_to_string(crates.join(R37_USAGE)).unwrap();
    for (test, body) in HELD_OUTCOMES {
        let case = format!("#[tokio::test]\nasync fn {test}() {{\n    {body}\n}}\n");
        assert_eq!(usage.matches(&case).count(), 1, "{test} is not that case");
    }
    let usage = tokens(&usage);
    for site in [
        "run_with_attempts(backend, &case.adapter, command, &body,",
        "let (manager, work, seal) = real(root.path());",
    ] {
        let site = tokens(site);
        assert_eq!(
            usage.windows(site.len()).filter(|w| *w == site).count(),
            1,
            "the held outcome cases have one launch path: {site:?}"
        );
    }
    for (file, test, _, _) in BORROWED {
        assert!(
            BORROWERS.iter().any(|(borrower, _, _)| borrower == file),
            "{file}: {test} has a row but the file is not in BORROWERS"
        );
    }
    for (file, helper, module) in BORROWERS {
        let t = tokens(&std::fs::read_to_string(crates.join(file)).unwrap());
        let scope = if module.is_empty() {
            0..t.len()
        } else {
            let [body] = &direct_bodies(&t, 0..t.len(), module)[..] else {
                panic!("{file}: no single cfg(test) tests module");
            };
            body.clone()
        };
        let count = |t: &[String]| match helper.strip_prefix('.') {
            Some(method) => t
                .windows(3)
                .filter(|w| w[0] == "." && w[1] == method && w[2] == "(")
                .count(),
            None => t.iter().filter(|s| s.as_str() == *helper).count(),
        };
        let mut named = BTreeMap::new();
        for (_, test, calls, reason) in BORROWED.iter().filter(|row| row.0 == *file) {
            let header = ["#", "[", "test", "]", "fn", test, "(", ")"];
            let [body] = &direct_bodies(&t, scope.clone(), &header)[..] else {
                panic!("{file}: {test} is not a test there: {reason}");
            };
            assert_eq!(
                count(&t[body.clone()]),
                *calls,
                "{file}: calls to {helper} in {test}: {reason}"
            );
            assert!(
                named.insert(*test, *calls).is_none(),
                "{file}: {test} has two rows"
            );
        }
        assert_eq!(
            count(&t),
            named.values().sum::<usize>(),
            "{file}: every call to {helper} must be named in BORROWED, which names {named:?}"
        );
    }
}

#[test]
fn guard_sees_aliases_and_ignores_literals_and_comments() {
    let declaration = tokens("pub use std::process::Command as First;");
    let alias = tokens("use crate::First as Second; type Child = Second;");
    let call = tokens("let make = Child::new; Second::new(p);");
    let names = command_names(&[&call, &alias, &declaration]);
    assert_eq!(
        constructions(&call, &names).len(),
        2,
        "cross-file aliases and constructor references must not escape the guard"
    );
    let t = tokens(
        "use std::process::Command as Child; Child::new(p); // Command::new(x)\nlet s = r#\"Command::new(x) }\"#;",
    );
    assert_eq!(constructions(&t, &command_names(&[&t])).len(), 1);
}

// Synthetic container.rs: `restart_authority`, its `#[cfg(test)] mod tests`,
// `impl FileFixture` and `fn document` around the given pieces.
fn container_source(tests_cfg: &str, document: &str, sibling: &str, outside: &str) -> String {
    format!(
        "{outside} pub(crate) mod restart_authority {{ {sibling} {tests_cfg} mod tests {{ \
         struct FileFixture; impl FileFixture {{ fn other(&self) {{ }} \
         fn document(&self) -> (String, u64) {{ {document} }} }} }} }}"
    )
}

// Whether each construction in `source` lies inside the reviewed fixture function.
fn container_sites_in_scope(source: &str) -> Vec<bool> {
    let t = tokens(source);
    let names = command_names(&[&t]);
    let scope = reviewed_fixture_scope(CONTAINER, &t, None).unwrap();
    constructions(&t, &names)
        .into_iter()
        .map(|site| scope.iter().any(|r| r.contains(&site)))
        .collect()
}

#[test]
fn container_exception_is_bound_to_the_reviewed_fixture_function() {
    const CALL: &str = "let _ = std::process::Command::new(p);";
    const CFG: &str = "#[cfg(test)]";
    fn case(tests_cfg: &str, document: &str, sibling: &str, outside: &str) -> Vec<bool> {
        container_sites_in_scope(&container_source(tests_cfg, document, sibling, outside))
    }
    assert_eq!(case(CFG, CALL, "", ""), [true], "the reviewed site passes");
    // Each of these keeps the single construction, so the file count alone passes.
    assert_eq!(
        case(CFG, "", "", &format!("fn production() {{ {CALL} }}")),
        [false],
        "moved to file level"
    );
    assert_eq!(
        case(CFG, "", &format!("fn production() {{ {CALL} }}"), ""),
        [false],
        "moved into restart_authority outside the test module"
    );
    assert_eq!(
        case(CFG, &format!("fn nested() {{ {CALL} }}"), "", ""),
        [true],
        "a nested item inside the reviewed body stays inside it"
    );
    assert_eq!(
        case("", CALL, "", ""),
        [false],
        "the fixture module lost its cfg(test)"
    );
    assert_eq!(
        case("#[cfg(not(test))]", CALL, "", ""),
        [false],
        "the fixture module is not cfg(test)"
    );
    // A second construction is counted by EXCEPTIONS, and is itself outside the body.
    assert_eq!(
        case(CFG, CALL, &format!("fn production() {{ {CALL} }}"), ""),
        [false, true],
        "an extra construction beside the reviewed one"
    );
    let sibling_fn = container_source(CFG, "", "", "").replace(
        "fn other(&self) { }",
        &format!("fn other(&self) {{ {CALL} }}"),
    );
    assert_eq!(
        container_sites_in_scope(&sibling_fn),
        [false],
        "moved to another function of the fixture impl"
    );
    let renamed = container_source(CFG, CALL, "", "").replace("restart_authority", "unreviewed");
    assert_eq!(
        container_sites_in_scope(&renamed),
        [false],
        "the same fixture chain under another module"
    );
    let deeper = "fn run() { #[cfg(test)] mod tests { struct FileFixture; \
                  impl FileFixture { fn document(&self) -> (String, u64) { \
                  let _ = std::process::Command::new(p); } } } }";
    let nested = container_source(CFG, "", deeper, "");
    assert_eq!(
        container_sites_in_scope(&nested),
        [false],
        "a look-alike module nested inside a function is not the reviewed one"
    );
    assert_eq!(
        reviewed_fixture_scope("orch-engine/src/lib.rs", &tokens("fn f() {}"), None),
        None,
        "no other file gains a location binding"
    );
}
