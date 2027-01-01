//! D5-1 / D5-7 — the old/new compatibility matrix, driven through the real
//! `orch` binaries against disposable stores.
//!
//! Columns: parse/list, dispatch, unrelated update, repair, downgrade (plus
//! diagnostics). Rows: Claude, Codex, OpenCode recognised, OpenCode
//! delegated/unknown, Antigravity, Pi, Grok, Cursor, Shell. Effort states:
//! unset, each legacy spelling, each new spelling.
//!
//! The *new* reader is this workspace's `orch`. The *old* reader is the
//! `d8c2319` binary named by `ORCH_T1_OLD_BIN` (built by
//! `fixtures/token-eco/matrix/run-matrix.sh`); without it the old-reader
//! cells print `SKIPPED` and the harness script, which sets
//! `ORCH_T1_REQUIRE_OLD=1`, is what makes their absence a failure.
//!
//! The expectations below are written from design-v3 D5 / §4 (vectors D5-1,
//! D5-2, D5-7), not derived from the implementation's own tables.

mod e747_import;
mod token_eco_support;

use orch_domain::Agent;
use orch_proto::{bounded::Id, ops::args::TaskGetArgs};
use serde_json::json;
use token_eco_support::{Out, Reader, Sandbox, cli_of, new_reader, old_reader};

struct Row {
    key: &'static str,
    adapter: &'static str,
    model: Option<&'static str>,
}

const ROWS: [Row; 9] = [
    Row {
        key: "claude",
        adapter: "claude",
        model: Some("claude-sonnet-5-5"),
    },
    Row {
        key: "codex",
        adapter: "codex",
        model: Some("gpt-6.1-sol"),
    },
    Row {
        key: "opencode-recognized",
        adapter: "opencode",
        model: Some("openrouter/anthropic/claude-opus-5.5"),
    },
    Row {
        key: "opencode-delegated",
        adapter: "opencode",
        model: None,
    },
    Row {
        key: "antigravity",
        adapter: "antigravity",
        model: Some("gemini-4-argon"),
    },
    Row {
        key: "pi",
        adapter: "pi",
        model: Some("openai-codex/gpt-6.1-sol"),
    },
    Row {
        key: "grok",
        adapter: "grok",
        model: Some("grok-build"),
    },
    Row {
        key: "cursor",
        adapter: "cursor",
        model: Some("auto"),
    },
    Row {
        key: "shell",
        adapter: "shell",
        model: None,
    },
];

const LEGACY: [&str; 3] = ["low", "medium", "high"];
const NEW_ONLY: [&str; 6] = ["none", "off", "minimal", "xhigh", "max", "ultra"];

fn efforts() -> Vec<Option<&'static str>> {
    let mut all = vec![None];
    all.extend(LEGACY.iter().map(|e| Some(*e)));
    all.extend(NEW_ONLY.iter().map(|e| Some(*e)));
    all
}

fn is_legacy(effort: &str) -> bool {
    LEGACY.contains(&effort)
}

/// D5 table, written out: is `effort` an authorable request for this row?
fn authoring_ok(row: &Row, effort: &str) -> bool {
    let allowed: &[&str] = match row.key {
        "claude" | "opencode-recognized" => &["low", "medium", "high", "xhigh", "max"],
        "codex" => &["low", "medium", "high", "xhigh", "max", "ultra"],
        "antigravity" | "grok" => &["low", "medium", "high"],
        "pi" => &["off", "minimal", "low", "medium", "high", "xhigh", "max"],
        // OpenCode with no model, Cursor and Shell expose no generic effort.
        _ => &[],
    };
    allowed.contains(&effort)
}

/// Legacy spellings the old binary forwarded on these adapters and the new
/// binary still forwards byte-for-byte (lead ruling 1).
fn legacy_passthrough(row: &Row) -> bool {
    matches!(row.key, "claude" | "pi" | "grok")
}

fn cell(row: &Row, effort: Option<&str>) -> String {
    format!("{}/{}", row.key, effort.unwrap_or("unset"))
}

fn seeded(reader: &Reader, row: &Row, effort: Option<&str>) -> (Sandbox, String) {
    seeded_in(Sandbox::new_owned(reader), reader, row, effort)
}

fn seeded_in(sb: Sandbox, reader: &Reader, row: &Row, effort: Option<&str>) -> (Sandbox, String) {
    let id = sb.seed_agent(reader, "Subject", row.adapter, row.model, effort);
    (sb, id)
}

/// The agent of every imported cell.
const SUBJECT: &str = "agt_subject";

/// What `init` wrote that a case depends on, with the back-off `new_owned` set.
const LEGACY_CONFIG: &str = "project:\n  name: proj\nscheduling:\n  retry_base_delay_ms: 1\n";

/// An owned sandbox whose project is imported from 1.0 files holding `agents`.
/// The authoring checks of 1.1 refuse most of these cells, so no operation can
/// seed them.
fn imported(agents: &[Agent]) -> Sandbox {
    let new = new_reader();
    // Not `init`: the destination database has to be the import's own.
    let mut sb = Sandbox::new_with_init_args(&new, &["--version"]);
    let legacy = sb.root();
    e747_import::write_config(&legacy, LEGACY_CONFIG);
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
    e747_import::assert_import_complete(
        out.ok(),
        out.stdout.as_bytes(),
        e747_import::Completion::Preapproved,
        &out.all(),
    );
    sb.start_daemon("2.1.2");
    sb
}

/// The typed row of one imported cell, checked before the case acts.
fn imported_row(
    sb: &Sandbox,
    id: &str,
    name: &str,
    row: &Row,
    effort: Option<&str>,
) -> serde_json::Value {
    let stored = sb.agent_snapshot(id);
    let c = cell(row, effort);
    assert_eq!(stored["name"], name, "{c}");
    assert_eq!(stored["adapter"], row.adapter, "{c}");
    assert_eq!(stored["config"]["model"], json!(row.model), "{c}");
    assert_eq!(stored["config"]["effort"], json!(effort), "{c}");
    assert_eq!(stored["config"]["approval_policy"], "auto", "{c}");
    assert_eq!(stored["config"]["workspace_mode"], "shared", "{c}");
    stored
}

/// One imported cell and its typed row.
fn seeded_imported(row: &Row, effort: Option<&str>) -> (Sandbox, String, serde_json::Value) {
    let agent = e747_import::legacy_agent(SUBJECT, "Subject", row.adapter, row.model, effort);
    let sb = imported(&[agent]);
    let stored = imported_row(&sb, SUBJECT, "Subject", row, effort);
    (sb, SUBJECT.to_owned(), stored)
}

/// One cell of a row's project: its effort, its own agent and that agent's
/// typed row as imported.
struct Cell {
    effort: Option<&'static str>,
    id: String,
    imported: serde_json::Value,
}

/// One imported project holding an agent of `row` for each of `efforts`. A
/// project per row rather than per cell: an import and a daemon for each of
/// some ninety cells does not fit a test's time, and a cell still has an agent
/// and a row of its own.
fn seeded_row(row: &Row, efforts: &[Option<&'static str>]) -> (Sandbox, Vec<Cell>) {
    let named: Vec<(Option<&'static str>, String, String)> = efforts
        .iter()
        .map(|effort| {
            let key = effort.unwrap_or("unset");
            (
                *effort,
                format!("{SUBJECT}_{key}"),
                format!("Subject-{key}"),
            )
        })
        .collect();
    let agents: Vec<Agent> = named
        .iter()
        .map(|(effort, id, name)| {
            e747_import::legacy_agent(id, name, row.adapter, row.model, *effort)
        })
        .collect();
    let sb = imported(&agents);
    let cells = named
        .into_iter()
        .map(|(effort, id, name)| Cell {
            imported: imported_row(&sb, &id, &name, row, effort),
            effort,
            id,
        })
        .collect();
    (sb, cells)
}

/// Run every row's cells at once, each row on its own project. `cells` returns
/// how many cells it checked and what failed; both come back summed, the
/// failures in table order.
fn per_row(cells: impl Fn(&Row) -> (usize, Vec<String>) + Sync) -> (usize, Vec<String>) {
    std::thread::scope(|scope| {
        let cells = &cells;
        let mut running = Vec::new();
        for row in &ROWS {
            running.push(scope.spawn(move || cells(row)));
        }
        running
            .into_iter()
            .map(|row| {
                row.join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
            })
            .fold((0, Vec::new()), |(total, mut failures), (count, more)| {
                failures.extend(more);
                (total + count, failures)
            })
    })
}

fn revision(row: &serde_json::Value) -> u64 {
    row["revision"].as_u64().expect("agent revision")
}

fn agent_json(out: &Out, id: &str) -> Option<serde_json::Value> {
    let value: serde_json::Value = serde_json::from_str(&out.stdout).ok()?;
    match value {
        serde_json::Value::Array(items) => items.into_iter().find(|a| a["id"] == id),
        other => Some(other),
    }
}

fn finish(column: &str, reader: &str, total: usize, failures: Vec<String>) {
    if failures.is_empty() {
        println!("MATRIX column={column} reader={reader} cells={total} pass={total} fail=0");
    } else {
        println!(
            "MATRIX column={column} reader={reader} cells={total} diagnostics={}",
            failures.len()
        );
    }
    assert!(
        failures.is_empty(),
        "{} diagnostics across {total} {column}/{reader} cells:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

// ── parse / list ───────────────────────────────────────────────────────────

/// Every stored spelling parses and lists in the new reader, for every
/// adapter, whether or not the combination is valid; reading never writes.
#[test]
fn new_reader_lists_every_spelling_on_every_adapter_without_rewriting_bytes() {
    let new = new_reader();
    let (total, failures) = per_row(|row| {
        let mut failures = Vec::new();
        let (sb, cells) = seeded_row(row, &efforts());
        for Cell {
            effort,
            id,
            imported,
        } in &cells
        {
            let effort = *effort;
            let before = sb.agent_bytes();
            let list = sb.run(&new, &["--json", "agent", "list"], None);
            let status = sb.run(&new, &["--json", "agent", "status", id], None);
            let c = cell(row, effort);
            let listed = agent_json(&list, id);
            let shown = agent_json(&status, id);
            let stored = |v: &Option<serde_json::Value>| {
                v.as_ref()
                    .and_then(|a| a["config"]["effort"].as_str().map(str::to_owned))
            };
            if !list.ok() || !status.ok() {
                failures.push(format!(
                    "{c}: list/status exit {}/{}: {}",
                    list.code, status.code, list.stderr
                ));
            } else if stored(&listed).as_deref() != effort || stored(&shown).as_deref() != effort {
                failures.push(format!(
                    "{c}: effort not round-tripped: list={:?} status={:?}",
                    stored(&listed),
                    stored(&shown)
                ));
            } else if sb.agent_bytes() != before {
                failures.push(format!("{c}: reading rewrote agent bytes"));
            } else if sb.agent_snapshot(id) != *imported {
                failures.push(format!("{c}: reading changed the stored row"));
            }
        }
        (cells.len(), failures)
    });
    finish("parse-list", "new", total, failures);
}

/// Legacy scalars and unset effort parse in the old reader; the new
/// spellings are refused loudly (exit 1, the file named), never skipped.
#[test]
fn old_reader_lists_legacy_values_and_refuses_new_spellings_loudly() {
    let Some(old) = old_reader() else { return };
    let new = new_reader();
    let mut failures = Vec::new();
    let mut total = 0;
    for row in &ROWS {
        for effort in efforts() {
            total += 1;
            let (sb, id) = seeded(&new, row, effort);
            let before = sb.agent_bytes();
            let out = sb.run(&old, &["--json", "agent", "list"], None);
            let c = cell(row, effort);
            let new_spelling = effort.is_some_and(|e| !is_legacy(e));
            if new_spelling {
                if out.ok() || !out.stderr.contains(&format!("{id}.yml")) || !out.stdout.is_empty()
                {
                    failures.push(format!(
                        "{c}: old reader did not fail loudly: code={} stdout={:?} stderr={:?}",
                        out.code, out.stdout, out.stderr
                    ));
                }
            } else if !out.ok() || agent_json(&out, &id).is_none() {
                failures.push(format!(
                    "{c}: old reader could not list a legacy/unset store: code={} {}",
                    out.code, out.stderr
                ));
            }
            if sb.agent_bytes() != before {
                failures.push(format!("{c}: old reader rewrote agent bytes"));
            }
        }
    }
    finish("parse-list", "old", total, failures);
}

// ── unrelated update ───────────────────────────────────────────────────────

fn byte_preserved_rejection(
    sb: &Sandbox,
    before: &[(String, Vec<u8>)],
    out: &Out,
    id: &str,
    effort: &str,
    c: &str,
    failures: &mut Vec<String>,
) {
    if out.ok() {
        failures.push(format!(
            "{c}: unrelated update accepted an incompatible stored combination"
        ));
        return;
    }
    let text = out.all();
    for needle in [id, effort, "--effort default"] {
        if !text.contains(needle) {
            failures.push(format!("{c}: rejection lacks `{needle}`: {text}"));
        }
    }
    if sb.agent_bytes() != before {
        failures.push(format!(
            "{c}: rejected update changed definition/index bytes"
        ));
    }
}

/// An unrelated edit (the role) of a valid combination succeeds; of an
/// incompatible stored one it fails, naming agent, value and the remedy, and
/// leaves definition and index bytes untouched. Unset effort always edits.
#[test]
fn new_reader_unrelated_update_accepts_valid_and_rejects_incompatible_with_bytes_preserved() {
    let new = new_reader();
    let (total, failures) = per_row(|row| {
        let mut failures = Vec::new();
        let (sb, cells) = seeded_row(row, &efforts());
        for Cell {
            effort,
            id,
            imported,
        } in &cells
        {
            let effort = *effort;
            let before = sb.agent_bytes();
            let out = sb.run(
                &new,
                &["agent", "patch", id, "-f", "-"],
                Some(r#"{"role":"Unrelated edit."}"#),
            );
            let c = cell(row, effort);
            let stored = sb.agent_snapshot(id);
            let accepted = effort.is_none_or(|e| authoring_ok(row, e));
            // The row, not the 1.0 files, is what an edit writes: an accepted
            // one moves the role and revision only, a refused one nothing.
            if accepted
                && (stored["role"] != "Unrelated edit."
                    || stored["config"]["effort"] != imported["config"]["effort"]
                    || stored["config"]["model"] != imported["config"]["model"]
                    || revision(&stored) <= revision(imported))
            {
                failures.push(format!("{c}: stored row after the edit: {stored}"));
            } else if !accepted && stored != *imported {
                failures.push(format!("{c}: a refused edit changed the stored row"));
            }
            match effort {
                None => {
                    if !out.ok() {
                        failures.push(format!("{c}: unset effort edit failed: {}", out.all()));
                    }
                }
                // Shell has no generic effort: a stored value, legacy or new,
                // is an incompatible combination like Cursor's (D5-7, lead
                // ruling 13), so it takes the rejection arm below.
                Some(e) if authoring_ok(row, e) => {
                    if !out.ok() {
                        failures.push(format!("{c}: valid combination edit failed: {}", out.all()));
                    } else if !String::from_utf8_lossy(
                        &sb.agent_bytes()
                            .iter()
                            .find(|(n, _)| n == &format!("{id}.yml"))
                            .expect("the cell's 1.0 definition")
                            .1,
                    )
                    .contains(&format!("effort: {e}"))
                    {
                        failures.push(format!("{c}: edit lost or rewrote the stored effort"));
                    }
                }
                Some(e) => byte_preserved_rejection(&sb, &before, &out, id, e, &c, &mut failures),
            }
        }
        (cells.len(), failures)
    });
    finish("unrelated-update", "new", total, failures);
}

/// The same holds for full-definition replacement (`update -f`): the original
/// file semantics, now with final-candidate validation.
#[test]
fn new_reader_full_replacement_of_an_incompatible_legacy_agent_is_rejected_and_preserves_bytes() {
    let new = new_reader();
    let mut failures = Vec::new();
    let mut total = 0;
    for row in &ROWS {
        for effort in LEGACY {
            if authoring_ok(row, effort) || row.key == "shell" {
                continue;
            }
            total += 1;
            let (sb, id, imported_row) = seeded_imported(row, Some(effort));
            let before = sb.agent_bytes();
            let doc = format!(
                r#"{{"name":"Subject","adapter":"{}","role":"Replaced.","config":{{{}"effort":"{effort}"}}}}"#,
                row.adapter,
                row.model
                    .map(|m| format!(r#""model":"{m}","#))
                    .unwrap_or_default()
            );
            let out = sb.run(&new, &["agent", "update", &id, "-f", "-"], Some(&doc));
            byte_preserved_rejection(
                &sb,
                &before,
                &out,
                &id,
                effort,
                &cell(row, Some(effort)),
                &mut failures,
            );
            if sb.agent_snapshot(&id) != imported_row {
                failures.push(format!(
                    "{}: a refused replacement changed the stored row",
                    cell(row, Some(effort))
                ));
            }
        }
    }
    finish("unrelated-update-full-replace", "new", total, failures);
}

/// The old reader edits legacy stores freely (it never validated the
/// combination) — the behaviour the new reader's strictness is measured against.
#[test]
fn old_reader_unrelated_update_of_legacy_stores_succeeds_for_every_combination() {
    let Some(old) = old_reader() else { return };
    let new = new_reader();
    let mut failures = Vec::new();
    let mut total = 0;
    for row in &ROWS {
        for effort in efforts().into_iter().filter(|e| e.is_none_or(is_legacy)) {
            total += 1;
            let (sb, id) = seeded(&new, row, effort);
            let out = sb.run(
                &old,
                &["agent", "patch", &id, "-f", "-"],
                Some(r#"{"role":"Unrelated edit."}"#),
            );
            if !out.ok() {
                failures.push(format!(
                    "{}: old reader edit failed: {}",
                    cell(row, effort),
                    out.all()
                ));
            }
        }
    }
    finish("unrelated-update", "old", total, failures);
}

// ── repair ─────────────────────────────────────────────────────────────────

/// `--effort default` clears only the generic effort, whatever the stored
/// combination, leaving the model byte-for-byte; a rejected edit becomes
/// possible afterwards.
#[test]
fn effort_default_repairs_every_stored_combination_and_keeps_the_model() {
    let new = new_reader();
    let (total, failures) = per_row(|row| {
        let mut failures = Vec::new();
        let stored: Vec<_> = efforts()
            .into_iter()
            .filter(|effort| effort.is_some())
            .collect();
        let (sb, cells) = seeded_row(row, &stored);
        for Cell {
            effort,
            id,
            imported,
        } in &cells
        {
            let c = cell(row, *effort);
            let out = sb.run(&new, &["agent", "update", id, "--effort", "default"], None);
            if !out.ok() {
                failures.push(format!("{c}: repair failed: {}", out.all()));
                continue;
            }
            let repaired = sb.agent_snapshot(id);
            if !repaired["config"]["effort"].is_null()
                || repaired["config"]["model"] != imported["config"]["model"]
                || revision(&repaired) <= revision(imported)
            {
                failures.push(format!("{c}: stored row after repair: {repaired}"));
            }
            let show = sb.run(&new, &["--json", "agent", "status", id], None);
            let json = agent_json(&show, id).unwrap_or_default();
            if !json["config"]["effort"].is_null() {
                failures.push(format!("{c}: effort not cleared: {}", json["config"]));
            }
            if json["config"]["model"].as_str() != row.model {
                failures.push(format!(
                    "{c}: model changed by repair: {}",
                    json["config"]["model"]
                ));
            }
            let edit = sb.run(
                &new,
                &["agent", "patch", id, "-f", "-"],
                Some(r#"{"role":"After repair."}"#),
            );
            if !edit.ok() {
                failures.push(format!(
                    "{c}: edit still rejected after repair: {}",
                    edit.all()
                ));
            }
        }
        (cells.len(), failures)
    });
    finish("repair", "new", total, failures);
}

/// Switching adapter and clearing the incompatible effort is one atomic
/// mutation (D5-6).
#[test]
fn switching_adapter_with_the_effort_cleared_in_one_patch_succeeds_and_without_it_fails_atomically()
{
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let flags = ["--model", "claude-sonnet-5-5", "--effort", "max"];
    let id = sb.add_agent("Subject", "claude", &flags);
    let typed_id = sb.add_agent("TypedSubject", "claude", &flags);
    sb.check_adapter_switch(
        &typed_id,
        "grok",
        None,
        &["max", "grok", "--effort default"],
    );
    let before = sb.agent_snapshot(&id);
    assert_eq!(before["config"]["effort"], "max");
    let keep = sb.run(
        &new,
        &["agent", "patch", &id, "-f", "-"],
        Some(r#"{"adapter":"grok","config":{"model":null}}"#),
    );
    assert!(!keep.ok(), "grok must not retain `max`: {}", keep.all());
    assert!(keep.all().contains("--effort default"), "{}", keep.all());
    assert_eq!(
        sb.agent_snapshot(&id),
        before,
        "rejected switch changed agent"
    );
    let clear = sb.run(
        &new,
        &["agent", "patch", &id, "-f", "-"],
        Some(r#"{"adapter":"grok","config":{"model":null,"effort":null}}"#),
    );
    assert!(clear.ok(), "atomic switch+clear failed: {}", clear.all());
    let json = agent_json(
        &sb.run(&new, &["--json", "agent", "status", &id], None),
        &id,
    )
    .unwrap();
    assert_eq!(json["adapter"], "grok");
    assert!(json["config"]["effort"].is_null());
}

// ── downgrade ──────────────────────────────────────────────────────────────

/// A new binary authors `max`; the old binary refuses to read the project
/// (loudly, bytes intact); clearing the effort with the new binary lets the
/// old binary read it again. `max`/`ultra` are never mapped to `high`.
#[test]
fn downgrade_of_new_spellings_fails_in_the_old_reader_and_repairs_by_clearing_effort() {
    let Some(old) = old_reader() else { return };
    let new = new_reader();
    let mut failures = Vec::new();
    let mut total = 0;
    for (adapter, model, effort) in [
        ("claude", "claude-sonnet-5-5", "max"),
        ("claude", "claude-sonnet-5-5", "xhigh"),
        ("codex", "gpt-6.1-sol", "ultra"),
        ("pi", "openai-codex/gpt-6.1-sol", "off"),
        ("pi", "openai-codex/gpt-6.1-sol", "minimal"),
    ] {
        total += 1;
        let c = format!("{adapter}/{effort}");
        let sb = Sandbox::new_owned(&new);
        let add = sb.run(
            &new,
            &[
                "agent",
                "add",
                "D",
                "--adapter",
                adapter,
                "--model",
                model,
                "--effort",
                effort,
                "--quiet",
            ],
            None,
        );
        if !add.ok() {
            failures.push(format!(
                "{c}: new binary could not author the value: {}",
                add.all()
            ));
            continue;
        }
        let id = add.stdout.trim().to_owned();
        let before = sb.agent_bytes();
        let file = String::from_utf8(
            before
                .iter()
                .find(|(n, _)| n == &format!("{id}.yml"))
                .unwrap()
                .1
                .clone(),
        )
        .unwrap();
        if !file.contains(&format!("effort: {effort}")) {
            failures.push(format!("{c}: stored effort is not `{effort}`: {file}"));
        }
        for args in [vec!["agent", "list"], vec!["task", "list"], vec!["status"]] {
            let out = sb.run(&old, &args, None);
            if args[0] == "agent" && (out.ok() || !out.stderr.contains(&format!("{id}.yml"))) {
                failures.push(format!(
                    "{c}: old `{args:?}` did not fail naming the file: {} {}",
                    out.code, out.stderr
                ));
            }
        }
        if sb.agent_bytes() != before {
            failures.push(format!("{c}: old reader changed bytes while refusing"));
        }
        let repair = sb.run(&new, &["agent", "update", &id, "--effort", "default"], None);
        let after = sb.run(&old, &["--json", "agent", "list"], None);
        if !repair.ok() || !after.ok() || agent_json(&after, &id).is_none() {
            failures.push(format!(
                "{c}: repair did not restore old-reader access: {} / {}",
                repair.all(),
                after.all()
            ));
        }
        if sb
            .agent_bytes()
            .iter()
            .any(|(_, b)| String::from_utf8_lossy(b).contains("effort: high"))
        {
            failures.push(format!("{c}: a value was coerced to `high`"));
        }
    }
    finish("downgrade", "old-vs-new", total, failures);
}

// ── diagnostics ────────────────────────────────────────────────────────────

/// An incompatible legacy combination is still inspectable: the human view and
/// stderr carry the actionable warning, and JSON stdout stays pure JSON.
#[test]
fn incompatible_legacy_combinations_show_a_warning_while_json_stdout_stays_clean() {
    let new = new_reader();
    let mut failures = Vec::new();
    let mut total = 0;
    for row in &ROWS {
        for effort in LEGACY {
            if authoring_ok(row, effort) || legacy_passthrough(row) && row.key != "grok" {
                continue;
            }
            total += 1;
            let (sb, id, imported_row) = seeded_imported(row, Some(effort));
            let c = cell(row, Some(effort));
            let human = sb.run(&new, &["agent", "status", &id], None);
            let json = sb.run(&new, &["--json", "agent", "status", &id], None);
            if sb.agent_snapshot(&id) != imported_row {
                failures.push(format!("{c}: inspecting changed the stored row"));
            }
            if !human.ok() || !json.ok() {
                failures.push(format!("{c}: status refused to inspect: {}", json.all()));
                continue;
            }
            if !human.stdout.contains("--effort default") {
                failures.push(format!("{c}: human status lacks the repair remedy"));
            }
            if serde_json::from_str::<serde_json::Value>(&json.stdout).is_err() {
                failures.push(format!(
                    "{c}: --json stdout is not pure JSON: {:?}",
                    json.stdout
                ));
            }
            if !json.stderr.contains("warning") {
                failures.push(format!(
                    "{c}: --json run printed no stderr warning: {:?}",
                    json.stderr
                ));
            }
        }
    }
    finish("diagnostics", "new", total, failures);
}

// ── dispatch ───────────────────────────────────────────────────────────────

/// Drop the approved effort selector from a recorded argv so the remainder can
/// be compared with the baseline's argv.
fn without_selector(row: &Row, argv: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < argv.len() {
        let a = &argv[i];
        let drop2 = match row.key {
            "codex" => {
                a == "-c"
                    && argv
                        .get(i + 1)
                        .is_some_and(|n| n.starts_with("model_reasoning_effort="))
            }
            "antigravity" => a == "--effort",
            "claude" | "grok" => a == "--effort",
            "pi" => a == "--thinking",
            _ => false,
        };
        if drop2 {
            i += 2;
            continue;
        }
        out.push(a.clone());
        i += 1;
    }
    out
}

fn selector_of(row: &Row, argv: &[String]) -> Option<String> {
    argv.iter().enumerate().find_map(|(i, a)| match row.key {
        "codex" if a == "-c" => argv
            .get(i + 1)
            .filter(|n| n.starts_with("model_reasoning_effort="))
            .cloned(),
        "claude" | "grok" | "antigravity" if a == "--effort" => argv.get(i + 1).cloned(),
        "pi" if a == "--thinking" => argv.get(i + 1).cloned(),
        _ => None,
    })
}

fn expected_selector(row: &Row, effort: &str) -> String {
    match row.key {
        "codex" => format!("model_reasoning_effort=\"{effort}\""),
        _ => effort.to_owned(),
    }
}

/// Replace ids and the temp project path so argv from two sandboxes compare.
fn normalise(sb: &Sandbox, argv: &[String], ids: &[&str]) -> Vec<String> {
    let mut previous = "";
    argv.iter()
        .map(|a| {
            if previous == "--system-prompt-file" {
                previous = "";
                return "<system-prompt-file>".to_owned();
            }
            previous = if a == "--system-prompt-file" {
                "--system-prompt-file"
            } else {
                ""
            };
            let mut a = a.replace(sb.project.to_str().unwrap(), "<project>");
            for id in ids {
                a = a.replace(id, "<id>");
            }
            a
        })
        .collect()
}

struct Dispatched {
    out: Out,
    argv: Option<Vec<String>>,
    agent: String,
    task: String,
}

fn dispatch(reader: &Reader, row: &Row, effort: Option<&str>) -> (Sandbox, Dispatched) {
    // `orch run` below is a daemon RPC since S2a-cli, so this cell needs an
    // owned daemon rather than the old unowned-until-S2a-cli sandbox.
    let (sb, id) = seeded(&new_reader(), row, effort);
    let task = sb.run(
        reader,
        &["task", "add", "matrix task", "--assignee", &id, "--quiet"],
        None,
    );
    let task_id = task.stdout.trim().to_owned();
    let out = if task.ok() {
        sb.run(reader, &["run", &task_id], None)
    } else {
        task
    };
    let argv = if row.adapter == "shell" {
        None
    } else {
        sb.recorded(cli_of(row.adapter)).into_iter().last()
    };
    (
        sb,
        Dispatched {
            out,
            argv,
            agent: id,
            task: task_id,
        },
    )
}

/// [`dispatch`] by the new reader on an imported cell, with the task's row
/// checked before the run.
fn dispatch_imported(row: &Row, effort: Option<&str>) -> (Sandbox, Dispatched) {
    let (sb, id, _) = seeded_imported(row, effort);
    let dispatched = run_imported(&sb, row, effort, &id);
    (sb, dispatched)
}

/// One task for the imported agent `id`, run by the new reader, with the
/// task's row checked before the run. `argv` is the child this run recorded.
fn run_imported(sb: &Sandbox, row: &Row, effort: Option<&str>, id: &str) -> Dispatched {
    let new = new_reader();
    let earlier = sb.recorded(cli_of(row.adapter)).len();
    let task = sb.run(
        &new,
        &["task", "add", "matrix task", "--assignee", id, "--quiet"],
        None,
    );
    // Without the task no child could run, and a refusal cell would pass on it.
    assert!(task.ok(), "{}: task add: {}", cell(row, effort), task.all());
    let task_id = task.stdout.trim().to_owned();
    let queued = sb.client(async |client| {
        client
            .task_get(TaskGetArgs {
                id: Id::new(&task_id).expect("task id"),
            })
            .await
            .expect("versioned task")
    });
    let queued = json!(queued.entity);
    assert_eq!(queued["status"], "todo", "{queued}");
    assert_eq!(queued["attempts"], 0, "{queued}");
    assert_eq!(queued["assignee"], json!(id), "{queued}");
    let out = sb.run(&new, &["run", &task_id], None);
    let argv = if row.adapter == "shell" {
        None
    } else {
        sb.recorded(cli_of(row.adapter))
            .into_iter()
            .skip(earlier)
            .last()
    };
    Dispatched {
        out,
        argv,
        agent: id.to_owned(),
        task: task_id,
    }
}

/// A run may move the agent's counters, never the definition it was given.
fn definition_fault(sb: &Sandbox, agent: &str, row: &Row, effort: &str) -> Option<String> {
    let config = sb.agent_snapshot(agent)["config"].clone();
    (config["effort"] != effort || config["model"] != json!(row.model)).then(|| {
        format!(
            "{}: dispatch rewrote the stored definition: {config}",
            cell(row, Some(effort))
        )
    })
}

/// Unset effort and legacy spellings: new and old binaries produce the same
/// child argv, except the three named exceptions (Codex explicit effort
/// config, Antigravity `--effort`, recognised-model OpenCode `#level`).
#[test]
fn dispatch_argv_of_unset_and_legacy_effort_matches_the_old_binary_except_the_named_exceptions() {
    let Some(old) = old_reader() else { return };
    let new = new_reader();
    let mut failures = Vec::new();
    let mut total = 0;
    for row in ROWS.iter().filter(|r| r.adapter != "shell") {
        for effort in efforts().into_iter().filter(|e| e.is_none_or(is_legacy)) {
            total += 1;
            let c = cell(row, effort);
            let (osb, o) = dispatch(&old, row, effort);
            let (nsb, n) = dispatch(&new, row, effort);
            let (Some(oa), Some(na)) = (o.argv.as_ref(), n.argv.as_ref()) else {
                failures.push(format!(
                    "{c}: no child recorded (old: {} {}; new: {} {})",
                    o.out.code, o.out.stderr, n.out.code, n.out.stderr
                ));
                continue;
            };
            let oa = normalise(&osb, oa, &[&o.agent, &o.task]);
            let na = normalise(&nsb, na, &[&n.agent, &n.task]);
            let oa_stripped = oa.clone();
            let ok = match (row.key, effort) {
                (_, None) => na == oa,
                ("claude" | "pi" | "grok", Some(_)) => na == oa,
                ("codex" | "antigravity", Some(e)) => {
                    selector_of(row, &na).as_deref() == Some(&expected_selector(row, e))
                        && without_selector(row, &na) == without_selector(row, &oa_stripped)
                }
                ("opencode-recognized", Some(e)) => {
                    let swapped: Vec<String> = oa
                        .iter()
                        .map(|a| {
                            if Some(a.as_str()) == row.model {
                                format!("{a}#{e}")
                            } else {
                                a.clone()
                            }
                        })
                        .collect();
                    na == swapped
                }
                // Delegated/unknown OpenCode, Cursor: legacy value ignored.
                _ => na == oa,
            };
            if !ok {
                failures.push(format!(
                    "{c}: argv differs beyond the named exception\n   old={oa:?}\n   new={na:?}"
                ));
            }
            if !n.out.ok() || !o.out.ok() {
                failures.push(format!(
                    "{c}: run failed old={} new={}: {}",
                    o.out.code,
                    n.out.code,
                    n.out.all()
                ));
            }
        }
    }
    finish("dispatch-legacy", "old-vs-new", total, failures);
}

/// What a refused dispatch said: the command's output, then the error of each
/// run the task recorded.
fn refusal_text(sb: &Sandbox, d: &Dispatched) -> String {
    let runs = sb.read_json(&["logs", "--task", &d.task]);
    let mut text = d.out.all();
    for run in runs.as_array().expect("the task's runs") {
        text.push('\n');
        text.push_str(run["error"].as_str().unwrap_or_default());
    }
    text
}

/// New spellings: valid combinations forward the native selector exactly
/// once; invalid ones fail before any model child is spawned; an old binary
/// cannot even load the store.
#[test]
fn dispatch_of_new_spellings_forwards_valid_requests_once_and_spawns_no_child_for_invalid_ones() {
    let (total, failures) = per_row(|row| {
        let mut failures = Vec::new();
        if row.adapter == "shell" {
            return (0, failures);
        }
        let new_only: Vec<_> = NEW_ONLY.iter().map(|effort| Some(*effort)).collect();
        let (sb, cells) = seeded_row(row, &new_only);
        for Cell { effort, id, .. } in &cells {
            let effort = effort.expect("a new spelling");
            let c = cell(row, Some(effort));
            let children = sb.recorded(cli_of(row.adapter)).len();
            let d = run_imported(&sb, row, Some(effort), id);
            failures.extend(definition_fault(&sb, &d.agent, row, effort));
            if authoring_ok(row, effort) {
                let Some(argv) = d.argv else {
                    failures.push(format!(
                        "{c}: valid request spawned no child: {}",
                        d.out.all()
                    ));
                    continue;
                };
                let hits: Vec<_> = argv
                    .iter()
                    .filter(|a| a.as_str() == effort || a.contains("model_reasoning_effort="))
                    .collect();
                let ok = match row.key {
                    "opencode-recognized" => {
                        let model = row.model.expect("a recognised model");
                        let variants: Vec<_> = argv
                            .iter()
                            .filter(|a| a.starts_with(&format!("{model}#")))
                            .collect();
                        variants == [&format!("{model}#{effort}")]
                    }
                    _ => {
                        selector_of(row, &argv).as_deref() == Some(&expected_selector(row, effort))
                            && hits.len() == 1
                    }
                };
                if !ok || !d.out.ok() {
                    failures.push(format!(
                        "{c}: selector not forwarded exactly once (exit {}): {argv:?}",
                        d.out.code
                    ));
                } else if sb.recorded(cli_of(row.adapter)).len() != children + 1 {
                    failures.push(format!("{c}: not exactly one model child"));
                }
            } else if d.argv.is_some() || d.out.ok() {
                failures.push(format!(
                    "{c}: invalid new request must fail before any model child: exit={} child={:?}",
                    d.out.code, d.argv
                ));
            } else if sb.recorded(cli_of(row.adapter)).len() != children {
                failures.push(format!("{c}: a model child was recorded"));
            } else {
                let reported = refusal_text(&sb, &d);
                if !reported.contains(&format!("does not accept effort `{effort}`")) {
                    failures.push(format!("{c}: not refused by effort validation: {reported}"));
                }
            }
        }
        (cells.len(), failures)
    });
    finish("dispatch-new", "new", total, failures);
}

/// Legacy values the new binary must not newly reject: the dispatch still
/// succeeds (with the value ignored) on Cursor, Shell and OpenCode without a
/// recognised model, and says so durably.
#[test]
fn legacy_effort_on_an_adapter_that_cannot_carry_it_is_ignored_with_a_visible_warning_not_rejected()
{
    let mut failures = Vec::new();
    let mut total = 0;
    for row in ROWS
        .iter()
        .filter(|r| matches!(r.key, "cursor" | "shell" | "opencode-delegated"))
    {
        for effort in LEGACY {
            total += 1;
            let c = cell(row, Some(effort));
            let (sb, d) = dispatch_imported(row, Some(effort));
            failures.extend(definition_fault(&sb, &d.agent, row, effort));
            if !d.out.ok() {
                failures.push(format!(
                    "{c}: legacy dispatch newly rejected: {}",
                    d.out.all()
                ));
            } else if !d.out.all().contains("legacy-ignored") {
                failures.push(format!(
                    "{c}: no legacy-ignored warning in output: {}",
                    d.out.all()
                ));
            }
        }
    }
    finish("dispatch-legacy-ignored", "new", total, failures);
}

/// An old binary cannot dispatch a store holding a new spelling; no child.
#[test]
fn old_binary_dispatch_of_a_new_spelling_fails_before_any_child() {
    let Some(old) = old_reader() else { return };
    let mut failures = Vec::new();
    let mut total = 0;
    for row in ROWS.iter().filter(|r| r.adapter != "shell") {
        for effort in NEW_ONLY {
            total += 1;
            let (sb, d) = dispatch(&old, row, Some(effort));
            if d.out.ok() || !sb.recorded(cli_of(row.adapter)).is_empty() {
                failures.push(format!(
                    "{}: old binary dispatched a new spelling: exit {}",
                    cell(row, Some(effort)),
                    d.out.code
                ));
            }
        }
    }
    finish("dispatch-new", "old", total, failures);
}

/// D5-7 / D5-2: a non-AI adapter has no generic effort. The new binary must
/// not silently accept and discard a requested value, nor silently discard a
/// stored one while rewriting the definition.
#[test]
fn shell_agent_effort_is_rejected_on_authoring_and_on_unrelated_edit_with_bytes_preserved() {
    let new = new_reader();
    let (sb, id, imported_row) = seeded_imported(&ROWS[8], Some("high"));
    let before = sb.agent_bytes();
    let edit = sb.run(
        &new,
        &["agent", "patch", &id, "-f", "-"],
        Some(r#"{"role":"Unrelated edit."}"#),
    );
    let mut failures = Vec::new();
    byte_preserved_rejection(
        &sb,
        &before,
        &edit,
        &id,
        "high",
        "shell/high",
        &mut failures,
    );
    assert!(
        !edit.ok(),
        "unrelated edit of a shell agent holding effort must be rejected"
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert_eq!(
        sb.agent_snapshot(&id),
        imported_row,
        "the refused role edit may not move the stored row or its revision"
    );
    let set = sb.run(
        &new,
        &["agent", "patch", &id, "-f", "-"],
        Some(r#"{"config":{"effort":"max"}}"#),
    );
    assert!(
        !set.ok(),
        "setting effort on a shell agent must be an error, not a silent no-op"
    );
    assert_eq!(
        sb.agent_snapshot(&id),
        imported_row,
        "neither refused edit may move the stored row or its revision"
    );
}

// ── shell effort (lead ruling 13) ───────────────────────────────────────────

fn shell_replacement(effort: &str) -> String {
    format!(
        r#"{{"name":"Subject","adapter":"shell","config":{{"command":"printf shell-ok","effort":"{effort}"}}}}"#
    )
}

/// A new spelling requested for a shell agent is a configuration error on
/// every authoring surface (add, patch, flag update, full replacement), with
/// the per-adapter refusal shape, before the normalization that would drop
/// it; nothing is written.
#[test]
fn shell_new_effort_is_refused_on_add_patch_update_and_replacement_with_bytes_preserved() {
    let new = new_reader();
    let (sb, id) = seeded(&new, &ROWS[8], None);
    let before = sb.agent_snapshot(&id);
    let mut failures = Vec::new();
    for (index, effort) in NEW_ONLY.into_iter().enumerate() {
        let name = format!("Other{index}");
        let refusal = sb
            .update_fields(serde_json::json!({"id": id, "effort": {"set": effort}}))
            .expect_err("typed update must refuse effort on shell");
        let orch_client::ClientError::Remote(body) = refusal else {
            panic!("expected shell validator's refusal: {refusal}");
        };
        assert_eq!(body.execution, orch_proto::error::Execution::NotExecuted);
        assert!(
            body.message.as_str().contains(&format!(
                "does not accept effort `{effort}` for adapter `shell`"
            )),
            "{body:?}"
        );
        assert!(
            body.message.as_str().contains("--effort default"),
            "{body:?}"
        );
        assert_eq!(sb.agent_snapshot(&id), before);

        let patch = format!(r#"{{"config":{{"effort":"{effort}"}}}}"#);
        let replacement = shell_replacement(effort);
        let surfaces: [(&str, Vec<&str>, Option<&str>); 4] = [
            (
                "add",
                vec![
                    "agent",
                    "add",
                    &name,
                    "--adapter",
                    "shell",
                    "--command",
                    "printf shell-ok",
                    "--effort",
                    effort,
                ],
                None,
            ),
            (
                "patch",
                vec!["agent", "patch", &id, "-f", "-"],
                Some(patch.as_str()),
            ),
            (
                "update",
                vec!["agent", "update", &id, "--effort", effort],
                None,
            ),
            (
                "replace",
                vec!["agent", "update", &id, "-f", "-"],
                Some(replacement.as_str()),
            ),
        ];
        for (surface, args, stdin) in surfaces {
            let c = format!("shell/{effort}/{surface}");
            let out = sb.run(&new, &args, stdin);
            let text = out.all();
            if out.ok() {
                failures.push(format!("{c}: accepted: {text}"));
                continue;
            }
            for needle in [
                format!("does not accept effort `{effort}` for adapter `shell`"),
                "--effort default".to_owned(),
            ] {
                if !text.contains(&needle) {
                    failures.push(format!("{c}: refusal lacks `{needle}`: {text}"));
                }
            }
            if sb.agent_snapshot(&id) != before {
                failures.push(format!(
                    "{c}: refused mutation changed the agent or revision"
                ));
            }
        }
        // Agent names are unique. A refused add cannot have claimed this name.
        let control = sb.add_agent(&name, "shell", &[]);
        assert_eq!(sb.read_json(&["agent", "show", &control])["name"], name);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// A legacy `low|medium|high` requested for a shell agent keeps D5-7: it is
/// not newly rejected, it is reported as ignored, and the definition is
/// written without it.
#[test]
fn shell_legacy_effort_request_is_ignored_with_a_warning_and_stored_without_effort() {
    let new = new_reader();
    let (sb, id) = seeded(&new, &ROWS[8], None);
    let mut failures = Vec::new();
    for (n, effort) in LEGACY.into_iter().enumerate() {
        let name = format!("Other{n}");
        let typed = sb
            .update_fields(serde_json::json!({"id": id, "effort": {"set": effort}}))
            .expect("legacy effort is accepted by typed update");
        assert!(
            typed
                .diagnostics
                .iter()
                .any(|d| d.message.contains("legacy-ignored")),
            "{typed:?}"
        );
        assert!(sb.read_json(&["agent", "show", &id])["config"]["effort"].is_null());

        let patch = format!(r#"{{"config":{{"effort":"{effort}"}}}}"#);
        let replacement = shell_replacement(effort);
        let surfaces: [(&str, Vec<&str>, Option<&str>); 4] = [
            (
                "add",
                vec![
                    "agent",
                    "add",
                    &name,
                    "--adapter",
                    "shell",
                    "--command",
                    "printf shell-ok",
                    "--effort",
                    effort,
                ],
                None,
            ),
            (
                "patch",
                vec!["agent", "patch", &id, "-f", "-"],
                Some(patch.as_str()),
            ),
            (
                "update",
                vec!["agent", "update", &id, "--effort", effort],
                None,
            ),
            (
                "replace",
                vec!["agent", "update", &id, "-f", "-"],
                Some(replacement.as_str()),
            ),
        ];
        for (surface, args, stdin) in surfaces {
            let c = format!("shell/{effort}/{surface}");
            let out = sb.run(&new, &args, stdin);
            if !out.ok() {
                failures.push(format!("{c}: legacy request newly rejected: {}", out.all()));
                continue;
            }
            if !out.all().contains("legacy-ignored") {
                failures.push(format!("{c}: no legacy-ignored warning: {}", out.all()));
            }
            let affected = if surface == "add" {
                let state = sb.read_json(&["status"]);
                state["agents"]
                    .as_array()
                    .expect("agents in status")
                    .iter()
                    .find(|a| a["name"] == name)
                    .expect("successful add created the named shell agent")["id"]
                    .as_str()
                    .expect("new agent id")
                    .to_owned()
            } else {
                id.clone()
            };
            if !sb.read_json(&["agent", "show", &affected])["config"]["effort"].is_null() {
                failures.push(format!("{c}: {affected} stores an effort"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ── fresh project config inside the write transaction (C1 / F2) ───────────

/// Holds the store's write transaction until `release`, and writes nothing. A
/// row changed by hand would not match its stored detail, and the daemon latches
/// that as corruption.
const WRITE_HOLDER: &str = r#"
import sqlite3
import sys

db = sqlite3.connect(sys.argv[1], timeout=5, isolation_level=None)
db.execute("BEGIN IMMEDIATE")
print("held", flush=True)
if sys.stdin.readline() != "release\n":
    raise SystemExit("no release")
db.execute("ROLLBACK")
print("released", flush=True)
"#;

/// The concurrent writer. 1.1 has no definition lock file: what a creation or
/// an update waits on is the store's write transaction, held here by a second
/// process.
struct WriteHolder {
    child: std::process::Child,
    /// The lines it says, read on their own thread so that a wait is bounded.
    said: std::sync::mpsc::Receiver<String>,
}

impl WriteHolder {
    fn hold(sb: &Sandbox) -> WriteHolder {
        use std::process::Stdio;

        // The project is in normal mode by its own row while the write is held.
        let set = sb.run(
            &new_reader(),
            &["config", "set", "defaults.agent.prompt_mode", "normal"],
            None,
        );
        assert!(set.ok(), "{}", set.all());
        let mut child = std::process::Command::new("/usr/bin/python3")
            .env_clear()
            .env("HOME", sb.home.path())
            .args(["-I", "-u", "-c", WRITE_HOLDER])
            .arg(token_eco_support::daemon::native::data_dir(&sb.project).join("orch.db"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn the write holder");
        let output = child.stdout.take().expect("write holder output");
        let (says, said) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead;

            for line in std::io::BufReader::new(output).lines() {
                let Ok(line) = line else { break };
                if says.send(line).is_err() {
                    break;
                }
            }
        });
        let mut writer = WriteHolder { child, said };
        writer.hear("held");
        writer
    }

    fn hear(&mut self, expected: &str) {
        use std::io::Read;

        match self.said.recv_timeout(std::time::Duration::from_secs(10)) {
            Ok(line) if line == expected => {}
            said => {
                // Ended first, so that its error output is complete.
                let _ = self.child.kill();
                let _ = self.child.wait();
                let mut errors = String::new();
                if let Some(mut pipe) = self.child.stderr.take() {
                    let _ = pipe.read_to_string(&mut errors);
                }
                panic!("write holder: wanted {expected:?}, got {said:?}: {errors}");
            }
        }
    }

    /// Releases the transaction, then switches the project to eco through the
    /// product, which writes the row and its detail together.
    fn switch_to_eco(mut self, sb: &Sandbox) {
        use std::io::Write;

        let mut control = self.child.stdin.take().expect("write holder control");
        control.write_all(b"release\n").expect("release the writer");
        drop(control);
        self.hear("released");
        let status = self.child.wait().expect("wait for the write holder");
        assert!(status.success(), "write holder: {status}");
        let set = sb.run(
            &new_reader(),
            &["config", "set", "defaults.agent.prompt_mode", "eco"],
            None,
        );
        assert!(set.ok(), "{}", set.all());
    }
}

impl Drop for WriteHolder {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// What a failing resend assertion reports first, as one line that the hosted
/// failure report prints whole: fixed words and small numbers, no output, id or
/// path. The daemon's health names the first fatal storage failure it latched.
/// It is read only on the way to a panic.
fn storage_report(
    sb: &Sandbox,
    daemon: &str,
    stage: &str,
    code: Option<i32>,
    text: &str,
    tenths: u128,
) -> String {
    let said = [
        "storage overloaded",
        "storage unavailable",
        "storage operation failed",
        "inherits project eco",
    ]
    .into_iter()
    .find(|known| text.contains(known))
    .unwrap_or("something else");
    let code = code.map_or_else(|| "none".to_owned(), |code| code.to_string());
    let health = sb.client(async |client| {
        let Ok(status) = client.daemon_status().await else {
            return "status refused".to_owned();
        };
        let same = if status.instance == daemon {
            "same daemon"
        } else {
            "other daemon"
        };
        let Some(health) = status.health else {
            return format!("{same}, health withheld");
        };
        // The first cause only: a line past the report's limit is withheld whole.
        let latched = health.writer.map_or_else(
            || "nothing".to_owned(),
            |failure| {
                let seen = failure.causes.as_slice()[0];
                let cause = serde_json::to_value(seen.cause).expect("cause name");
                // The report withholds a one-letter word such as "a".
                let cause = cause.as_str().expect("cause word").replace("_a_", "_");
                let cause = cause.replace('_', " ");
                let more = if failure.causes.as_slice().len() > 1 {
                    " and more"
                } else {
                    ""
                };
                format!("{:?} {cause} in {:?}{more}", failure.connection, seen.side)
            },
        );
        let reads = health.pooled_read_failures.unwrap_or(0).min(999);
        format!("{same}, latched {latched}, failed reads {reads}")
    });
    format!("{stage} exit {code} said {said}, took {tenths} tenths, {health}")
}

/// The daemon that took both sends, and how long each took.
struct Sent {
    daemon: String,
    held: u128,
    again: u128,
}

impl Sent {
    fn report(&self, sb: &Sandbox, again: &Out) -> String {
        let stage = format!("held {} tenths, second send", self.held);
        let code = Some(again.code);
        storage_report(sb, &self.daemon, &stage, code, &again.all(), self.again)
    }
}

/// R26 and R128: an ordinary write that is still waiting for the write
/// transaction at its deadline is answered `overloaded`; it never runs and
/// can't commit later. So `orch <args>` is sent while a second process holds
/// the transaction and is refused that way, with exit code `refused_exit`. The
/// holder then releases, `config set` switches the project to eco, `stored` must
/// read as before, and the same command is sent again. Returns that second
/// answer, and what a failing assertion about it reports.
///
/// The switch has committed before the second command starts, so this does not
/// show that the eco check reads the config inside the write transaction.
fn send_again_after_a_switch_to_eco<T: PartialEq + std::fmt::Debug>(
    sb: &Sandbox,
    new: &Reader,
    args: &[&str],
    refused_exit: i32,
    stored: impl Fn() -> T,
) -> (Out, Sent) {
    use std::process::Stdio;

    let before = stored();
    let daemon = sb.client(async |client| {
        let status = client.daemon_status().await.expect("daemon status");
        status.instance
    });
    let writer = WriteHolder::hold(sb);

    let started = std::time::Instant::now();
    let child = sb
        .command(new)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn orch");
    // Bounded: a command that waited for the release would hang here.
    let (done, answer) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(child.wait_with_output());
    });
    let held = answer
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("an answer while the write transaction is held")
        .expect("wait orch");
    let held_tenths = started.elapsed().as_millis() / 100;
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&held.stdout),
        String::from_utf8_lossy(&held.stderr)
    );
    let held_report = || {
        let code = held.status.code();
        storage_report(sb, &daemon, "held send", code, &text, held_tenths)
    };
    assert_eq!(
        held.status.code(),
        Some(refused_exit),
        "{}\n{text}",
        held_report()
    );
    assert!(
        text.contains("storage overloaded"),
        "{}\n{text}",
        held_report()
    );

    writer.switch_to_eco(sb);
    assert_eq!(stored(), before, "the refused command stored something");

    let started = std::time::Instant::now();
    let again = sb.run(new, args, None);
    let sent = Sent {
        daemon,
        held: held_tenths,
        again: started.elapsed().as_millis() / 100,
    };
    (again, sent)
}

/// The SRE lock-window reproduction (gate-resilience F2, review-b4 F1): an
/// `agent update --prompt-mode inherit` sent while the project is normal and
/// the write transaction is held is refused as overloaded. A project switch to
/// eco (legal: every agent overrides normal) then commits, and a custom
/// template is set, so the same command sent again must be refused and the
/// agent's row left as it was.
#[test]
fn an_inherit_update_waiting_on_the_write_transaction_is_refused_after_a_concurrent_switch_to_eco()
{
    let new = new_reader();
    let sb = Sandbox::new_owned(&new);
    let list = sb.run(&new, &["--json", "agent", "list"], None);
    let listed: serde_json::Value = serde_json::from_str(&list.stdout).expect("agent list json");
    for agent in listed.as_array().expect("array") {
        let id = agent["id"].as_str().unwrap();
        assert!(sb.run(&new, &["agent", "remove", id], None).ok());
    }
    let add = sb.run(
        &new,
        &[
            "agent",
            "add",
            "a",
            "--adapter",
            "claude",
            "--model",
            "claude-sonnet-5-5",
            "--prompt-mode",
            "normal",
            "--workspace-mode",
            "shared",
            "--quiet",
        ],
        None,
    );
    assert!(add.ok(), "{}", add.all());
    let id = add.stdout.trim().to_owned();
    let template = sb.run(
        &new,
        &[
            "config",
            "set",
            "prompt.system_template",
            "CUSTOM {{ task.title }}",
        ],
        None,
    );
    assert!(template.ok(), "{}", template.all());
    let before = sb.agent_snapshot(&id);

    let (again, sent) = send_again_after_a_switch_to_eco(
        &sb,
        &new,
        &["agent", "update", &id, "--prompt-mode", "inherit"],
        7,
        || sb.agent_snapshot(&id),
    );

    let text = again.all();
    assert!(
        !again.ok(),
        "inherit after a concurrent switch to eco must be refused: {text}"
    );
    assert!(
        text.contains("inherits project eco"),
        "{}\n{text}",
        sent.report(&sb, &again)
    );
    assert_eq!(
        sb.agent_snapshot(&id),
        before,
        "refused update changed the stored agent"
    );
}

// ── ruling 31: the creation paths outside `agent add` (code delta R1) ─────

/// A project with no agents, a custom template and project mode normal: an
/// agent created now inherits normal and is accepted; the same agent under
/// project eco renders eco against the custom template and is refused.
fn empty_project_with_custom_template(new: &Reader) -> Sandbox {
    let sb = Sandbox::new_owned(new);
    let list = sb.run(new, &["--json", "agent", "list"], None);
    let listed: serde_json::Value = serde_json::from_str(&list.stdout).expect("agent list json");
    for agent in listed.as_array().expect("array") {
        let id = agent["id"].as_str().unwrap();
        assert!(sb.run(new, &["agent", "remove", id], None).ok());
    }
    let template = sb.run(
        new,
        &[
            "config",
            "set",
            "prompt.system_template",
            "CUSTOM {{ task.title }}",
        ],
        None,
    );
    assert!(template.ok(), "{}", template.all());
    sb
}

fn agent_count(sb: &Sandbox, new: &Reader) -> usize {
    let list = sb.run(new, &["--json", "agent", "list"], None);
    let listed: serde_json::Value = serde_json::from_str(&list.stdout).expect("agent list json");
    listed.as_array().expect("array").len()
}

/// Built-in legacy roster (`orch org deploy data-lab`, `commands/org.rs`):
/// its first creation is refused as overloaded while the write transaction is
/// held, and the command reports that itself with exit code 1. Sent again after
/// a switch to eco, its inheriting agents are refused and none is created.
#[test]
fn a_builtin_org_deploy_waits_on_the_write_transaction_and_is_refused_after_a_concurrent_switch_to_eco()
 {
    let new = new_reader();
    let sb = empty_project_with_custom_template(&new);

    let (again, sent) =
        send_again_after_a_switch_to_eco(&sb, &new, &["org", "deploy", "data-lab"], 1, || {
            agent_count(&sb, &new)
        });

    let text = again.all();
    assert!(
        !again.ok(),
        "an inheriting agent after a concurrent switch to eco must be refused: {text}"
    );
    assert!(
        text.contains("inherits project eco"),
        "{}\n{text}",
        sent.report(&sb, &again)
    );
    assert_eq!(agent_count(&sb, &new), 0, "the refused deploy left agents");
}

/// Bundle deploy (`orch org deploy a-team`, `org_templates::deploy_bundle`):
/// same contract; preflight and creation run in the write transaction.
#[test]
fn a_bundle_org_deploy_waits_on_the_write_transaction_and_is_refused_after_a_concurrent_switch_to_eco()
 {
    let new = new_reader();
    let sb = empty_project_with_custom_template(&new);

    let (again, sent) =
        send_again_after_a_switch_to_eco(&sb, &new, &["org", "deploy", "a-team"], 7, || {
            agent_count(&sb, &new)
        });

    let text = again.all();
    assert!(
        !again.ok(),
        "an inheriting agent after a concurrent switch to eco must be refused: {text}"
    );
    assert!(
        text.contains("inherits project eco"),
        "{}\n{text}",
        sent.report(&sb, &again)
    );
    assert_eq!(agent_count(&sb, &new), 0, "the refused deploy left agents");
}

/// `agent shop --template/--template-dir` (`template_shop.rs`): the picker
/// needs a terminal, and its post-pick step sends exactly one `AgentCreate`
/// request to the daemon, the same request `orch agent add` sends. So this
/// drives that request through the binary: refused as overloaded while the
/// write transaction is held, and refused against the eco config when sent
/// again after the switch.
#[test]
fn an_agent_create_from_the_shop_waits_on_the_write_transaction_and_is_refused_after_a_concurrent_switch_to_eco()
 {
    let new = new_reader();
    let sb = empty_project_with_custom_template(&new);

    let (again, sent) = send_again_after_a_switch_to_eco(
        &sb,
        &new,
        &[
            "agent",
            "add",
            "Subject",
            "--adapter",
            "claude",
            "--workspace-mode",
            "shared",
        ],
        7,
        || agent_count(&sb, &new),
    );

    let text = again.all();
    assert!(
        !again.ok(),
        "an inheriting agent after a concurrent switch to eco must be refused: {text}"
    );
    assert!(
        text.contains("inherits project eco"),
        "{}\n{text}",
        sent.report(&sb, &again)
    );
    assert_eq!(
        agent_count(&sb, &new),
        0,
        "the refused create left an agent"
    );
}
