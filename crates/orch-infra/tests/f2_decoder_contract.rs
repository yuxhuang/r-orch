//! F-2 decoder contract ("option A": budget the decoder that constructs the value) for the
//! three YAML entry paths, against ordinary documents made by the repository's own writer
//! and against hostile documents made here from a size or a seed.
//!
//! The three paths:
//!
//! * **shared** — `orch_core::definition_yaml::parse_yaml_bytes`, the 1.0 reader every
//!   config and entity read goes through;
//! * **strict** — `parse_definition_yaml_bytes`, the definition reader, JSON out;
//! * **importer** — the whole-source check `orch_infra::import::preflight::preflight`, run
//!   on a one-file source, so the same bytes meet `check_yaml` and then the shared reader.
//!
//! Two groups, so a run says which outcomes are baseline and which are the amendment:
//!
//! * a plain `cargo test` / `nextest` run holds what must be true **before and after** the
//!   amendment: ordinary writer documents read the same on every path, every budget that
//!   exists today passes at its limit and refuses one over, and the importer stays stricter
//!   than the shared reader;
//! * the **contract** tests at the end of the file hold behaviour that the amended spec adds
//!   and the baseline (`fed4e4f9`) does not have. They failed on the baseline by design and
//!   run by default on the implementation, where they must pass.
//!
//! Every number and refusal name that the documentation sets is in [`contract`] and nowhere
//! else. Documents are generated, never read from a real project; the committed fixtures
//! under `tests/fixtures/f2_decoder/` are made by the writer from invented values only.
//! Nothing here starts a daemon or an agent, or reads the home directory.

use orch_core::definition_yaml::{
    AnchorFault, AnchorNames, parse_definition_yaml_bytes, parse_yaml_bytes,
};
use orch_domain::task::{Task, TaskStatus, WorkspaceMode};
use orch_infra::import::preflight::{Options, SystemProbe, preflight};
use orch_infra::storage::fs_utils::{read_yaml, write_yaml};
use saphyr_parser::{Event, Parser};
use serde_json::Value as Json;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The amendment's numbers and names, in one place: the F-2 contract frozen by the docs
/// task (commit `c8d0d4ef`, spec "Proposed constructing-decoder amendment (F-2)", ADR 0026).
/// `UNFIXED` marks what the freeze leaves open (the words of a shared or strict error); a
/// test that depends on one says so, and it is the only thing to change when the words are
/// decided.
mod contract {
    /// Source bytes, every path, a BOM included.
    pub const BYTES: usize = 1_048_576;
    /// Constructed nodes (mapping keys and every alias expansion included), every path.
    pub const NODES: u64 = 200_000;
    /// Alias occurrences in the source, every path.
    pub const ALIASES: u64 = 64;
    /// Collection depth, strict and importer; a scalar has depth 0.
    pub const DEPTH_STRICT: u64 = 64;
    /// Collection depth, shared.
    pub const DEPTH_SHARED: u64 = 128;
    /// Expanded scalar bytes, every path: every alias copy and every mapping key counts.
    pub const SCALAR_BYTES: u64 = 4_194_304;
    /// Expanded tag bytes (UTF-8 of the resolved tag, charged again for every alias
    /// expansion), shared. Strict and importer refuse every explicit tag.
    pub const TAG_BYTES_SHARED: u64 = 4_194_304;
    /// Importer rule names. `directive` and `anchor_name` are new and are refused with limit
    /// 0 and observed 1. (`expanded_tag_bytes`, the third new rule, only the shared reader can
    /// reach: the importer and strict reader refuse a tag whole, so no importer test names it.)
    pub const RULE_DIRECTIVE: &str = "directive";
    pub const RULE_ANCHOR_NAME: &str = "anchor_name";
    /// UNFIXED: a word the shared and strict readers' errors use for each new refusal. The
    /// spec says only that they "identify the source and reason".
    pub const WORD_DIRECTIVE: &str = "directive";
    pub const WORD_ANCHOR_NAME: &str = "anchor";
    pub const WORD_TAG_BYTES: &str = "tag";
    /// One UTF-8 BOM at offset 0 is accepted, skipped, and counted in the source bytes.
    pub const BOM: &[u8] = b"\xEF\xBB\xBF";
    /// LF, CRLF and CR.
    pub const LINE_ENDINGS: [&str; 3] = ["\n", "\r\n", "\r"];
}

// ---------------------------------------------------------------------------------------
// The three paths behind one door.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Path3 {
    Shared,
    Strict,
    Importer,
}
const ALL_PATHS: [Path3; 3] = [Path3::Shared, Path3::Strict, Path3::Importer];

#[derive(Debug)]
struct Outcome {
    /// What the path made of the document; the importer builds nothing it can show here.
    value: Option<Json>,
    accepted: bool,
    /// The importer's rule, when it refused.
    rule: Option<String>,
    /// The error text of a refusal, whatever the path.
    text: String,
    limit: Option<u64>,
}

impl Outcome {
    fn refused_by(&self, path: Path3, rule: &str) -> bool {
        !self.accepted && (path != Path3::Importer || self.rule.as_deref() == Some(rule))
    }
}

async fn run(path: Path3, bytes: &[u8]) -> Outcome {
    match path {
        Path3::Shared => match parse_yaml_bytes(Path::new("doc.yml"), bytes).await {
            Ok(v) => Outcome {
                value: serde_json::to_value(&v).ok(),
                accepted: true,
                rule: None,
                text: String::new(),
                limit: None,
            },
            Err(e) => refusal(e.to_string(), None, None),
        },
        Path3::Strict => match parse_definition_yaml_bytes(Path::new("doc.yml"), bytes).await {
            Ok(v) => Outcome {
                value: Some(v),
                accepted: true,
                rule: None,
                text: String::new(),
                limit: None,
            },
            Err(e) => refusal(e.to_string(), None, None),
        },
        Path3::Importer => importer(bytes, "tasks/tsk_a.yml").await,
    }
}

fn refusal(text: String, rule: Option<String>, limit: Option<u64>) -> Outcome {
    Outcome {
        value: None,
        accepted: false,
        rule,
        text,
        limit,
    }
}

/// `bytes` as the only file of a one-file source, checked in this process.
async fn importer(bytes: &[u8], rel: &str) -> Outcome {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".orchestry").join(rel);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(&file, bytes).unwrap();
    let report = preflight(
        dir.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let report = serde_json::to_value(&report).unwrap();
    let listed = report["refusals"]["listed"].as_array().unwrap();
    match listed.first() {
        None => Outcome {
            value: None,
            accepted: true,
            rule: None,
            text: String::new(),
            limit: None,
        },
        Some(f) => refusal(
            f["detail"].as_str().unwrap().to_owned(),
            Some(f["rule"].as_str().unwrap().to_owned()),
            f["limit"].as_u64(),
        ),
    }
}

async fn all(bytes: &[u8]) -> Vec<(Path3, Outcome)> {
    let mut out = Vec::new();
    for p in ALL_PATHS {
        out.push((p, run(p, bytes).await));
    }
    out
}

// ---------------------------------------------------------------------------------------
// An independent count of what a document expands to, made with the parser's events and
// nothing from the product, so a builder aims at an exact number.

#[derive(Clone, Copy, Default)]
struct Count {
    nodes: u64,
    bytes: u64,
}

fn expanded(text: &str) -> Count {
    let mut anchors: HashMap<usize, Count> = HashMap::new();
    let mut frames: Vec<(usize, Count)> = Vec::new();
    let mut total = Count::default();
    let place = |n: Count, frames: &mut Vec<(usize, Count)>, total: &mut Count| {
        let into = frames.last_mut().map_or(total, |f| &mut f.1);
        into.nodes += n.nodes;
        into.bytes += n.bytes;
    };
    for ev in Parser::new_from_str(text) {
        match ev.unwrap().0 {
            Event::Scalar(v, _, anchor, _) => {
                let n = Count {
                    nodes: 1,
                    bytes: v.len() as u64,
                };
                if anchor != 0 {
                    anchors.insert(anchor, n);
                }
                place(n, &mut frames, &mut total);
            }
            Event::SequenceStart(a, _) | Event::MappingStart(a, _) => {
                frames.push((a, Count { nodes: 1, bytes: 0 }));
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let (a, n) = frames.pop().unwrap();
                if a != 0 {
                    anchors.insert(a, n);
                }
                place(n, &mut frames, &mut total);
            }
            Event::Alias(a) => place(anchors[&a], &mut frames, &mut total),
            _ => {}
        }
    }
    total
}

// ---------------------------------------------------------------------------------------
// Documents. The base is an ordinary task, as the repository's writer emits it; every
// hostile document is that task with one thing added, so the importer reads it as a task
// and a document that passes the budgets is accepted, not merely past them.

const BASE: &str = "id: tsk_a\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
    created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
    attempts: 0\nmax_attempts: 3\n";

fn with(extra: &str) -> String {
    format!("{BASE}{extra}")
}

/// An ordinary task that expands to exactly `target` nodes.
fn doc_with_nodes(target: u64) -> String {
    let floor = expanded(&with("labels: []\n")).nodes;
    assert!(target >= floor, "{target} < {floor}");
    with(&format!(
        "labels:\n{}",
        "- x\n".repeat((target - floor) as usize)
    ))
}

/// An ordinary task whose scalars add up to exactly `target` bytes as expanded: 64 copies
/// of one 65,000-byte scalar (one anchor and 63 aliases) and a filler for the rest.
fn doc_with_scalar_bytes(target: u64) -> String {
    let floor = expanded(&doc_with_scalar_bytes_filled("")).bytes;
    assert!(target >= floor, "{target} < {floor}");
    doc_with_scalar_bytes_filled(&"f".repeat((target - floor) as usize))
}

fn doc_with_scalar_bytes_filled(filler: &str) -> String {
    format!(
        "{BASE}extra: &d {}\nlabels: [{}]\nfeedback: '{filler}'\n",
        "y".repeat(65_000),
        vec!["*d"; 63].join(", ")
    )
}

/// As `doc_with_scalar_bytes`, with the filler made of two-byte characters (`é`), so a
/// limit counted in characters would see half the bytes.
fn doc_with_multibyte_scalar_bytes(target: u64) -> String {
    let floor = expanded(&doc_with_scalar_bytes_filled("")).bytes;
    assert!(target >= floor, "{target} < {floor}");
    let rest = target - floor;
    // One ASCII byte when the remainder is odd, then pairs.
    let filler = format!(
        "{}{}",
        "f".repeat((rest % 2) as usize),
        "é".repeat((rest / 2) as usize)
    );
    doc_with_scalar_bytes_filled(&filler)
}

/// `n` alias events of one short scalar.
fn doc_with_aliases(n: usize) -> String {
    with(&format!(
        "extra: &d x\nlabels: [{}]\n",
        vec!["*d"; n].join(", ")
    ))
}

/// A task nested `depth` collections deep under one extra key.
fn doc_with_depth(depth: u64) -> String {
    let d = depth as usize - 1; // the root mapping is the first level
    with(&format!("extra: {}0{}\n", "[".repeat(d), "]".repeat(d)))
}

/// A task padded with a trailing comment to exactly `total` source bytes.
fn doc_with_bytes(total: usize) -> String {
    let mut text = BASE.to_owned();
    text.push_str(&"#".repeat(total - text.len()));
    text
}

/// A document of 64 tagged copies of one node: a definition and 63 aliases, each carrying a
/// verbatim tag of exactly `per_copy` UTF-8 bytes, so the expanded tag bytes are
/// `64 * per_copy`; `extra` adds one more tagged scalar of the three-byte tag `!ab`.
fn doc_with_tag_bytes(per_copy: usize, extra: bool) -> String {
    let tag = format!("t:{}", "x".repeat(per_copy - 2));
    let mut text = with(&format!(
        "extra: &t !<{tag}> v\nlabels: [{}]\n",
        vec!["*t"; 63].join(", ")
    ));
    if extra {
        text.push_str("more: !ab y\n");
    }
    text
}

// ---------------------------------------------------------------------------------------
// Ordinary documents from the repository's writer.

fn writer_tasks() -> Vec<(&'static str, Task)> {
    let base = |id: &str| Task {
        id: id.into(),
        title: "Plain".into(),
        description: "A tiny inert task.".into(),
        status: TaskStatus::Todo,
        priority: 2,
        assignee: None,
        labels: vec![],
        depends_on: vec![],
        created_at: "2025-01-01T00:00:00.000Z".into(),
        updated_at: "2025-01-01T00:00:00.000Z".into(),
        attempts: 0,
        max_attempts: 3,
        workspace_mode: None,
        workspace: None,
        proof: None,
        review_criteria: None,
        review_results: None,
        scope: None,
        feedback: None,
        goal_id: None,
        attachments: None,
    };
    let mut tricky = base("tsk_tricky");
    tricky.title = "yes: no # not a comment".into();
    // Long, multi-line, quoted, a timestamp-looking line, and non-ASCII: the writer must
    // choose a block, folded or quoted style, and every reader must give the text back.
    tricky.description = "line one\n  indented: 'single' \"double\"\n2025-01-01\n0x1F\n~\n\
        naïve – ✓ \u{1F600}\n"
        .to_owned()
        + &"long words ".repeat(40);
    tricky.labels = vec!["yes".into(), "null".into(), "1e3".into(), "a: b".into()];
    let mut rich = base("tsk_rich");
    rich.status = TaskStatus::InProgress;
    rich.assignee = Some("agt_example".into());
    rich.labels = vec!["autonomous".into(), "p1".into()];
    rich.depends_on = vec!["tsk_plain".into(), "tsk_tricky".into()];
    rich.workspace_mode = Some(WorkspaceMode::Worktree);
    rich.scope = Some(vec!["src/**".into(), "docs/*.md".into()]);
    rich.feedback = Some("Needs a second look.".into());
    rich.goal_id = Some("goal_example".into());
    rich.attachments = Some(vec!["notes.txt".into()]);
    vec![
        ("tsk_plain", base("tsk_plain")),
        ("tsk_tricky", tricky),
        ("tsk_rich", rich),
    ]
}

/// The writer's bytes for `task`, made in a private directory.
async fn written(task: &Task) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(format!("{}.yml", task.id));
    write_yaml(&file, task).await.unwrap();
    fs::read(file).unwrap()
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/f2_decoder")
}

/// Rewrites the committed fixtures from the writer. Not a check: run it by hand with
/// `F2_DECODER_FIXTURES=1 cargo test -p orch-infra --test f2_decoder_contract -- --ignored
/// regenerate`, and record the new checksums in `PROVENANCE.md`.
#[tokio::test]
#[ignore = "rewrites the committed fixtures; run by hand, see its comment"]
async fn regenerate_writer_fixtures() {
    if std::env::var_os("F2_DECODER_FIXTURES").is_none() {
        return;
    }
    fs::create_dir_all(fixtures()).unwrap();
    for (name, task) in writer_tasks() {
        fs::write(fixtures().join(format!("{name}.yml")), written(&task).await).unwrap();
    }
}

fn sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

// =======================================================================================
// BASELINE AND AMENDED: ordinary documents.

#[tokio::test]
async fn a_writer_task_round_trips_through_the_shared_reader() {
    for (name, task) in writer_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(format!("{name}.yml"));
        write_yaml(&file, &task).await.unwrap();
        let back: Task = read_yaml(&file).await.unwrap().unwrap();
        assert_eq!(back, task, "{name}");
    }
}

#[tokio::test]
async fn a_writer_task_is_read_to_the_same_value_by_the_shared_and_strict_readers() {
    for (name, task) in writer_tasks() {
        let bytes = written(&task).await;
        let shared = run(Path3::Shared, &bytes).await;
        let strict = run(Path3::Strict, &bytes).await;
        assert!(
            shared.accepted && strict.accepted,
            "{name}: {shared:?} {strict:?}"
        );
        assert_eq!(shared.value, strict.value, "{name}");
        let typed: Task = serde_json::from_value(strict.value.unwrap()).unwrap();
        assert_eq!(typed, task, "{name}");
    }
}

#[tokio::test]
async fn the_importer_accepts_every_writer_task() {
    for (name, task) in writer_tasks() {
        let found = importer(&written(&task).await, &format!("tasks/{name}.yml")).await;
        assert!(found.accepted, "{name}: {found:?}");
    }
}

#[tokio::test]
async fn the_committed_fixtures_read_to_what_the_writer_writes_today() {
    for (name, task) in writer_tasks() {
        let committed = fs::read(fixtures().join(format!("{name}.yml"))).unwrap();
        let now = written(&task).await;
        // Emitted bytes are not contract (the writer's own comment); the value is.
        for path in [Path3::Shared, Path3::Strict] {
            let (a, b) = (run(path, &committed).await, run(path, &now).await);
            assert!(a.accepted && b.accepted, "{name} {path:?}");
            assert_eq!(a.value, b.value, "{name} {path:?}");
        }
        let found = importer(&committed, &format!("tasks/{name}.yml")).await;
        assert!(found.accepted, "{name}: {found:?}");
    }
}

#[test]
fn the_committed_fixtures_match_their_recorded_checksums() {
    let sums = fs::read_to_string(fixtures().join("SHA256SUMS")).unwrap();
    let mut seen = 0;
    for line in sums.lines().filter(|l| !l.trim().is_empty()) {
        let (digest, name) = line.split_once("  ").unwrap();
        let bytes = fs::read(fixtures().join(name)).unwrap();
        assert_eq!(sha256(&bytes), digest, "{name}");
        seen += 1;
    }
    assert_eq!(seen, writer_tasks().len());
}

#[tokio::test]
async fn the_repository_review_pair_example_reads_to_the_same_value_on_the_shared_and_strict_readers()
 {
    // The shipped example the spec names for acceptance: every YAML file, read as the
    // repository carries it. Read-only: the files are never written or moved.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/org-templates");
    let mut seen = 0;
    for dir in ["review-pair", "review-pair/agents", "mutations"] {
        for entry in fs::read_dir(root.join(dir)).unwrap() {
            let file = entry.unwrap().path();
            if !matches!(
                file.extension().and_then(|e| e.to_str()),
                Some("yml" | "yaml")
            ) {
                continue;
            }
            let bytes = fs::read(&file).unwrap();
            let (shared, strict) = (
                run(Path3::Shared, &bytes).await,
                run(Path3::Strict, &bytes).await,
            );
            let name = file.file_name().unwrap().to_string_lossy().into_owned();
            assert!(
                shared.accepted && strict.accepted,
                "{name}: {shared:?} {strict:?}"
            );
            assert_eq!(shared.value, strict.value, "{name}");
            seen += 1;
        }
    }
    assert!(seen >= 5, "{seen} example documents");
}

#[tokio::test]
async fn a_document_reads_alike_on_every_path_whatever_its_line_endings() {
    let lf = "id: tsk_a\ntitle: t\ndescription: |\n  one\n  two\nstatus: todo\npriority: 1\n\
        labels: [a,\n  b]\ncreated_at: '2025-01-01T00:00:00.000Z'\n\
        updated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n";
    let reference = run(Path3::Strict, lf.as_bytes()).await.value.unwrap();
    for ending in contract::LINE_ENDINGS {
        let text = lf.replace('\n', ending);
        for (path, out) in all(text.as_bytes()).await {
            assert!(out.accepted, "{ending:?} {path:?}: {out:?}");
            if path != Path3::Importer {
                assert_eq!(out.value.as_ref(), Some(&reference), "{ending:?} {path:?}");
            }
        }
    }
}

#[tokio::test]
async fn a_leading_bom_never_changes_what_a_document_says() {
    // One key, several keys, and a sequence: the baseline reads the first and fails the
    // others with a misleading "more than one document", so this holds either way: the
    // document reads as it would without the BOM, or the path refuses it.
    for text in ["a: 1\n", "a: 1\nb: 2\n", "- 1\n- 2\n"] {
        let plain = run(Path3::Strict, text.as_bytes()).await.value.unwrap();
        let bom = [b"\xEF\xBB\xBF".as_slice(), text.as_bytes()].concat();
        for path in [Path3::Shared, Path3::Strict] {
            let out = run(path, &bom).await;
            assert!(
                !out.accepted || out.value.as_ref() == Some(&plain),
                "{text:?} {path:?}: {out:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_percent_yaml_directive_is_still_read() {
    let text = "%YAML 1.1\n---\na: 1\n";
    for path in [Path3::Shared, Path3::Strict] {
        let out = run(path, text.as_bytes()).await;
        assert!(out.accepted, "{path:?}: {out:?}");
    }
}

#[tokio::test]
async fn an_unknown_directive_is_refused_on_every_path() {
    for (path, out) in all(b"%FOO bar\n---\na: 1\n").await {
        assert!(!out.accepted, "{path:?}");
    }
}

#[tokio::test]
async fn anchor_names_inside_the_documented_alphabet_are_read() {
    for name in ["a", "A9", "a-1_B", "1", "0-0", "_", "-x"] {
        let text = format!("a: &{name} 1\nb: *{name}\n");
        for path in [Path3::Shared, Path3::Strict] {
            let out = run(path, text.as_bytes()).await;
            assert!(out.accepted, "{name:?} {path:?}: {out:?}");
            assert_eq!(out.value.unwrap(), serde_json::json!({"a": 1, "b": 1}));
        }
    }
}

#[tokio::test]
async fn anchor_names_outside_the_documented_alphabet_are_refused_on_every_path() {
    // `.` `:` and non-ASCII letters, in the anchor and in the alias, in block context. The baseline refuses
    // them too, as a parse error; this holds before and after the amendment.
    for name in ["a.b", "a:b", "é", "a😀", "日本", "a/b", "a+b"] {
        let text = format!("a: &{name} 1\nb: *{name}\n");
        for (path, out) in all(text.as_bytes()).await {
            assert!(!out.accepted, "{name:?} {path:?}: {out:?}");
        }
    }
}

#[tokio::test]
async fn a_bom_inside_a_document_is_refused_and_never_blamed_on_a_second_document() {
    let text = "a: 1\n\u{feff}b: 2\n";
    for path in [Path3::Shared, Path3::Strict] {
        let out = run(path, text.as_bytes()).await;
        assert!(!out.accepted, "{path:?}: {out:?}");
        assert!(
            !out.text.contains("more than one document"),
            "{path:?} blames a second document: {}",
            out.text
        );
    }
}

#[tokio::test]
async fn a_block_scalar_may_still_hold_a_percent_tag_line_as_indented_text() {
    // The refusal is for a line that starts with the directive, not a value that mentions it.
    let text = with("extra: |\n  %TAG !e! tag:example.com,2000:\n");
    for path in [Path3::Shared, Path3::Strict] {
        let out = run(path, text.as_bytes()).await;
        assert!(out.accepted, "{path:?}: {out:?}");
    }
    assert!(run(Path3::Importer, text.as_bytes()).await.accepted);
}

#[tokio::test]
async fn the_bom_counts_toward_the_source_byte_limit() {
    // One BOM plus a one-key document padded to the limit: three bytes of the 1 MiB are the BOM.
    let pad = |total: usize| {
        let mut text = b"a: 1\n".to_vec();
        text.resize(total - contract::BOM.len(), b'#');
        [contract::BOM, &text].concat()
    };
    let at = pad(contract::BYTES);
    let over = pad(contract::BYTES + 1);
    assert_eq!(
        (at.len(), over.len()),
        (contract::BYTES, contract::BYTES + 1)
    );
    for path in [Path3::Shared, Path3::Strict] {
        assert!(run(path, &at).await.accepted, "at {path:?}");
        assert!(!run(path, &over).await.accepted, "over {path:?}");
    }
    assert!(importer(&at, "config.yml").await.accepted);
    let out = importer(&over, "config.yml").await;
    assert!(out.refused_by(Path3::Importer, "bytes"), "{out:?}");
}

#[tokio::test]
async fn a_percent_tag_line_inside_a_quoted_scalar_is_data_not_a_directive() {
    // A root-level double-quoted scalar whose continuation line starts with the directive
    // text. A check that looked at line starts alone would refuse it; it is scalar data.
    let text = "\"first\n%TAG !e! x\nlast\"\n";
    for path in [Path3::Shared, Path3::Strict] {
        let out = run(path, text.as_bytes()).await;
        assert!(out.accepted, "{path:?}: {out:?}");
        assert_eq!(out.value, Some(serde_json::json!("first %TAG !e! x last")));
    }
    let imp = run(Path3::Importer, text.as_bytes()).await;
    assert_ne!(
        imp.rule.as_deref(),
        Some(contract::RULE_DIRECTIVE),
        "{imp:?}"
    );
}

// =======================================================================================
// BASELINE AND AMENDED: each budget below, at and above its limit, on each path that has
// it. The limits are the real ones: the documents are generated, so none is large to keep.

#[tokio::test]
async fn source_bytes_are_accepted_at_the_limit_and_refused_one_over_on_every_path() {
    let at = doc_with_bytes(contract::BYTES);
    let over = doc_with_bytes(contract::BYTES + 1);
    let below = doc_with_bytes(contract::BYTES - 1);
    for (path, out) in all(below.as_bytes()).await {
        assert!(out.accepted, "below {path:?}: {out:?}");
    }
    for (path, out) in all(at.as_bytes()).await {
        assert!(out.accepted, "at {path:?}: {out:?}");
    }
    for (path, out) in all(over.as_bytes()).await {
        assert!(out.refused_by(path, "bytes"), "over {path:?}: {out:?}");
        if path == Path3::Importer {
            assert_eq!(out.limit, Some(contract::BYTES as u64));
        }
    }
}

#[tokio::test]
async fn expanded_nodes_are_accepted_at_the_limit_and_refused_one_over_on_every_path() {
    for (what, target, accept) in [
        ("below", contract::NODES - 1, true),
        ("at", contract::NODES, true),
        ("over", contract::NODES + 1, false),
    ] {
        let text = doc_with_nodes(target);
        assert_eq!(expanded(&text).nodes, target);
        assert!(text.len() < contract::BYTES, "{} bytes", text.len());
        for (path, out) in all(text.as_bytes()).await {
            if accept {
                assert!(out.accepted, "{what} {path:?}: {out:?}");
            } else {
                assert!(
                    out.refused_by(path, "expanded_nodes"),
                    "{what} {path:?}: {out:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn mapping_keys_and_aliased_values_count_as_nodes_on_every_path() {
    // 99,999 key/value pairs plus the root is 199,999 nodes; one more pair is 200,001.
    let pairs = |n: usize, tail: &str| {
        let mut text = BASE.to_owned();
        text.push_str("extra:\n");
        for i in 0..n {
            // k + four base-26 letters: unique, never a number or a boolean, ten bytes a pair.
            let key: String = (0..4)
                .rev()
                .map(|d| (b'a' + (i / 26usize.pow(d) % 26) as u8) as char)
                .collect();
            text.push_str(&format!(" k{key}: 0\n"));
        }
        text.push_str(tail);
        text
    };
    // base 18 + extra key 1 + mapping 1 + root 1 = 21 nodes of overhead, the rest in pairs.
    let at = pairs(((contract::NODES - 21) / 2) as usize, "");
    let over = pairs(((contract::NODES - 21) / 2) as usize + 1, "");
    assert!(expanded(&at).nodes <= contract::NODES && expanded(&over).nodes > contract::NODES);
    assert!(over.len() < contract::BYTES, "{}", over.len());
    for (path, out) in all(at.as_bytes()).await {
        assert!(out.accepted, "at {path:?}: {out:?}");
    }
    for (path, out) in all(over.as_bytes()).await {
        assert!(
            out.refused_by(path, "expanded_nodes"),
            "over {path:?}: {out:?}"
        );
    }
}

#[tokio::test]
async fn aliases_are_accepted_at_the_limit_and_refused_one_over_on_every_path() {
    for (what, n, accept) in [
        ("below", contract::ALIASES - 1, true),
        ("at", contract::ALIASES, true),
        ("over", contract::ALIASES + 1, false),
    ] {
        for (path, out) in all(doc_with_aliases(n as usize).as_bytes()).await {
            if accept {
                assert!(out.accepted, "{what} {path:?}: {out:?}");
            } else {
                assert!(out.refused_by(path, "aliases"), "{what} {path:?}: {out:?}");
            }
        }
    }
}

#[tokio::test]
async fn an_alias_bomb_is_refused_on_every_path_before_it_is_built() {
    // 2^30 expanded nodes from thirty levels; the count passes the budget long before it wraps.
    let mut text = "a0: &a0 [x]\n".to_owned();
    for k in 1..=30 {
        text.push_str(&format!("a{k}: &a{k} [*a{}, *a{}]\n", k - 1, k - 1));
    }
    let text = with(&text);
    for (path, out) in all(text.as_bytes()).await {
        assert!(out.refused_by(path, "expanded_nodes"), "{path:?}: {out:?}");
    }
}

#[tokio::test]
async fn depth_is_accepted_at_the_limit_and_refused_one_over_on_the_strict_and_importer_paths() {
    for path in [Path3::Strict, Path3::Importer] {
        let at = run(path, doc_with_depth(contract::DEPTH_STRICT).as_bytes()).await;
        assert!(at.accepted, "at {path:?}: {at:?}");
        let over = run(path, doc_with_depth(contract::DEPTH_STRICT + 1).as_bytes()).await;
        assert!(over.refused_by(path, "depth"), "over {path:?}: {over:?}");
        if path == Path3::Importer {
            assert_eq!(over.limit, Some(contract::DEPTH_STRICT));
        }
    }
}

#[tokio::test]
async fn depth_is_accepted_at_the_shared_limit_and_refused_one_over() {
    let at = run(
        Path3::Shared,
        doc_with_depth(contract::DEPTH_SHARED).as_bytes(),
    )
    .await;
    assert!(at.accepted, "at: {at:?}");
    let over = run(
        Path3::Shared,
        doc_with_depth(contract::DEPTH_SHARED + 1).as_bytes(),
    )
    .await;
    assert!(!over.accepted, "over: {over:?}");
}

#[tokio::test]
async fn the_depth_bomb_is_refused_on_every_path_without_overflowing_the_stack() {
    let bomb = with(&format!(
        "extra: {}0{}\n",
        "[".repeat(20_000),
        "]".repeat(20_000)
    ));
    // Small stack: refusing must not recurse on the input's own nesting.
    let found = std::thread::Builder::new()
        .stack_size(512 * 1024)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async { all(bomb.as_bytes()).await })
        })
        .unwrap()
        .join()
        .unwrap();
    for (path, out) in found {
        assert!(!out.accepted, "{path:?}");
        if path == Path3::Importer {
            assert_eq!(out.rule.as_deref(), Some("depth"));
        }
    }
}

#[tokio::test]
async fn expanded_scalar_bytes_are_accepted_at_the_limit_and_refused_one_over_by_the_importer() {
    for (what, target, accept) in [
        ("below", contract::SCALAR_BYTES - 1, true),
        ("at", contract::SCALAR_BYTES, true),
        ("over", contract::SCALAR_BYTES + 1, false),
    ] {
        let text = doc_with_scalar_bytes(target);
        assert_eq!(expanded(&text).bytes, target);
        let out = run(Path3::Importer, text.as_bytes()).await;
        if accept {
            assert!(out.accepted, "{what}: {out:?}");
        } else {
            assert!(
                out.refused_by(Path3::Importer, "expanded_bytes"),
                "{what}: {out:?}"
            );
            assert_eq!(out.limit, Some(contract::SCALAR_BYTES));
        }
    }
}

#[tokio::test]
async fn expanded_scalar_bytes_are_utf8_bytes_not_characters_on_the_importer() {
    let limit = contract::SCALAR_BYTES;
    let at = doc_with_multibyte_scalar_bytes(limit);
    let over = doc_with_multibyte_scalar_bytes(limit + 2);
    assert!(at.chars().count() < at.len());
    assert!(run(Path3::Importer, at.as_bytes()).await.accepted);
    let out = run(Path3::Importer, over.as_bytes()).await;
    assert!(out.refused_by(Path3::Importer, "expanded_bytes"), "{out:?}");
}

// =======================================================================================
// BASELINE AND AMENDED: the importer stays stricter than the shared reader. Each document
// below is read by the shared reader and refused by the importer, under its own rule, with
// the notice that it is stricter than 1.0.

#[tokio::test]
async fn the_importer_stays_stricter_than_the_shared_reader_on_depth_tags_and_scalar_bytes() {
    let cases = [
        ("depth", doc_with_depth(contract::DEPTH_STRICT + 1)),
        ("tag", with("extra: !!str x\n")),
        (
            "expanded_bytes",
            doc_with_scalar_bytes(contract::SCALAR_BYTES + 1),
        ),
    ];
    for (rule, text) in cases {
        // The shared reader has no tag refusal and a depth limit above the importer's, so it
        // reads these two. Its scalar-byte limit is the amendment's to set (contract tests).
        let shared = run(Path3::Shared, text.as_bytes()).await;
        if rule == "tag" || rule == "depth" {
            assert!(shared.accepted, "{rule}: shared: {shared:?}");
        }
        let imp = run(Path3::Importer, text.as_bytes()).await;
        assert!(imp.refused_by(Path3::Importer, rule), "{rule}: {imp:?}");
        assert!(
            imp.text.contains("stricter than the 1.0 reader"),
            "{rule}: {}",
            imp.text
        );
    }
}

#[tokio::test]
async fn a_tag_of_any_kind_is_refused_by_the_importer_and_the_strict_reader() {
    for tag in [
        "!custom",
        "!!str",
        "!!binary",
        "!",
        "!<tag:example.com,2000:x>",
    ] {
        let text = with(&format!("extra: {tag} abc\n"));
        let strict = run(Path3::Strict, text.as_bytes()).await;
        assert!(!strict.accepted, "{tag}: {strict:?}");
        let imp = run(Path3::Importer, text.as_bytes()).await;
        assert!(imp.refused_by(Path3::Importer, "tag"), "{tag}: {imp:?}");
    }
}

#[tokio::test]
async fn a_second_document_is_refused_by_the_strict_reader_and_the_importer() {
    for (path, out) in all(format!("{BASE}---\nid: tsk_b\n").as_bytes()).await {
        assert!(!out.accepted, "{path:?}");
        if path == Path3::Importer {
            assert_eq!(out.rule.as_deref(), Some("documents"));
        }
    }
}

// =======================================================================================
// BASELINE AND AMENDED: repeated anchors, the name map's reset, and what a refusal says.

#[tokio::test]
async fn a_repeated_anchor_name_is_refused_on_every_path() {
    let text = with("a1: &x 1\na2: &x 2\n");
    for (path, out) in all(text.as_bytes()).await {
        assert!(out.refused_by(path, "anchor_repeat"), "{path:?}: {out:?}");
    }
}

fn faults(text: &str) -> Vec<Result<Option<String>, AnchorFault>> {
    let mut names = AnchorNames::new(text);
    let mut out = Vec::new();
    for ev in Parser::new_from_str(text) {
        let (ev, span) = ev.unwrap();
        let r = names.observe(&ev, span).map(|n| n.map(str::to_owned));
        let stop = r.is_err();
        out.push(r);
        if stop {
            break;
        }
    }
    out
}

#[test]
fn the_name_map_starts_empty_in_each_document() {
    // The same name in two documents is not a repeat; in one document it is.
    let two = faults("a: &x 1\n---\nb: &x 2\n");
    assert!(two.iter().all(Result::is_ok), "{two:?}");
    assert_eq!(
        two.iter()
            .filter(|r| matches!(r, Ok(Some(n)) if n == "x"))
            .count(),
        2
    );
    let one = faults("a: &x 1\nb: &x 2\n");
    assert!(
        matches!(one.last(), Some(Err(AnchorFault::Repeated { .. }))),
        "{one:?}"
    );
}

#[test]
fn names_defined_in_an_earlier_document_are_free_again_in_the_next() {
    // The first document defines many names; the second reuses two of them and one new one.
    let first: String = (0..50).map(|i| format!("k{i}: &n{i} {i}\n")).collect();
    let text = format!("{first}---\na: &n3 1\nb: &n7 2\nc: &fresh 3\n");
    let found = faults(&text);
    assert!(found.iter().all(Result::is_ok), "{found:?}");
}

#[tokio::test]
async fn a_refusal_quotes_no_more_of_a_long_anchor_name_than_its_cut() {
    let marker = "SECRETMARKER";
    let long = format!("{marker}{}TAIL", "n".repeat(200));
    let text = with(&format!("a1: &{long} 1\na2: &{long} 2\n"));
    for (path, out) in all(text.as_bytes()).await {
        assert!(!out.accepted, "{path:?}");
        assert!(
            !out.text.contains("TAIL"),
            "{path:?} quotes past its cut: {}",
            out.text
        );
        assert!(out.text.len() < 500, "{path:?}: {} bytes", out.text.len());
        if path == Path3::Importer {
            // The importer's findings carry counts and rule names, never document text.
            assert!(!out.text.contains(marker), "{}", out.text);
        }
    }
}

// =======================================================================================
// CONTRACT (fail on the baseline): behaviour the amendment adds.

#[tokio::test]
async fn a_line_initial_percent_tag_directive_is_refused_on_every_path_even_when_unused() {
    for text in [
        "%TAG !e! tag:example.com,2000:\n---\na: 1\n",
        "%TAG !e! tag:example.com,2000:\n%TAG !f! tag:example.com,2001:\n---\na: 1\n",
        "%YAML 1.1\n%TAG !e! tag:example.com,2000:\n---\na: 1\n",
    ] {
        for (path, out) in all(text.as_bytes()).await {
            assert!(
                out.refused_by(path, contract::RULE_DIRECTIVE),
                "{text:?} {path:?}: {out:?}"
            );
            if path != Path3::Importer {
                assert!(
                    out.text.to_lowercase().contains(contract::WORD_DIRECTIVE),
                    "{}",
                    out.text
                );
            }
        }
    }
}

#[tokio::test]
async fn a_percent_tag_directive_is_refused_before_either_parser_reads_the_rest() {
    // Garbage after the directive: a path that parsed first would report a parse error, and
    // the importer would name rule "unreadable". Only a check before parsing names the directive.
    let text = "%TAG !e! tag:example.com,2000:\n---\n{{{ [ : \u{0}\n";
    for (path, out) in all(text.as_bytes()).await {
        assert!(
            out.refused_by(path, contract::RULE_DIRECTIVE),
            "{path:?}: {out:?}"
        );
    }
}

#[tokio::test]
async fn a_name_outside_the_alphabet_is_refused_for_its_name_not_as_a_parse_error() {
    for name in ["a.b", "a:b", "é", "a😀"] {
        let text = with(&format!("a1: &{name} 1\na2: *{name}\n"));
        for (path, out) in all(text.as_bytes()).await {
            assert!(
                out.refused_by(path, contract::RULE_ANCHOR_NAME),
                "{name:?} {path:?}: {out:?}"
            );
            if path != Path3::Importer {
                assert!(
                    out.text.to_lowercase().contains(contract::WORD_ANCHOR_NAME),
                    "{}",
                    out.text
                );
            }
        }
    }
}

#[tokio::test]
async fn expanded_scalar_bytes_are_accepted_at_the_limit_and_refused_one_over_by_the_shared_and_strict_readers()
 {
    for (what, target, accept) in [
        ("below", contract::SCALAR_BYTES - 1, true),
        ("at", contract::SCALAR_BYTES, true),
        ("over", contract::SCALAR_BYTES + 1, false),
    ] {
        let text = doc_with_scalar_bytes(target);
        assert_eq!(expanded(&text).bytes, target);
        for path in [Path3::Shared, Path3::Strict] {
            let out = run(path, text.as_bytes()).await;
            assert_eq!(out.accepted, accept, "{what} {path:?}: {out:?}");
        }
    }
}

#[tokio::test]
async fn expanded_scalar_bytes_count_aliased_mapping_keys_like_values() {
    // The same 65,000-byte scalar, anchored once and then used as the KEY of 63 one-pair
    // mappings: the keys' bytes are part of the sum exactly as values' are.
    let head = |filler: &str| {
        format!(
            "{BASE}extra: &d {}\nlabels: []\npairs: [{}]\nfeedback: '{filler}'\n",
            "y".repeat(65_000),
            vec!["{*d : 0}"; 63].join(", ")
        )
    };
    let floor = expanded(&head("")).bytes;
    let at = head(&"f".repeat((contract::SCALAR_BYTES - floor) as usize));
    let over = head(&"f".repeat((contract::SCALAR_BYTES + 1 - floor) as usize));
    assert_eq!(expanded(&at).bytes, contract::SCALAR_BYTES);
    for path in [Path3::Shared, Path3::Strict] {
        let out = run(path, at.as_bytes()).await;
        assert!(out.accepted, "at {path:?}: {out:?}");
        let out = run(path, over.as_bytes()).await;
        assert!(!out.accepted, "over {path:?}: {out:?}");
    }
}

#[tokio::test]
async fn tag_bytes_are_accepted_at_the_limit_and_refused_one_over_by_the_shared_reader() {
    let per_copy = (contract::TAG_BYTES_SHARED / 64) as usize;
    let below = run(
        Path3::Shared,
        doc_with_tag_bytes(per_copy - 1, false).as_bytes(),
    )
    .await;
    assert!(below.accepted, "below: {below:?}");
    let at = run(
        Path3::Shared,
        doc_with_tag_bytes(per_copy, false).as_bytes(),
    )
    .await;
    assert!(at.accepted, "at: {at:?}");
    // Three bytes over, from one more tagged scalar.
    let over = run(Path3::Shared, doc_with_tag_bytes(per_copy, true).as_bytes()).await;
    assert!(!over.accepted, "over: {over:?}");
}

#[tokio::test]
async fn a_tag_budget_refusal_names_the_tag_budget() {
    // Twice the ceiling in one document: refused for its tags, not for some later error.
    let out = run(Path3::Shared, doc_with_tag_bytes(131_072, false).as_bytes()).await;
    assert!(
        !out.accepted && out.text.to_lowercase().contains(contract::WORD_TAG_BYTES),
        "{out:?}"
    );
    assert!(out.text.len() < 500, "{} bytes", out.text.len());
    assert!(
        !out.text.contains("xxxxxxxx"),
        "quotes the tag: {}",
        out.text
    );
}

#[tokio::test]
async fn a_leading_bom_is_one_column_of_the_first_line_on_every_path() {
    // 1.0 reads the mark as one column of the first line: a block collection that opens there
    // and continues at column 0 dedents and is refused, and `---` after the mark is no marker.
    // Every path refuses these as 1.0 does.
    for text in ["a: 1\nb: 2\n", "- 1\n- 2\n", "---\na: 1\nb: 2\n"] {
        let bom = [contract::BOM, text.as_bytes()].concat();
        assert!(serde_yaml_ng::from_slice::<serde_yaml_ng::Value>(&bom).is_err());
        for path in ALL_PATHS {
            let out = run(path, &bom).await;
            assert!(!out.accepted, "{text:?} {path:?}: {out:?}");
        }
    }
    // The mark alone on its line reads as without the mark.
    for text in ["\na: 1\nb: 2\n", "\n---\na: 1\nb: 2\n"] {
        let plain = run(Path3::Strict, text.as_bytes()).await.value.unwrap();
        let bom = [contract::BOM, text.as_bytes()].concat();
        assert!(serde_yaml_ng::from_slice::<serde_yaml_ng::Value>(&bom).is_ok());
        for path in [Path3::Shared, Path3::Strict] {
            let out = run(path, &bom).await;
            assert!(
                out.accepted && out.value.as_ref() == Some(&plain),
                "{text:?} {path:?}: {out:?}"
            );
        }
    }
    let refused = [contract::BOM, BASE.as_bytes()].concat();
    let imp = run(Path3::Importer, &refused).await;
    assert!(!imp.accepted, "{imp:?}");
    let task = [contract::BOM, b"\n", BASE.as_bytes()].concat();
    let imp = run(Path3::Importer, &task).await;
    assert!(imp.accepted, "{imp:?}");
}

#[tokio::test]
async fn a_leading_bom_does_not_hide_a_percent_tag_directive() {
    let text = [
        contract::BOM,
        b"%TAG !e! tag:example.com,2000:\n---\na: 1\n",
    ]
    .concat();
    for (path, out) in all(&text).await {
        assert!(
            out.refused_by(path, contract::RULE_DIRECTIVE),
            "{path:?}: {out:?}"
        );
    }
}

#[tokio::test]
async fn a_colon_in_a_flow_context_anchor_name_is_not_read_as_a_shorter_name() {
    // The baseline's shared reader accepts this and reads `&a` followed by `:b 1`: a key-less
    // pair whose value is "b 1", and an alias `*a` followed by `:b`. The name the guard
    // lexes (`a:b`) and the name the decoder takes (`a`) disagree. Under the contract the
    // name is the whole run of name characters and a run with a `:` is refused as a name.
    let text = "[&a:b 1, *a:b]\n";
    for path in [Path3::Shared, Path3::Strict] {
        let out = run(path, text.as_bytes()).await;
        assert!(!out.accepted, "{path:?}: {out:?}");
        assert!(
            out.text.to_lowercase().contains(contract::WORD_ANCHOR_NAME),
            "{path:?}: {}",
            out.text
        );
    }
}

#[tokio::test]
async fn expanded_scalar_bytes_are_utf8_bytes_not_characters_on_the_shared_and_strict_readers() {
    let limit = contract::SCALAR_BYTES;
    let at = doc_with_multibyte_scalar_bytes(limit);
    let over = doc_with_multibyte_scalar_bytes(limit + 2);
    for path in [Path3::Shared, Path3::Strict] {
        assert!(run(path, at.as_bytes()).await.accepted, "at {path:?}");
        let out = run(path, over.as_bytes()).await;
        assert!(!out.accepted, "over {path:?}: {out:?}");
    }
}

#[tokio::test]
async fn newline_only_writer_tasks_preserve_values_on_every_reader() {
    let mut template = writer_tasks().remove(0).1;
    template.id = "tsk_a".into();
    for text in ["\n", "\n\n", "\n\n\n"] {
        for title in [false, true] {
            let mut task = template.clone();
            if title {
                task.title = text.into();
            } else {
                task.description = text.into();
            }
            let bytes = written(&task).await;
            let legacy: Task = serde_yaml_ng::from_slice(&bytes).unwrap();
            assert_eq!(legacy, task);
            for path in [Path3::Shared, Path3::Strict] {
                let found = run(path, &bytes).await;
                assert!(found.accepted, "{path:?} {text:?}: {found:?}");
                let back: Task = serde_json::from_value(found.value.unwrap()).unwrap();
                assert_eq!(back, task, "{path:?} {text:?}");
            }
            let found = importer(&bytes, "tasks/tsk_a.yml").await;
            assert!(found.accepted, "{text:?} title={title}: {found:?}");
        }
    }
}
