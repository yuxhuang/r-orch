//! E47: raw NEL (U+0085), LS (U+2028) and PS (U+2029) in 1.0 YAML source, against the 1.0
//! reader, on every path that reads a document through the safe event parser.
//!
//! libyaml ends a line at LF, CR, NEL, LS and PS; `saphyr-parser` ends it at LF and CR only.
//! The contract these tests hold:
//!
//! * **NEL** is read as the LF it is to libyaml, on the shared, strict, importer and
//!   organization paths. A fixture with a raw NEL reads exactly as its LF twin, the 1.0
//!   reader reads the two alike, and so no path accepts a NEL document with a value the 1.0
//!   reader did not give it.
//! * **LS and PS** have no source rewrite that reproduces libyaml (it keeps them as text but
//!   also ends a plain scalar, drops the blanks beside them, ends a block-scalar line and
//!   forbids them in an implicit key). The importer refuses a document that holds either, with
//!   the rule `line_break`. The shared, strict and organization readers are not changed here.
//!
//! "Agreement" below is the 1.0 reader's own outcome: its value (after merge keys), or a
//! refusal. A path may refuse more than 1.0 (a stricter reader, or a safe-parser refusal
//! 1.0 does not make); it may never accept a document 1.0 refused, or accept it with
//! another value. The documents are invented here from a template, never read from a project.
//! Nothing here starts a daemon or an agent, or reads the home directory.

use orch_core::definition_yaml::{
    canonical_line_breaks, has_line_separator, parse_definition_yaml_bytes, parse_yaml_bytes,
};
use orch_domain::task::{Task, TaskStatus};
use orch_infra::import::preflight::{Options, SystemProbe, preflight};
use orch_infra::storage::fs_utils::write_yaml;
use orch_infra::storage::org_templates::parse_document;
use serde_json::Value as Json;
use std::path::Path;
use std::sync::Arc;

const NEL: &str = "\u{85}";
const LS: &str = "\u{2028}";
const PS: &str = "\u{2029}";
const BREAKS: [(&str, &str); 3] = [("NEL", NEL), ("LS", LS), ("PS", PS)];

// ---------------------------------------------------------------------------------------
// The 1.0 reader, and the four paths.

/// What a reader made of a document. Two refusals are the same outcome whatever they say: the
/// words differ by path, and by which pass of a path made the refusal.
#[derive(Debug, Clone)]
enum Outcome {
    Value(Json),
    Refused,
}
impl PartialEq for Outcome {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Value(a), Self::Value(b)) => a == b,
            (Self::Refused, Self::Refused) => true,
            _ => false,
        }
    }
}

/// What 1.0 made of `text`: its value, merge keys resolved, as JSON; or a refusal. A value
/// JSON cannot hold (a non-string key, a tag) is reported as the refusal that the JSON
/// conversion is, so the comparison is only ever made between JSON values.
fn legacy(text: &str) -> Outcome {
    let parsed = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text)
        .map_err(|e| e.to_string())
        .and_then(|mut v| {
            v.apply_merge().map_err(|e| e.to_string())?;
            Ok(v)
        });
    match parsed {
        Ok(v) => match serde_json::to_value(&v) {
            Ok(j) => Outcome::Value(j),
            Err(_) => Outcome::Refused,
        },
        Err(_) => Outcome::Refused,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reader {
    Shared,
    Strict,
    Organization,
}
const READERS: [Reader; 3] = [Reader::Shared, Reader::Strict, Reader::Organization];

/// `bytes` through one reader. The importer is not among them: its whole-source check wants
/// a task or a config and reports a rule, so it is held separately by [`importer_rule`], and its
/// decode is read back by the unit tests in `import/document.rs`.
async fn shared(bytes: &[u8]) -> Outcome {
    match parse_yaml_bytes(Path::new("doc.yml"), bytes).await {
        Ok(v) => serde_json::to_value(&v).map_or_else(|_| Outcome::Refused, Outcome::Value),
        Err(_) => Outcome::Refused,
    }
}

async fn read(reader: Reader, bytes: &[u8]) -> Outcome {
    let path = Path::new("doc.yml");
    match reader {
        Reader::Shared => shared(bytes).await,
        Reader::Strict => match parse_definition_yaml_bytes(path, bytes).await {
            Ok(v) => Outcome::Value(v),
            Err(_) => Outcome::Refused,
        },
        Reader::Organization => match parse_document(path, bytes).await {
            Ok(v) => Outcome::Value(v),
            Err(_) => Outcome::Refused,
        },
    }
}

/// `bytes` as the only file of a one-file source: what the importer's whole-source check
/// refused it with (rule, limit, observed), or `None` if it passed.
async fn importer_rule(bytes: &[u8]) -> Option<(String, u64, u64)> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(".orchestry/tasks/tsk_a.yml");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, bytes).unwrap();
    let report = preflight(
        dir.path().to_owned(),
        Options::default(),
        Arc::new(SystemProbe),
    )
    .await
    .unwrap();
    let report = serde_json::to_value(&report).unwrap();
    let first = report["refusals"]["listed"]
        .as_array()
        .unwrap()
        .first()?
        .clone();
    Some((
        first["rule"].as_str().unwrap().to_owned(),
        first["limit"].as_u64().unwrap_or(0),
        first["observed"].as_str().map_or(0, |n| n.parse().unwrap()),
    ))
}

// ---------------------------------------------------------------------------------------
// The matrix: scalar style x key or value x where the break stands. `{B}` is the break.

fn matrix() -> Vec<(String, String)> {
    let mut t: Vec<(String, String)> = Vec::new();
    let mut add = |name: String, text: String| t.push((name, text));
    for (q, style) in [("'", "single"), ("\"", "double")] {
        // value
        add(
            format!("{style}.value.middle"),
            format!("k: {q}a{{B}}b{q}\n"),
        );
        add(
            format!("{style}.value.start"),
            format!("k: {q}{{B}}ab{q}\n"),
        );
        add(format!("{style}.value.end"), format!("k: {q}ab{{B}}{q}\n"));
        add(format!("{style}.value.alone"), format!("k: {q}{{B}}{q}\n"));
        add(
            format!("{style}.value.blank_after"),
            format!("k: {q}a{{B}} b{q}\n"),
        );
        add(
            format!("{style}.value.blank_before"),
            format!("k: {q}a {{B}}b{q}\n"),
        );
        add(
            format!("{style}.value.line_start"),
            format!("k: {q}a\n  {{B}}b{q}\n"),
        );
        add(
            format!("{style}.value.line_end"),
            format!("k: {q}a{{B}}\n  b{q}\n"),
        );
        add(
            format!("{style}.value.own_line"),
            format!("k: {q}a\n  {{B}}\n  b{q}\n"),
        );
        add(
            format!("{style}.value.own_line_col0"),
            format!("k: {q}a\n{{B}}\n  b{q}\n"),
        );
        add(
            format!("{style}.value.in_sequence"),
            format!("- {q}a{{B}}b{q}\n"),
        );
        add(
            format!("{style}.value.in_flow"),
            format!("k: [{q}a{{B}}b{q}, c]\n"),
        );
        // key
        add(format!("{style}.key.middle"), format!("{q}a{{B}}b{q}: v\n"));
        add(format!("{style}.key.start"), format!("{q}{{B}}ab{q}: v\n"));
        add(format!("{style}.key.end"), format!("{q}ab{{B}}{q}: v\n"));
        add(
            format!("{style}.key.blank_after"),
            format!("{q}a{{B}} b{q}: v\n"),
        );
        add(
            format!("{style}.key.explicit_multiline"),
            format!("? {q}a{{B}}\n  b{q}\n: v\n"),
        );
        add(
            format!("{style}.key.in_flow"),
            format!("{{{q}a{{B}}b{q}: 1}}\n"),
        );
    }
    add("plain.value.middle".into(), "k: a{B}b\n".into());
    add("plain.value.start".into(), "k: {B}ab\n".into());
    add("plain.value.end".into(), "k: ab{B}\n".into());
    add("plain.value.alone".into(), "k: {B}\n".into());
    add("plain.value.blank_after".into(), "k: a{B} b\n".into());
    add("plain.value.blank_before".into(), "k: a {B}b\n".into());
    add("plain.value.line_start".into(), "k: a\n  {B}b\n".into());
    add("plain.value.line_end".into(), "k: a{B}\n  b\n".into());
    add("plain.value.own_line".into(), "k: a\n  {B}\n  b\n".into());
    add(
        "plain.value.own_line_col0".into(),
        "k: a\n{B}\n  b\n".into(),
    );
    add("plain.value.in_sequence".into(), "- a{B}b\n".into());
    add("plain.value.in_flow".into(), "k: [a{B}b, c]\n".into());
    add("plain.value.number".into(), "k: 1{B}2\n".into());
    add("plain.key.middle".into(), "a{B}b: v\n".into());
    add("plain.key.start".into(), "{B}ab: v\n".into());
    add("plain.key.end".into(), "ab{B}: v\n".into());
    add("plain.key.blank_after".into(), "a{B} b: v\n".into());
    add(
        "plain.key.explicit_multiline".into(),
        "? a{B}\n  b\n: v\n".into(),
    );
    add("plain.key.in_flow".into(), "{a{B}b: 1}\n".into());
    for (c, style) in [("|", "literal"), (">", "folded")] {
        add(
            format!("{style}.value.middle"),
            format!("k: {c}\n  a{{B}}b\n"),
        );
        add(
            format!("{style}.value.start"),
            format!("k: {c}\n  {{B}}ab\n"),
        );
        add(format!("{style}.value.end"), format!("k: {c}\n  ab{{B}}\n"));
        add(
            format!("{style}.value.own_line"),
            format!("k: {c}\n  a\n  {{B}}\n  b\n"),
        );
        add(
            format!("{style}.value.line_start_col0"),
            format!("k: {c}\n  a\n{{B}}  b\n"),
        );
        add(
            format!("{style}.value.blank_after"),
            format!("k: {c}\n  a{{B}} b\n"),
        );
        add(
            format!("{style}.value.blank_before"),
            format!("k: {c}\n  a {{B}}b\n"),
        );
        add(
            format!("{style}.value.more_indented"),
            format!("k: {c}\n  a\n   {{B}}b\n"),
        );
        add(
            format!("{style}.value.keep"),
            format!("k: {c}+\n  a{{B}}\n\n"),
        );
        add(
            format!("{style}.value.strip"),
            format!("k: {c}-\n  a{{B}}\n"),
        );
        add(
            format!("{style}.value.first_line"),
            format!("k: {c}\n{{B}}  a\n"),
        );
        add(
            format!("{style}.value.after_header"),
            format!("k: {c}{{B}}  a\n"),
        );
        add(
            format!("{style}.value.header_comment"),
            format!("k: {c} # c{{B}}  a\n"),
        );
        add(
            format!("{style}.value.in_sequence"),
            format!("- {c}\n  a{{B}}b\n"),
        );
        add(
            format!("{style}.key.middle"),
            format!("? {c}\n  a{{B}}b\n: v\n"),
        );
        add(
            format!("{style}.key.start"),
            format!("? {c}\n  {{B}}ab\n: v\n"),
        );
        add(
            format!("{style}.key.end"),
            format!("? {c}\n  ab{{B}}\n: v\n"),
        );
    }
    // Where no scalar is: structure, comments, directives, properties.
    add("structure.after_colon".into(), "k:{B}v\n".into());
    add("structure.between_pairs".into(), "a: 1{B}b: 2\n".into());
    add("structure.after_value".into(), "a: 1 {B}\nb: 2\n".into());
    add("structure.comment_end".into(), "a: 1 # c{B}b: 2\n".into());
    add("structure.comment_start".into(), "# c{B}d\na: 1\n".into());
    add("structure.leading".into(), "{B}a: 1\n".into());
    add("structure.blank_line".into(), "a: 1\n{B}\nb: 2\n".into());
    add("structure.trailing".into(), "a: 1\n{B}".into());
    add(
        "structure.after_document_start".into(),
        "---{B}a: 1\n".into(),
    );
    add(
        "structure.directive".into(),
        "%YAML 1.1{B}---\na: 1\n".into(),
    );
    add("structure.indent".into(), "a:\n  b: 1{B}  c: 2\n".into());
    add("structure.in_flow_sequence".into(), "a: [1,{B}2]\n".into());
    add(
        "structure.in_flow_mapping".into(),
        "a: {b: 1,{B}c: 2}\n".into(),
    );
    add("structure.anchor".into(), "a: &x{B}1\nb: *x\n".into());
    add("structure.tag".into(), "a: !!str{B}1\n".into());
    add("structure.after_dash".into(), "-{B}a\n".into());
    add("structure.nested_sequence".into(), "- - a{B}  - b\n".into());
    add(
        "structure.escaped_line_break".into(),
        "k: \"a\\{B}  b\"\n".into(),
    );
    add(
        "structure.merge_key".into(),
        "a: &x\n  p: 1{B}  q: 2\nb:\n  <<: *x\n".into(),
    );
    // Line-break neighbours: a CR before a NEL is a break of its own, and CRLF stays one.
    add("neighbour.cr_before".into(), "k: 'a\r{B}b'\n".into());
    add("neighbour.crlf_before".into(), "k: 'a\r\n{B}b'\n".into());
    add("neighbour.lf_after".into(), "k: 'a{B}\nb'\n".into());
    add("neighbour.crlf_after".into(), "k: 'a{B}\r\nb'\n".into());
    add("neighbour.two".into(), "k: 'a{B}{B}b'\n".into());
    add("neighbour.cr_run".into(), "k: 'a\r\r{B}b'\n".into());
    t
}

fn fixtures() -> Vec<(String, &'static str, String)> {
    let mut out = Vec::new();
    for (name, template) in matrix() {
        for (label, b) in BREAKS {
            out.push((format!("{name}.{label}"), label, template.replace("{B}", b)));
        }
    }
    out
}

// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn a_raw_nel_reads_as_the_lf_it_is_to_the_1_0_reader_on_every_path() {
    // How each read ended against the 1.0 reader: the same value, both refused, refused where
    // 1.0 read (a stricter path), accepted where 1.0 refused or read another value (`gaps`).
    let (mut same, mut both_refused, mut stricter) = (0, 0, 0);
    let mut per_reader = std::collections::BTreeMap::<String, [usize; 3]>::new();
    let mut shared_stricter = Vec::new();
    let mut gaps = Vec::new();
    for (name, _, text) in fixtures().into_iter().filter(|f| f.1 == "NEL") {
        let twin = canonical_line_breaks(&text).into_owned();
        assert!(!twin.contains(NEL), "{name}");
        // To 1.0 a NEL is a line break like LF: the two documents read alike.
        let old = legacy(&text);
        assert_eq!(old, legacy(&twin), "1.0 reads {name} unlike its LF twin");
        // The importer's whole-source check reads the NEL as LF too: it neither refuses the
        // document for the NEL nor answers differently than for the twin.
        let imported = importer_rule(text.as_bytes()).await;
        assert_eq!(imported, importer_rule(twin.as_bytes()).await, "{name}");
        assert_ne!(
            imported.map(|r| r.0).as_deref(),
            Some("line_break"),
            "{name}"
        );
        for reader in READERS {
            let got = read(reader, text.as_bytes()).await;
            // The safe parser sees the NEL as the LF twin and nothing else. (The organization
            // reader's own preliminary walk still reads the raw text, outside this change; it
            // can only refuse a NEL document that its twin reads, never accept more.)
            if reader == Reader::Organization {
                if got != read(reader, twin.as_bytes()).await {
                    assert!(matches!(got, Outcome::Refused), "{reader:?} {name}");
                }
            } else {
                assert_eq!(
                    got,
                    read(reader, twin.as_bytes()).await,
                    "{reader:?} reads {name} unlike its LF twin"
                );
            }
            let counts = per_reader.entry(format!("{reader:?}")).or_default();
            match (&got, &old) {
                (Outcome::Value(_), Outcome::Value(_)) if got == old => {
                    same += 1;
                    counts[0] += 1;
                }
                (Outcome::Refused, Outcome::Refused) => {
                    both_refused += 1;
                    counts[1] += 1;
                }
                (Outcome::Refused, Outcome::Value(_)) => {
                    stricter += 1;
                    counts[2] += 1;
                    if reader == Reader::Shared {
                        shared_stricter.push(name.clone());
                    }
                }
                _ => gaps.push(format!("{reader:?} {name}")),
            }
        }
    }
    eprintln!(
        "NEL matrix: {} reads: {same} same value, {both_refused} both refused, \
         {stricter} refused where 1.0 read, {} accepted where 1.0 refused",
        same + both_refused + stricter + gaps.len(),
        gaps.len()
    );
    eprintln!("per reader [same, both refused, stricter]: {per_reader:?}");
    eprintln!("shared reader refused where 1.0 read: {shared_stricter:?}");
    // The matrix is not vacuous: a third of the reads give 1.0's value.
    assert!(
        same * 3 > same + both_refused + stricter + gaps.len(),
        "{same}"
    );
    // The only fixtures that read with another value than 1.0 gave them are a quoted or plain
    // key inside a flow mapping that stands across a line break. They are not a NEL matter:
    // the LF twin of each reads the same way, where 1.0 refuses (a simple key may not span
    // lines) and the safe parser accepts. Nothing else in the matrix differs, so the NEL
    // contract above ("reads as its twin") is exact; closing the LF gap is outside this change.
    let flow_keys: Vec<String> = ["single", "double", "plain"]
        .iter()
        .flat_map(|style| {
            ["Shared", "Strict", "Organization"]
                .map(|reader| format!("{reader} {style}.key.in_flow.NEL"))
                .to_vec()
        })
        .collect();
    gaps.sort();
    let mut flow_keys = flow_keys;
    flow_keys.sort();
    assert_eq!(gaps, flow_keys);
}

#[tokio::test]
async fn the_importer_refuses_a_raw_ls_or_ps_wherever_it_stands() {
    let mut refused = 0;
    for (name, _, text) in fixtures().into_iter().filter(|f| f.1 != "NEL") {
        let rule = importer_rule(text.as_bytes()).await;
        assert_eq!(
            rule,
            Some(("line_break".to_owned(), 0, 1)),
            "the importer must refuse {name}"
        );
        refused += 1;
    }
    assert_eq!(refused, matrix().len() * 2);
}

#[tokio::test]
async fn the_refusal_names_the_rule_and_says_it_is_stricter_without_echoing_the_document() {
    let report = {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(".orchestry/tasks/tsk_a.yml");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, "k: 'private-marker\u{2028}more'\n").unwrap();
        let report = preflight(
            dir.path().to_owned(),
            Options::default(),
            Arc::new(SystemProbe),
        )
        .await
        .unwrap();
        serde_json::to_value(&report).unwrap()
    };
    let text = report.to_string();
    let first = &report["refusals"]["listed"][0];
    assert_eq!(first["rule"], "line_break");
    assert!(
        first["detail"]
            .as_str()
            .unwrap()
            .contains("stricter than the 1.0 reader"),
        "{first}"
    );
    assert!(!text.contains("private-marker"), "{text}");
}

#[tokio::test]
async fn a_document_without_ls_or_ps_is_not_touched_by_the_rewrite() {
    // The common case: no NEL means the same borrowed text, CR and CRLF included.
    for text in ["k: v\n", "k: 'a\r\nb'\n", "k: a\rb\n", "a: 1\r\n\r\n", ""] {
        assert!(matches!(
            canonical_line_breaks(text),
            std::borrow::Cow::Borrowed(t) if t == text
        ));
        assert!(!has_line_separator(text));
    }
    assert!(has_line_separator("a\u{2028}b") && has_line_separator("a\u{2029}b"));
    assert!(!has_line_separator("a\u{85}b"));
}

#[test]
fn the_rewrite_keeps_every_break_and_never_joins_one() {
    // One character in, one character out; CR NEL stays two breaks; a real CRLF stays one.
    let cases = [
        ("a\u{85}b", "a\nb"),
        ("a\r\u{85}b", "a\n\nb"),
        ("a\r\r\u{85}b", "a\n\n\nb"),
        ("a\r\nb\u{85}", "a\r\nb\n"),
        ("a\u{85}\r\nb", "a\n\r\nb"),
        ("a\r\u{85}\nb", "a\n\n\nb"),
        ("\u{85}\u{85}", "\n\n"),
        ("a\rb\u{85}", "a\nb\n"),
    ];
    for (input, want) in cases {
        let got = canonical_line_breaks(input);
        assert_eq!(got, want, "{input:?}");
        assert_eq!(got.chars().count(), input.chars().count(), "{input:?}");
        assert!(got.len() <= input.len(), "{input:?}");
    }
    // An escape is two ASCII characters, not a break: scalar data written as `\N` is kept.
    assert_eq!(canonical_line_breaks("\"a\\Nb\"\u{85}"), "\"a\\Nb\"\n");
}

// ---------------------------------------------------------------------------------------
// Ordinary fixtures: what the 1.0 writer produces for strings that hold these characters.

fn task_with(description: &str, title: &str) -> Task {
    Task {
        id: "tsk_a".into(),
        title: title.into(),
        description: description.into(),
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
    }
}

/// Bytes of the task file as the repository's own writer wrote them.
async fn written(task: &Task) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("task.yml");
    write_yaml(&path, task).await.unwrap();
    std::fs::read(&path).unwrap()
}

#[tokio::test]
async fn files_the_writer_made_read_back_whole_or_are_refused_by_the_importer() {
    let shapes = [
        "alpha{B}beta",
        "{B}alpha",
        "alpha{B}",
        "{B}",
        "alpha {B}beta",
        "alpha{B} beta",
        "alpha\n{B}beta",
        "alpha{B}\nbeta",
        "alpha\nbeta{B}gamma",
        "alpha{B}{B}beta",
        "- alpha{B}beta: gamma",
    ];
    let mut read_back = 0;
    let mut refused = 0;
    for (label, b) in BREAKS {
        for shape in shapes {
            let text = shape.replace("{B}", b);
            // The same characters in a description and in a title, so a block and a
            // single-line form are both made by the writer.
            let task = task_with(&text, &text);
            let bytes = written(&task).await;
            let source = std::str::from_utf8(&bytes).unwrap();
            let old: Task = serde_yaml_ng::from_str(source).unwrap();
            assert_eq!(
                old, task,
                "1.0 does not read its own file back ({label} {shape:?})"
            );
            match importer_rule(&bytes).await {
                None => {
                    // Accepted: the importer's value is the 1.0 value.
                    let value = read(Reader::Shared, &bytes).await;
                    assert_eq!(value, legacy(source), "{label} {shape:?}");
                    read_back += 1;
                }
                Some(rule) => {
                    // Refused: only a raw LS or PS the writer left in the file is refused.
                    assert_eq!(rule, ("line_break".to_owned(), 0, 1), "{label} {shape:?}");
                    assert!(has_line_separator(source), "{label} {shape:?}");
                    assert_ne!(label, "NEL", "{shape:?}: the writer escapes a NEL");
                    refused += 1;
                }
            }
        }
    }
    eprintln!("writer fixtures: {read_back} read back, {refused} refused");
    // The writer escapes every NEL (`\N`), so all of those import; it leaves a raw LS or PS in
    // a single-quoted or block form, and those are the refusals this task exists to make.
    assert!(read_back >= shapes.len());
    assert!(refused > 0);
}

#[tokio::test]
async fn an_escaped_break_is_data_and_imports_as_1_0_reads_it() {
    for (label, b) in BREAKS {
        let escape = match label {
            "NEL" => "\\N",
            "LS" => "\\L",
            _ => "\\P",
        };
        let text = format!("k: \"a{escape}b\"\n");
        // (A bare mapping is not a task, so the importer's type check says so; its YAML check,
        // which is what this is about, does not refuse it.)
        let rule = importer_rule(text.as_bytes()).await.map(|r| r.0);
        assert_ne!(rule.as_deref(), Some("line_break"), "{label}");
        assert_ne!(rule.as_deref(), Some("parse"), "{label}");
        let value = read(Reader::Shared, text.as_bytes()).await;
        assert_eq!(value, legacy(&text), "{label}");
        assert_eq!(
            value,
            Outcome::Value(serde_json::json!({"k": format!("a{b}b")}))
        );
    }
}

// ---------------------------------------------------------------------------------------
// Seeded generation: the two equalities the NEL contract rests on, over many documents.

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn pick<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }
}

const SOUP: [&str; 44] = [
    "a",
    "b",
    "1",
    " ",
    "  ",
    "\t",
    "\n",
    "\n",
    "\r",
    "\r\n",
    NEL,
    NEL,
    NEL,
    ":",
    ": ",
    "- ",
    "? ",
    "'",
    "\"",
    "\\",
    "|",
    ">",
    "|-",
    ">+",
    "#",
    " #",
    "&x",
    "*x",
    "!!str ",
    "---",
    "...",
    "%YAML 1.1",
    "%TAG",
    "[",
    "]",
    "{",
    "}",
    ",",
    "~",
    "true",
    "<<",
    "\\N",
    "k: ",
    "\n  ",
];

/// A document shaped like YAML: a few entries, each a key and a value in a random style, with
/// a NEL where a break, a blank or a character may be.
fn shaped(rng: &mut Rng) -> String {
    let piece = |rng: &mut Rng| {
        rng.pick(&[
            "a", "b c", " ", "\n  ", "\n", "\r\n", NEL, NEL, "x:", "#", "-",
        ])
    };
    let mut out = String::new();
    for _ in 0..1 + rng.below(3) {
        let key = match rng.below(3) {
            0 => "k".to_owned(),
            1 => format!("'{}'", piece(rng)),
            _ => format!("\"{}\"", piece(rng)),
        };
        out.push_str(&key);
        out.push_str(rng.pick(&[": ", ":", ": ", ":\n  "]));
        let body: String = (0..1 + rng.below(4)).map(|_| piece(rng)).collect();
        match rng.below(6) {
            0 => out.push_str(&format!("'{body}'")),
            1 => out.push_str(&format!("\"{body}\"")),
            2 => out.push_str(&body),
            3 => out.push_str(&format!("|\n  {body}")),
            4 => out.push_str(&format!(">-\n  {body}")),
            _ => out.push_str(&format!("[{body}, c]")),
        }
        out.push_str(rng.pick(&["\n", "\n", NEL, "\r\n", " # c\n"]));
    }
    out
}

#[tokio::test]
async fn generated_documents_with_a_nel_read_as_their_lf_twin_in_the_1_0_reader_and_every_path() {
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let mut documents = 0;
    let mut valued = 0;
    for round in 0..6_000 {
        let text = if round % 2 == 0 {
            let n = 3 + rng.below(14);
            (0..n)
                .map(|_| SOUP[rng.below(SOUP.len())])
                .collect::<String>()
        } else {
            shaped(&mut rng)
        };
        if !text.contains(NEL) {
            continue;
        }
        documents += 1;
        let twin = canonical_line_breaks(&text).into_owned();
        let old = legacy(&text);
        assert_eq!(old, legacy(&twin), "1.0 reads {text:?} unlike its LF twin");
        for reader in [Reader::Shared, Reader::Strict, Reader::Organization] {
            let got = read(reader, text.as_bytes()).await;
            let from_twin = read(reader, twin.as_bytes()).await;
            if reader == Reader::Organization && got != from_twin {
                // Its own preliminary walk reads the raw text (see the matrix test).
                assert!(matches!(got, Outcome::Refused), "{text:?}");
            } else {
                assert_eq!(
                    got, from_twin,
                    "{reader:?} reads {text:?} unlike its LF twin"
                );
            }
            if matches!(got, Outcome::Value(_)) && got == old {
                valued += 1;
            }
        }
    }
    assert!(documents > 2_000, "{documents}");
    assert!(valued > 100, "{valued}");
}
