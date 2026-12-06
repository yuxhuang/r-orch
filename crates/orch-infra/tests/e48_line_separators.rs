//! E48: raw LS (U+2028) and PS (U+2029) on the ordinary readers, against the 1.0 reader (libyaml).
//!
//! The shared, strict and organization readers read an LS or PS that stands inside a quoted or
//! block scalar value as libyaml reads it, or refuse the document with the named rule
//! `line_break`; the importer keeps refusing every raw LS and PS with the same rule. This file is
//! the differential harness for that contract:
//!
//! * the corpus is the 179 synthetic templates of the E47 measurement: 160 documents (the 114
//!   matrix cases, the whitespace-only literals, multiline flow keys, document edges, a byte-order
//!   mark, escapes, CR neighbours) and the 19 task shapes the repository's own `write_yaml` is
//!   given, each with a raw NEL, LS and PS and, as the control, LF;
//! * every document is read by libyaml (`serde_yaml_ng`, with merge keys) and by each reader, and
//!   each pair is put in one class: **same** value, **both refused**, **stricter** (refused where 1.0
//!   read), **lax** (read where 1.0 refused) or **different** (another value);
//! * with `E48_OUT=<file>` the harness writes one tab-separated row per document and reader, with
//!   the input, 1.0's outcome, the reader's outcome and class, and whether a refusal names
//!   `line_break`;
//! * a deterministic soak (`E48_SOAK=<rounds per template>`, default 8; `E48_SOAK_OUT=<file>` dumps
//!   each document) draws every `{B}` of every template from LS, PS, NEL, LF, CRLF and CR;
//! * no difference is waived because the same kind exists elsewhere: a reader that reads where 1.0
//!   refuses, or reads another value, must be exactly one signed Q2 shape (a whitespace-only block
//!   or a multiline flow key), proved path by path: each differing YAML path is a whitespace-only
//!   block of that document, and the control (an ordinary letter for each LS and PS) differs at the
//!   same paths ([`assert_q2_whole`]);
//! * the readers' live-byte accounting (E26) is tested through the three real entry points, each
//!   tight to the byte, with the capacities and lifetimes of every term.
//!
//! Nothing here reads a project, starts a daemon or an agent, or touches the home directory.

use orch_core::definition_yaml::{
    SeparatorLedger, SeparatorTerm, YamlLimits, canonical_line_breaks, has_line_separator,
    parse_definition_yaml_bytes, parse_definition_yaml_bytes_scratch, parse_yaml_bytes,
    parse_yaml_bytes_scratch,
};
use orch_domain::task::{Task, TaskStatus};
use orch_infra::import::preflight::{Options, SystemProbe, preflight};
use orch_infra::storage::fs_utils::write_yaml;
use orch_infra::storage::org_templates::{parse_document, parse_document_scratch};
use serde_json::Value as Json;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

const NEL: &str = "\u{85}";
const LS: &str = "\u{2028}";
const PS: &str = "\u{2029}";
const LF: &str = "\n";

/// What a reader made of a document: its value, or that it refused (and whether it said so with
/// the named rule).
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Value(Json),
    Refused { named: bool },
}

impl Outcome {
    fn render(&self) -> String {
        match self {
            Outcome::Value(v) => format!("V:{}", esc(&v.to_string())),
            Outcome::Refused { named: true } => "R:line_break".into(),
            Outcome::Refused { named: false } => "R".into(),
        }
    }
}

fn esc(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '\n' => "\\n".to_string(),
            '\r' => "\\r".to_string(),
            '\t' => "\\t".to_string(),
            '\\' => "\\\\".to_string(),
            c if (c as u32) < 0x20
                || (0x7f..0x100).contains(&(c as u32))
                || c == '\u{2028}'
                || c == '\u{2029}' =>
            {
                format!("\\u{{{:x}}}", c as u32)
            }
            c => c.to_string(),
        })
        .collect()
}

/// 1.0's reading of `text`: its value with merge keys resolved, as JSON; or a refusal. The text
/// is read as it is, a leading byte-order mark included: libyaml does not drop the mark, it counts
/// it as one column of the first line (E63), so a block collection that opens on that line and
/// goes on at column 0 is refused. Deleting the mark here would read another document.
fn legacy(text: &str) -> Outcome {
    let parsed = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).and_then(|mut v| {
        v.apply_merge()?;
        Ok(v)
    });
    match parsed.ok().and_then(|v| serde_json::to_value(&v).ok()) {
        Some(json) => Outcome::Value(json),
        None => Outcome::Refused { named: false },
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Reader {
    Shared,
    Strict,
    Organization,
}
const READERS: [Reader; 3] = [Reader::Shared, Reader::Strict, Reader::Organization];

impl Reader {
    fn label(self) -> &'static str {
        match self {
            Reader::Shared => "shared",
            Reader::Strict => "strict",
            Reader::Organization => "organization",
        }
    }
}

fn names_the_rule(message: &str) -> bool {
    message.contains("line_break")
}

async fn read(reader: Reader, bytes: &[u8]) -> Outcome {
    let path = Path::new("doc.yml");
    let refused = |message: String| Outcome::Refused {
        named: names_the_rule(&message),
    };
    match reader {
        Reader::Shared => match parse_yaml_bytes(path, bytes).await {
            Ok(v) => {
                serde_json::to_value(&v).map_or(Outcome::Refused { named: false }, Outcome::Value)
            }
            Err(e) => refused(format!("{e:#}")),
        },
        Reader::Strict => match parse_definition_yaml_bytes(path, bytes).await {
            Ok(v) => Outcome::Value(v),
            Err(e) => refused(format!("{e:#}")),
        },
        Reader::Organization => match parse_document(path, bytes).await {
            Ok(v) => Outcome::Value(v),
            Err(e) => refused(format!("{e:#}")),
        },
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Same,
    BothRefused,
    Stricter,
    Lax,
    Different,
}

impl Class {
    fn of(want: &Outcome, got: &Outcome) -> Class {
        match (want, got) {
            (Outcome::Value(a), Outcome::Value(b)) if a == b => Class::Same,
            (Outcome::Refused { .. }, Outcome::Refused { .. }) => Class::BothRefused,
            (Outcome::Value(_), Outcome::Refused { .. }) => Class::Stricter,
            (Outcome::Refused { .. }, Outcome::Value(_)) => Class::Lax,
            _ => Class::Different,
        }
    }

    fn label(self) -> &'static str {
        match self {
            Class::Same => "same",
            Class::BothRefused => "both_refused",
            Class::Stricter => "stricter",
            Class::Lax => "lax",
            Class::Different => "different",
        }
    }
}

/// A path into a document's value, as a JSON pointer: `/k/0/j`. A document that is one scalar is `""`.
fn pointer(parent: &str, step: &str) -> String {
    format!("{parent}/{}", step.replace('~', "~0").replace('/', "~1"))
}

/// The signed Q2 difference (owner ruling of 4 December 2026, R-3): a whitespace-only block scalar,
/// which the safe parser reads as `"\n"` and libyaml as `""`. The **paths** of the leaves that
/// differ in that way, in order, if **every** difference between the two values is one, with the rest
/// of the two values equal; `None` if any other difference is there (a value, a type, a shape, a key,
/// the reverse direction). Equal values give no paths.
fn q2_whitespace_only_blocks(want: &Json, got: &Json) -> Option<Vec<String>> {
    fn walk(path: &str, want: &Json, got: &Json, found: &mut Vec<String>) -> Option<()> {
        match (want, got) {
            (Json::String(a), Json::String(b)) if a.is_empty() && b == "\n" => {
                found.push(path.to_owned());
                Some(())
            }
            (Json::Array(a), Json::Array(b)) if a.len() == b.len() => a
                .iter()
                .zip(b)
                .enumerate()
                .try_for_each(|(at, (a, b))| walk(&pointer(path, &at.to_string()), a, b, found)),
            (Json::Object(a), Json::Object(b)) if a.len() == b.len() => a
                .iter()
                .try_for_each(|(key, a)| walk(&pointer(path, key), a, b.get(key)?, found)),
            (a, b) => (a == b).then_some(()),
        }
    }
    let mut found = Vec::new();
    walk("", want, got, &mut found)?;
    Some(found)
}

/// One open collection on the way through a document's events.
enum Open {
    Map {
        path: String,
        key: Option<String>,
        expecting_key: bool,
    },
    Seq {
        path: String,
        next: usize,
    },
}

/// Where the next node of the events stands: the path of a value, or a mapping key.
enum Slot {
    Key,
    Value(String),
}

fn next_slot(open: &mut [Open]) -> Slot {
    match open.last_mut() {
        None => Slot::Value(String::new()),
        Some(Open::Seq { path, next }) => {
            *next += 1;
            Slot::Value(pointer(path, &(*next - 1).to_string()))
        }
        Some(Open::Map {
            path,
            key,
            expecting_key,
        }) => {
            if std::mem::replace(expecting_key, !*expecting_key) {
                Slot::Key
            } else {
                Slot::Value(pointer(path, &key.take().expect("a key came first")))
            }
        }
    }
}

/// The paths of the whitespace-only block scalars of `doc`, read from the safe parser's own events
/// on the document as it stands: a literal or folded scalar whose source is its header and then only
/// blanks and line breaks, and whose value the safe parser reads as `"\n"`. Paths are of the value
/// the readers build (a mapping key's step is its text; a sequence's is its index). Panics on a
/// document the safe parser refuses or one whose keys are not scalars: the generated documents are
/// neither. (The same helpers are in orch-core's `line_separator_tests`.)
fn whitespace_only_block_paths(doc: &str) -> Vec<String> {
    // The text the readers' parsers see: a raw NEL is the LF libyaml reads it as, and a leading
    // mark is the one column it takes on the first line (the readers put a space where it stood;
    // they do not delete it, which would move the first line one column left and read `BOM--- |`
    // as the start of a document rather than the plain string it is).
    let canonical = canonical_line_breaks(doc);
    let body = match canonical.strip_prefix('\u{feff}') {
        Some(rest) => format!(" {rest}"),
        None => canonical.into_owned(),
    };
    block_paths_in(&body, doc)
}

/// [`whitespace_only_block_paths`] on `body`, the text the parser is given (`doc` only names the
/// document in a panic).
fn block_paths_in(body: &str, doc: &str) -> Vec<String> {
    use saphyr_parser::{Event, Parser, ScalarStyle};
    let mut offsets: Vec<usize> = body.char_indices().map(|(at, _)| at).collect();
    offsets.push(body.len());
    let mut open: Vec<Open> = Vec::new();
    let mut found = Vec::new();
    for event in Parser::new_from_str(body) {
        let (event, span) = event.unwrap_or_else(|e| panic!("{doc:?}: {e}"));
        match event {
            Event::MappingStart(..) | Event::SequenceStart(..) => {
                let Slot::Value(path) = next_slot(&mut open) else {
                    panic!("{doc:?}: a key that is a collection");
                };
                open.push(if matches!(event, Event::MappingStart(..)) {
                    Open::Map {
                        path,
                        key: None,
                        expecting_key: true,
                    }
                } else {
                    Open::Seq { path, next: 0 }
                });
            }
            Event::MappingEnd | Event::SequenceEnd => {
                open.pop();
            }
            Event::Alias(_) => {
                assert!(
                    matches!(next_slot(&mut open), Slot::Value(_)),
                    "{doc:?}: a key that is an alias"
                );
            }
            Event::Scalar(value, style, ..) => match next_slot(&mut open) {
                Slot::Key => {
                    if let Some(Open::Map { key, .. }) = open.last_mut() {
                        *key = Some(value.to_string());
                    }
                }
                Slot::Value(path) => {
                    if !matches!(style, ScalarStyle::Literal | ScalarStyle::Folded) || value != "\n"
                    {
                        continue;
                    }
                    let source = &body[offsets[span.start.index()]..offsets[span.end.index()]];
                    let whitespace_after_header = source.starts_with(['|', '>'])
                        && source
                            .split_once(['\n', '\r'])
                            .is_some_and(|(_, rest)| rest.chars().all(|c| " \t\r\n".contains(c)));
                    if whitespace_after_header {
                        found.push(path);
                    }
                }
            },
            _ => {}
        }
    }
    found
}

/// A reader outcome that reads where 1.0 refuses or reads another value is proved to be one signed
/// Q2 shape and nothing else: every difference from 1.0 is a leaf at which 1.0 reads `""` and the
/// reader `"\n"`, each of those paths is the path of a whitespace-only block scalar of the document
/// (from the safe parser's own events, not a block somewhere else in it), and the control (the same
/// document with a letter for every LS and PS, which no separator can have caused a difference in)
/// differs from 1.0 at exactly the same paths.
fn assert_q2_whole(
    reader: Reader,
    text: &str,
    want: &Outcome,
    got: &Outcome,
    control_want: &Outcome,
    control_got: &Outcome,
) {
    let (Outcome::Value(w), Outcome::Value(g)) = (want, got) else {
        panic!("{}: not a Q2 shape: {:?}", reader.label(), esc(text));
    };
    let paths = q2_whitespace_only_blocks(w, g)
        .filter(|paths| !paths.is_empty())
        .unwrap_or_else(|| {
            panic!(
                "{}: more than Q2 differs: {:?}\n  1.0 {}\n  got {}",
                reader.label(),
                esc(text),
                want.render(),
                got.render()
            )
        });
    let blocks = whitespace_only_block_paths(text);
    for path in &paths {
        assert!(
            blocks.contains(path),
            "{}: {path} is not a whitespace-only block ({blocks:?}): {:?}",
            reader.label(),
            esc(text)
        );
    }
    let (Outcome::Value(cw), Outcome::Value(cg)) = (control_want, control_got) else {
        panic!(
            "{}: the control is not read: {:?}",
            reader.label(),
            esc(text)
        );
    };
    assert_eq!(
        q2_whitespace_only_blocks(cw, cg),
        Some(paths),
        "{:?}",
        esc(text)
    );
}

/// The importer's rule for `bytes` as the only file of a one-file source: `(rule, limit, observed)`,
/// or `None` if it passed.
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

// ---------------------------------------------------------------------------------------------
// The corpus: `{B}` is where the break stands.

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

fn extras() -> Vec<(String, String)> {
    let mut t = Vec::new();
    let mut add = |n: &str, s: &str| t.push((n.to_string(), s.to_string()));
    // whitespace-only literals and folded, with the break as content or as a line end
    add("ws.literal.only", "k: |\n  {B}\n");
    add("ws.literal.blank_then_break", "k: |\n  {B}\n  \n");
    add("ws.literal.keep_only", "k: |+\n  {B}\n");
    add("ws.literal.strip_only", "k: |-\n  {B}\n");
    add("ws.literal.spaces_break", "k: |\n   {B}  \n");
    add("ws.folded.only", "k: >\n  {B}\n");
    add("ws.folded.keep_only", "k: >+\n  {B}\n");
    add("ws.folded.strip_only", "k: >-\n  {B}\n");
    add("ws.literal.empty_lines", "k: |\n\n  {B}\n\n");
    add("ws.literal.indicator", "k: |2\n  {B}\n");
    add("ws.double.blank_only", "k: \" {B} \"\n");
    add("ws.single.blank_only", "k: ' {B} '\n");
    add("ws.plain_comment", "k: # {B}\n  v\n");
    // multiline flow keys (LF-level difference on every break)
    add("flowkey.single", "{'a{B}b': 1}\n");
    add("flowkey.double", "{\"a{B}b\": 1}\n");
    add("flowkey.plain", "{a{B}b: 1}\n");
    add("flowkey.seq_of", "[{'a{B}b': 1}]\n");
    add("flowkey.nested", "k: {x: {'a{B}b': 1}}\n");
    add("flowkey.explicit", "{? 'a{B}b' : 1}\n");
    // edges of the document
    add("edge.only_break", "{B}");
    add("edge.break_then_doc", "{B}k: v\n");
    add("edge.doc_then_break", "k: v{B}");
    add("edge.bom_break", "\u{feff}k: 'a{B}b'\n");
    add("edge.bom_then_break", "\u{feff}{B}k: v\n");
    add("edge.doc_marker", "---{B}k: v\n");
    add("edge.doc_end", "k: v\n...{B}");
    add("edge.comment_last", "k: v # c{B}");
    add("edge.empty_comment_line", "# {B}\nk: v\n");
    add("edge.two_docs", "k: v\n---{B}k2: v\n");
    add("edge.directive_yaml", "%YAML 1.1{B}---\nk: v\n");
    add("edge.directive_tag", "%TAG !e! tag:e,2000:{B}---\nk: v\n");
    add("edge.crlf_around", "k: 'a\r\n{B}\r\nb'\n");
    add("edge.cr_only_doc", "k: v\r{B}j: w\r");
    add("edge.tab_before", "k: 'a\t{B}b'\n");
    add("edge.tab_after", "k: 'a{B}\tb'\n");
    add("edge.nbsp", "k: 'a\u{a0}{B}b'\n");
    add("edge.double_escape_break", "k: \"a\\\\{B}b\"\n");
    add("edge.double_escape_n", "k: \"a\\n{B}b\"\n");
    add("edge.double_x85", "k: \"a\\x85{B}b\"\n");
    add("edge.double_u2028", "k: \"a\\u2028{B}b\"\n");
    add("edge.plain_url", "k: http://x/{B}y\n");
    add("edge.plain_hash", "k: a #{B}b\n");
    add("edge.seq_in_map", "k:\n- a{B}b\n- c\n");
    add("edge.deep", "a:\n  b:\n    c: 'x{B}y'\n");
    add("edge.value_after_key_break", "k:{B}  v\n");
    add("edge.quoted_key_value", "'a{B}b': 'c{B}d'\n");
    t
}

fn writer_shapes() -> Vec<String> {
    [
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
        "  {B}  ",
        "a{B}b\nc{B}d\n",
        "{B}\n{B}",
        "'q{B}'",
        "\"d{B}\"",
        "x: {B}",
        "a #{B}b",
        "multi\n\n{B}\n\nline",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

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

/// One document of the corpus.
struct Case {
    name: String,
    /// `NEL`, `LS`, `PS` or `LF`.
    label: &'static str,
    text: String,
    writer: bool,
}

/// The 179 templates and the 19 writer shapes, each with every break (NEL, LS, PS and the LF control).
async fn cases() -> Vec<Case> {
    let breaks: [(&'static str, &str); 4] = [("NEL", NEL), ("LS", LS), ("PS", PS), ("LF", LF)];
    let mut out = Vec::new();
    for (name, template) in matrix().into_iter().chain(extras()) {
        for (label, b) in breaks {
            out.push(Case {
                name: format!("{name}.{label}"),
                label,
                text: template.replace("{B}", b),
                writer: false,
            });
        }
    }
    for shape in writer_shapes() {
        for (label, b) in breaks {
            let text = shape.replace("{B}", b);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("task.yml");
            // The same characters in the description and the title, so a block and a
            // single-line form are both made by the writer.
            write_yaml(&path, &task_with(&text, &text)).await.unwrap();
            out.push(Case {
                name: format!("writer.{}.{label}", esc(&shape)),
                label,
                text: std::fs::read_to_string(&path).unwrap(),
                writer: true,
            });
        }
    }
    out
}

/// One row of the measurement: a case, 1.0's outcome and each reader's.
struct Row {
    case: Case,
    want: Outcome,
    got: BTreeMap<Reader, Outcome>,
}

impl Row {
    fn class(&self, reader: Reader) -> Class {
        Class::of(&self.want, &self.got[&reader])
    }
}

async fn measure() -> Vec<Row> {
    let mut rows = Vec::new();
    for case in cases().await {
        let want = legacy(&case.text);
        let mut got = BTreeMap::new();
        for reader in READERS {
            got.insert(reader, read(reader, case.text.as_bytes()).await);
        }
        rows.push(Row { case, want, got });
    }
    if let Ok(out) = std::env::var("E48_OUT") {
        let mut f = std::fs::File::create(out).unwrap();
        for row in &rows {
            for reader in READERS {
                writeln!(
                    f,
                    "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                    row.case.name,
                    row.case.label,
                    reader.label(),
                    row.want.render(),
                    row.got[&reader].render(),
                    row.class(reader).label(),
                    esc(&row.case.text)
                )
                .unwrap();
            }
        }
    }
    rows
}

fn tally(rows: &[Row], label: &str, reader: Reader) -> BTreeMap<&'static str, usize> {
    let mut counts = BTreeMap::new();
    for row in rows.iter().filter(|r| r.case.label == label) {
        *counts.entry(row.class(reader).label()).or_insert(0) += 1;
    }
    counts
}

/// The file holds a raw LS or PS. (A writer file made from an LS or PS may hold the escape `\L` or
/// `\P` instead, and then it is a control: 1.0 and every reader read it alike.)
fn is_separator_case(row: &Row) -> bool {
    has_line_separator(&row.case.text)
}

fn is_labelled_ls_or_ps(row: &Row) -> bool {
    matches!(row.case.label, "LS" | "PS")
}

fn counts(pairs: &[(&'static str, usize)]) -> BTreeMap<&'static str, usize> {
    pairs.iter().copied().collect()
}

#[tokio::test]
async fn the_corpus_is_the_179_templates_with_four_breaks() {
    let rows = measure().await;
    // 114 matrix cases and 46 further templates, and the 19 shapes the writer is given.
    assert_eq!(matrix().len(), 114);
    assert_eq!(extras().len(), 46);
    assert_eq!(writer_shapes().len(), 19);
    assert_eq!(rows.len(), 179 * 4);
    assert_eq!(rows.iter().filter(|r| r.case.writer).count(), 19 * 4);
    // Every template with an LS or PS holds one. A writer file does unless the writer escaped it.
    for row in rows.iter().filter(|r| !r.case.writer) {
        assert_eq!(
            is_separator_case(row),
            is_labelled_ls_or_ps(row),
            "{}",
            row.case.name
        );
    }
}

#[tokio::test]
async fn a_raw_ls_or_ps_is_read_as_1_0_reads_it_or_refused_never_read_another_way() {
    let rows = measure().await;
    // (reader, same, both refused, stricter): lax and different are absent, for LS and for PS.
    // E50.1 (column-zero continuations of a quoted mapping value) moved 8 rows per break and
    // reader from `stricter` to `same`: see `column_zero_quoted_continuations_read_as_1_0_reads_them`.
    let want = [
        (
            Reader::Shared,
            counts(&[("same", 76), ("both_refused", 51), ("stricter", 52)]),
        ),
        (
            Reader::Strict,
            counts(&[("same", 76), ("both_refused", 51), ("stricter", 52)]),
        ),
        (
            Reader::Organization,
            counts(&[("same", 74), ("both_refused", 51), ("stricter", 54)]),
        ),
    ];
    for (reader, want) in want {
        for label in ["LS", "PS"] {
            assert_eq!(
                tally(&rows, label, reader),
                want,
                "{} {label}",
                reader.label()
            );
        }
    }
    for row in rows.iter().filter(|r| is_labelled_ls_or_ps(r)) {
        for reader in READERS {
            let class = row.class(reader);
            assert!(
                matches!(class, Class::Same | Class::BothRefused | Class::Stricter),
                "{} {}: {class:?} {:?}",
                reader.label(),
                row.case.name,
                esc(&row.case.text)
            );
        }
    }
}

#[tokio::test]
async fn ls_and_ps_read_alike_and_every_refusal_of_them_is_named() {
    let rows = measure().await;
    for reader in READERS {
        assert_eq!(
            tally(&rows, "LS", reader),
            tally(&rows, "PS", reader),
            "{}",
            reader.label()
        );
    }
    let mut unnamed: BTreeMap<Reader, Vec<String>> = BTreeMap::new();
    for row in rows.iter().filter(|r| is_separator_case(r)) {
        for reader in READERS {
            if row.got[&reader] == (Outcome::Refused { named: false }) {
                unnamed
                    .entry(reader)
                    .or_default()
                    .push(row.case.name.clone());
            }
        }
    }
    // A refusal that does not say `line_break` is one the separator did not cause: the same reader
    // refuses the LF twin of the document, unnamed, too. The strict reader names every one. The
    // shared and organization readers also refuse `a: &x<LS>1` under the anchor-name rule of the
    // landed readers (an LS is not a character an anchor name may hold; 1.0 refuses this document
    // as well, at the `1` that stands in column 0, as it does for the LF twin), and the
    // organization reader refuses a document whose root is not a mapping, which an LS has nothing
    // to do with. Each set is pinned, so a new unnamed refusal fails by name.
    let names = |reader: Reader| unnamed.get(&reader).cloned().unwrap_or_default();
    assert!(names(Reader::Strict).is_empty(), "{unnamed:?}");
    assert_eq!(
        names(Reader::Shared),
        ["structure.anchor.LS", "structure.anchor.PS"],
        "{unnamed:?}"
    );
    assert_eq!(
        names(Reader::Organization),
        [
            "single.value.in_sequence.LS",
            "single.value.in_sequence.PS",
            "double.value.in_sequence.LS",
            "double.value.in_sequence.PS",
            "structure.anchor.LS",
            "structure.anchor.PS",
        ],
        "{unnamed:?}"
    );
    for (reader, cases) in &unnamed {
        for name in cases {
            let row = rows.iter().find(|r| &r.case.name == name).unwrap();
            let twin = rows
                .iter()
                .find(|r| r.case.name == name.replace(".LS", ".LF").replace(".PS", ".LF"))
                .unwrap();
            assert_eq!(
                twin.got[reader],
                Outcome::Refused { named: false },
                "{} {name}",
                reader.label()
            );
            // Where 1.0 reads the document, only the organization reader's mapping-root rule
            // refuses it; everywhere else 1.0 refuses it too.
            assert!(
                matches!(row.want, Outcome::Refused { .. }) || *reader == Reader::Organization,
                "{} {name}",
                reader.label()
            );
        }
    }
}

#[tokio::test]
async fn the_nel_and_lf_controls_read_as_before_and_alike() {
    let rows = measure().await;
    // The E47 measurement: a NEL is the LF libyaml reads it as, and the differences that the safe
    // parser has on LF (the owner's R-1 and R-3) are the ones it has on NEL. E50.1 (column-zero
    // continuations of a quoted mapping value) moved 27 rows per break and reader from `stricter`
    // to `same` (E47 had 89/33 and 84/38): see
    // `column_zero_quoted_continuations_read_as_1_0_reads_them`. Lax and different are unchanged.
    let shared = counts(&[
        ("same", 116),
        ("both_refused", 43),
        ("stricter", 6),
        ("lax", 8),
        ("different", 6),
    ]);
    let organization = counts(&[
        ("same", 111),
        ("both_refused", 44),
        ("stricter", 11),
        ("lax", 7),
        ("different", 6),
    ]);
    for (reader, want) in [
        (Reader::Shared, &shared),
        (Reader::Strict, &shared),
        (Reader::Organization, &organization),
    ] {
        for label in ["NEL", "LF"] {
            assert_eq!(
                &tally(&rows, label, reader),
                want,
                "{} {label}",
                reader.label()
            );
        }
    }
    // A template with a NEL reads as it does with an LF, on every reader. (A writer file does not
    // have to: the writer escapes a NEL and leaves an LF as the break it is.) The exception is
    // where 1.0 itself reads the two apart: a CR beside the break makes a CRLF with an LF (one
    // break) but a CR and a NEL are two. Since E50.1 these readers read both documents, and each
    // reads what 1.0 reads for it: its own value, not the other's.
    let mut apart = Vec::new();
    for row in rows
        .iter()
        .filter(|r| r.case.label == "NEL" && !r.case.writer)
    {
        let lf = rows
            .iter()
            .find(|r| r.case.name == row.case.name.replace(".NEL", ".LF"))
            .unwrap();
        if row.want != lf.want {
            apart.push(row.case.name.clone());
            for reader in READERS {
                assert_eq!(row.got[&reader], row.want, "{} NEL", row.case.name);
                assert_eq!(lf.got[&reader], lf.want, "{} LF", row.case.name);
            }
            continue;
        }
        for reader in READERS {
            assert_eq!(row.got[&reader], lf.got[&reader], "{}", row.case.name);
        }
    }
    assert_eq!(
        apart,
        ["neighbour.cr_before.NEL", "neighbour.cr_run.NEL"],
        "the templates 1.0 reads differently with a NEL and with an LF"
    );
}

/// The templates whose quoted mapping value continues on a line that starts at column 0, and the
/// breaks for which it does. 1.0 reads each; before E50.1 the three readers refused them all (the
/// differences a NEL has on an LF are the ones it had before, so each pair is listed for both).
/// A template here is one signed shape (E50.1, option 1: preserve column-zero quoted values) and
/// reads as 1.0 reads it, with the same value, on the shared, strict and organization readers.
const COLUMN_ZERO_QUOTED: [(&str, &[&str]); 29] = [
    ("single.value.alone", &["NEL", "LF"]),
    ("single.value.blank_before", &["NEL", "LF"]),
    ("single.value.end", &["NEL", "LF"]),
    ("single.value.line_start", &["NEL", "LF"]),
    ("single.value.middle", &["NEL", "LF"]),
    ("single.value.own_line_col0", &["LS", "PS"]),
    ("single.value.start", &["NEL", "LF"]),
    ("double.value.alone", &["NEL", "LF"]),
    ("double.value.blank_before", &["NEL", "LF"]),
    ("double.value.end", &["NEL", "LF"]),
    ("double.value.line_start", &["NEL", "LF"]),
    ("double.value.middle", &["NEL", "LF"]),
    ("double.value.own_line_col0", &["LS", "PS"]),
    ("double.value.start", &["NEL", "LF"]),
    ("edge.bom_break", &["NEL", "LF"]),
    ("edge.crlf_around", &["NEL", "LS", "PS", "LF"]),
    ("edge.deep", &["NEL", "LF"]),
    ("edge.double_escape_break", &["NEL", "LF"]),
    ("edge.double_escape_n", &["NEL", "LF"]),
    ("edge.double_u2028", &["NEL", "LF"]),
    ("edge.double_x85", &["NEL", "LF"]),
    ("edge.nbsp", &["NEL", "LF"]),
    ("edge.tab_before", &["NEL", "LF"]),
    ("neighbour.cr_before", &["NEL", "LS", "PS", "LF"]),
    ("neighbour.cr_run", &["NEL", "LS", "PS", "LF"]),
    ("neighbour.crlf_after", &["NEL", "LS", "PS", "LF"]),
    ("neighbour.crlf_before", &["NEL", "LS", "PS", "LF"]),
    ("neighbour.lf_after", &["NEL", "LS", "PS", "LF"]),
    ("neighbour.two", &["NEL", "LF"]),
];

#[tokio::test]
async fn column_zero_quoted_continuations_read_as_1_0_reads_them() {
    let rows = measure().await;
    let mut seen = 0;
    for (template, labels) in COLUMN_ZERO_QUOTED {
        for label in labels {
            let name = format!("{template}.{label}");
            let row = rows
                .iter()
                .find(|r| r.case.name == name)
                .unwrap_or_else(|| panic!("no row {name}"));
            assert!(matches!(row.want, Outcome::Value(_)), "1.0 refuses {name}");
            for reader in READERS {
                assert_eq!(row.got[&reader], row.want, "{} {name}", reader.label());
                seen += 1;
            }
        }
    }
    // 6 templates read for four breaks and 23 for two: 70 documents, each read by 3 readers.
    assert_eq!(seen, 3 * (6 * 4 + 23 * 2));
}

/// The value 1.0 reads for the document `name` with `b` for the break, on every reader.
async fn assert_reads(name: &str, b: &str, want: Json) {
    let (_, template) = matrix()
        .into_iter()
        .chain(extras())
        .find(|(n, _)| n == name)
        .unwrap_or_else(|| panic!("no template {name}"));
    let text = template.replace("{B}", b);
    assert_eq!(legacy(&text), Outcome::Value(want.clone()), "1.0 {name}");
    for reader in READERS {
        assert_eq!(
            read(reader, text.as_bytes()).await,
            Outcome::Value(want.clone()),
            "{} {name}",
            reader.label()
        );
    }
}

#[tokio::test]
async fn corrected_documents_are_read_with_the_value_1_0_gives_them() {
    for b in [LS, PS] {
        assert_reads(
            "single.value.middle",
            b,
            serde_json::json!({"k": format!("a{b}b")}),
        )
        .await;
    }
    // Blanks beside the break are dropped by 1.0, and nothing is folded into a space.
    let hit = rows_where(|r| {
        is_separator_case(r)
            && r.class(Reader::Shared) == Class::Same
            && r.case.text.contains("'")
            && r.case.text.contains(" ")
    })
    .await;
    assert!(hit >= 10, "{hit}");
}

async fn rows_where(keep: impl Fn(&Row) -> bool) -> usize {
    measure().await.iter().filter(|r| keep(r)).count()
}

#[tokio::test]
async fn the_writer_shapes_read_back_whole_or_are_refused_by_name() {
    let rows = measure().await;
    // Per reader and break: (raw and read, raw and refused, escaped by the writer and read).
    let mut seen: BTreeMap<Reader, (usize, usize, usize)> = BTreeMap::new();
    let mut refused_shapes = Vec::new();
    for row in rows
        .iter()
        .filter(|r| r.case.writer && is_labelled_ls_or_ps(r))
    {
        for reader in READERS {
            let entry = seen.entry(reader).or_default();
            match (&row.got[&reader], is_separator_case(row)) {
                (Outcome::Value(_), raw) => {
                    assert_eq!(
                        row.class(reader),
                        Class::Same,
                        "{} {}",
                        reader.label(),
                        row.case.name
                    );
                    if raw { entry.0 += 1 } else { entry.2 += 1 }
                }
                (Outcome::Refused { named }, true) => {
                    assert!(named, "{} {}", reader.label(), row.case.name);
                    entry.1 += 1;
                    if reader == Reader::Shared {
                        refused_shapes.push(row.case.name.clone());
                    }
                }
                (Outcome::Refused { .. }, false) => {
                    panic!("{}: an escaped LS is refused", row.case.name)
                }
            }
        }
    }
    // 19 shapes, LS and PS: 38 files, 8 of them escaped by the writer. Of the 30 that hold a raw
    // separator 24 read as 1.0 reads them. The other 6 are the shapes whose separator stands in
    // column 0 of a block scalar, where the two parsers end the scalar in different places: refused.
    for reader in READERS {
        assert_eq!(seen[&reader], (24, 6, 8), "{}", reader.label());
    }
    refused_shapes.sort();
    assert_eq!(
        refused_shapes,
        [
            "writer.alpha\\n{B}beta.LS",
            "writer.alpha\\n{B}beta.PS",
            "writer.multi\\n\\n{B}\\n\\nline.LS",
            "writer.multi\\n\\n{B}\\n\\nline.PS",
            "writer.{B}\\n{B}.LS",
            "writer.{B}\\n{B}.PS",
        ]
    );
}

#[tokio::test]
async fn the_importer_refuses_every_raw_ls_and_ps_as_before_and_no_nel_or_lf() {
    let rows = measure().await;
    let mut refused = 0;
    for row in &rows {
        let rule = importer_rule(row.case.text.as_bytes()).await;
        if is_separator_case(row) {
            assert_eq!(
                rule,
                Some(("line_break".to_owned(), 0, 1)),
                "{}",
                row.case.name
            );
            refused += 1;
        } else {
            assert_ne!(
                rule.as_ref().map(|r| r.0.as_str()),
                Some("line_break"),
                "{}",
                row.case.name
            );
        }
    }
    // The writer's escaped files hold none.
    assert_eq!(refused, 160 * 2 + 15 * 2);
}

// ---------------------------------------------------------------------------------------------
// The generated soak.

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// Every template with each `{B}` an independent draw from the breaks, `rounds` times over. The
/// seed is fixed, so the same documents come out on every run.
fn soak_documents(rounds: usize) -> Vec<String> {
    let breaks = [LS, PS, NEL, LF, "\r\n", "\r", LS, PS];
    let mut rng = Rng(0x6d2b_79f5_a24c_9e31);
    let mut out = Vec::new();
    for (_, template) in matrix().into_iter().chain(extras()) {
        for _ in 0..rounds {
            let mut text = String::new();
            for (i, part) in template.split("{B}").enumerate() {
                if i > 0 {
                    text.push_str(breaks[(rng.next() % breaks.len() as u64) as usize]);
                }
                text.push_str(part);
            }
            out.push(text);
        }
    }
    out
}

#[tokio::test]
async fn a_generated_soak_reads_as_1_0_reads_it_or_is_refused() {
    let rounds: usize = std::env::var("E48_SOAK")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8);
    let documents = soak_documents(rounds);
    let mut tallies: BTreeMap<(Reader, Class), usize> = BTreeMap::new();
    let (mut with_separator, mut q2, mut importer_checked) = (0usize, 0usize, 0usize);
    let mut dump = std::env::var("E48_SOAK_OUT")
        .ok()
        .map(|f| std::fs::File::create(f).unwrap());
    for text in &documents {
        if !has_line_separator(text) {
            continue;
        }
        with_separator += 1;
        let want = legacy(text);
        // The same document with a letter for each LS and PS: the control.
        let control = text.replace(['\u{2028}', '\u{2029}'], "x");
        let control_want = legacy(&control);
        for reader in READERS {
            let got = read(reader, text.as_bytes()).await;
            let class = Class::of(&want, &got);
            if matches!(class, Class::Lax | Class::Different) {
                // Not waived because the control differs too: it is one signed shape, whole.
                let control_got = read(reader, control.as_bytes()).await;
                assert_q2_whole(reader, text, &want, &got, &control_want, &control_got);
                q2 += 1;
            } else {
                assert!(
                    matches!(class, Class::Same | Class::BothRefused | Class::Stricter),
                    "{} {class:?}: {:?}\n  1.0 {}\n  got {}",
                    reader.label(),
                    esc(text),
                    want.render(),
                    got.render()
                );
            }
            *tallies.entry((reader, class)).or_insert(0) += 1;
            if let Some(f) = dump.as_mut() {
                writeln!(
                    f,
                    "{}\t{}\t{}\t{}\t{}",
                    reader.label(),
                    want.render(),
                    got.render(),
                    class.label(),
                    esc(text)
                )
                .unwrap();
            }
        }
        if importer_checked < 300 {
            importer_checked += 1;
            assert_eq!(
                importer_rule(text.as_bytes()).await,
                Some(("line_break".to_owned(), 0, 1)),
                "{:?}",
                esc(text)
            );
        }
    }
    eprintln!(
        "soak: {} documents, {with_separator} with LS or PS, {q2} of the signed Q2 shape",
        documents.len()
    );
    eprintln!("soak tallies: {tallies:?}");
    assert_eq!(q2, 0, "the fixed soak holds no Q2 difference: {tallies:?}");
    assert!(with_separator * 3 > documents.len());
    for reader in READERS {
        let same = tallies.get(&(reader, Class::Same)).copied().unwrap_or(0);
        assert!(
            same * 20 > with_separator,
            "{} {same}/{with_separator}",
            reader.label()
        );
    }
}

// ---------------------------------------------------------------------------------------------
// The accepted Q2 differences, disposed one by one (R-1 and R-3 of the owner's ruling).

#[tokio::test]
async fn the_nel_and_lf_controls_differ_from_1_0_only_in_the_signed_q2_shapes() {
    // Every NEL and LF row that reads where 1.0 refuses, or reads another value, is a signed shape:
    // a multiline flow key (accepted where 1.0 refuses it) or a whitespace-only block (read as "\n"
    // where 1.0 reads ""), with the rest of the value equal. A column-0 continuation of a quoted
    // mapping value is read as 1.0 reads it (E50.1); the `stricter` rows that remain read nothing.
    let rows = measure().await;
    let mut shapes: BTreeMap<(Reader, &'static str), usize> = BTreeMap::new();
    for row in rows
        .iter()
        .filter(|r| matches!(r.case.label, "NEL" | "LF") && !r.case.writer)
    {
        for reader in READERS {
            let got = &row.got[&reader];
            match row.class(reader) {
                Class::Lax => {
                    // Both parse, so an LF-level multiline flow key is read by the safe parser alone.
                    assert!(
                        row.case.name.starts_with("flowkey.")
                            || row.case.name.contains(".key.in_flow"),
                        "{} {}",
                        reader.label(),
                        row.case.name
                    );
                    assert!(matches!(got, Outcome::Value(_)));
                    *shapes.entry((reader, "multiline_flow_key")).or_insert(0) += 1;
                }
                Class::Different => {
                    assert!(
                        row.case.name.starts_with("ws."),
                        "{} {}",
                        reader.label(),
                        row.case.name
                    );
                    let (Outcome::Value(w), Outcome::Value(g)) = (&row.want, got) else {
                        panic!("{}", row.case.name);
                    };
                    // The paths that differ are each a whitespace-only block's, in this document.
                    let paths = q2_whitespace_only_blocks(w, g)
                        .filter(|paths| !paths.is_empty())
                        .unwrap_or_else(|| panic!("{} {}", reader.label(), row.case.name));
                    let blocks = whitespace_only_block_paths(&row.case.text);
                    for path in &paths {
                        assert!(
                            blocks.contains(path),
                            "{} {}: {path} is not one of {blocks:?}",
                            reader.label(),
                            row.case.name
                        );
                    }
                    *shapes.entry((reader, "whitespace_only_block")).or_insert(0) += 1;
                }
                _ => {}
            }
        }
    }
    // 8 multiline flow keys on the shared and strict readers (7 on organization), 6 blocks, per break.
    for (reader, flow) in [
        (Reader::Shared, 8),
        (Reader::Strict, 8),
        (Reader::Organization, 7),
    ] {
        assert_eq!(
            shapes[&(reader, "multiline_flow_key")],
            2 * flow,
            "{}",
            reader.label()
        );
        assert_eq!(
            shapes[&(reader, "whitespace_only_block")],
            2 * 6,
            "{}",
            reader.label()
        );
    }
}

// ---------------------------------------------------------------------------------------------
// E26: tight refusal through the three real reader entry points.

/// Documents that every reader reads: a NEL copy, an LS and a PS in quoted and block scalars, a
/// scalar that spans most of the document, and one with none of them.
fn accounting_documents() -> Vec<String> {
    vec![
        format!("k: 'a{LS}b'\nj: 'x{NEL}  y'\nl:\n  - m: |\n      p{PS}      q\n"),
        format!("k: '{}{LS}'\n", "\"\\ ".repeat(300)),
        format!("k: a{NEL}  b\nj: c\n"),
        format!("\u{feff}k: \"a{PS} b\"\n"),
        "k: v\nj: [1, 2]\n".to_owned(),
        format!("k: [{}]\nj: 'a{LS}b'\n", "x, ".repeat(100)),
    ]
}

/// One read of `bytes` by `reader` under these two allowances (the shared reader has no walk), and
/// the two ledgers afterwards.
async fn read_under(
    reader: Reader,
    bytes: &[u8],
    walk: usize,
    read: usize,
) -> (Result<(), String>, SeparatorLedger, SeparatorLedger) {
    let path = Path::new("doc.yml");
    let (mut walk, mut read) = (SeparatorLedger::new(walk), SeparatorLedger::new(read));
    let outcome = match reader {
        Reader::Shared => parse_yaml_bytes_scratch(path, bytes, &YamlLimits::SHARED, &mut read)
            .await
            .map(drop),
        Reader::Strict => parse_definition_yaml_bytes_scratch(path, bytes, &mut walk, &mut read)
            .await
            .map(drop),
        Reader::Organization => parse_document_scratch(path, bytes, &mut walk, &mut read)
            .await
            .map(drop),
    };
    (outcome.map_err(|e| format!("{e:#}")), walk, read)
}

#[tokio::test]
async fn each_reader_refuses_exactly_one_byte_over_either_of_its_allowances() {
    for reader in READERS {
        for doc in accounting_documents() {
            let bytes = doc.as_bytes();
            let (outcome, walk, read) = read_under(reader, bytes, usize::MAX, usize::MAX).await;
            outcome.unwrap_or_else(|e| panic!("{} {e}: {doc:?}", reader.label()));
            let (walk_peak, read_peak) = (walk.peak(), read.peak());
            // Exactly the peaks admit it.
            let (outcome, w, r) = read_under(reader, bytes, walk_peak, read_peak).await;
            outcome.unwrap_or_else(|e| panic!("{} {e} at {walk_peak} {read_peak}", reader.label()));
            assert_eq!((w.peak(), r.peak()), (walk_peak, read_peak));
            // One byte under either refuses it, by name, and the refused charge changed nothing.
            let mut cases = vec![(walk_peak, read_peak - 1, "read")];
            if reader != Reader::Shared {
                cases.push((walk_peak - 1, read_peak, "walk"));
            }
            for (walk_limit, read_limit, which) in cases {
                let (outcome, w, r) = read_under(reader, bytes, walk_limit, read_limit).await;
                let said = outcome.expect_err(&format!("{} {which}", reader.label()));
                assert!(
                    said.contains("line_break_memory"),
                    "{} {which}: {said}",
                    reader.label()
                );
                let refused = if which == "walk" { &w } else { &r };
                assert!(refused.refused_at().is_some());
            }
        }
    }
}

/// Documents whose largest charge is a scalar's scratch: one for each scanner and each of the shapes
/// that make a working string longest (blanks, escapes that make the value longer than its source,
/// breaks), each a quoted or a block scalar that holds an LS or a PS.
fn scratch_documents() -> Vec<(&'static str, String)> {
    vec![
        ("quoted", format!("k: '{}{LS}'\nj: 1\n", "a  ".repeat(200))),
        (
            "quoted escapes",
            format!("k: \"{}{LS}\"\n", "\\L".repeat(200)),
        ),
        (
            "quoted breaks",
            format!("k: \"a{LS}{}  b\"\nj: 1\n", "\n".repeat(200)),
        ),
        (
            "block",
            format!("k: |\n  {}{LS}\n\n\n  tail\n", "t\t".repeat(200)),
        ),
        (
            "block breaks",
            format!("k: >+\n  a{PS}\n{}  b\nj: 1\n", "\n".repeat(300)),
        ),
    ]
}

#[tokio::test]
async fn each_readers_scalar_scratch_is_charged_tight_for_both_scanners() {
    // The allowance that equals a reader's peak admits the document. The peak is either a scalar's
    // scratch, charged with the corrected text and the parser live beside it, or the final parser's
    // reservation for the corrected text, made after the correction's own parser and scalar scratch
    // have ended. One byte under refuses the document at whichever term holds the peak, before it is
    // allocated, so no scalar holds a byte the charge did not cover. At least one document of each
    // reader is bound by its scalar scratch.
    for reader in READERS {
        let mut at_scalar = 0;
        for (name, doc) in scratch_documents() {
            let bytes = doc.as_bytes();
            let (outcome, walk, read) = read_under(reader, bytes, usize::MAX, usize::MAX).await;
            outcome.unwrap_or_else(|e| panic!("{} {name}: {e}", reader.label()));
            let (walk_peak, read_peak) = (walk.peak(), read.peak());
            assert!(read.peak_of(SeparatorTerm::Scalar) > 0, "{name}");
            let (outcome, ..) = read_under(reader, bytes, walk_peak, read_peak).await;
            outcome.unwrap_or_else(|e| panic!("{} {name}: {e} at {read_peak}", reader.label()));
            let (outcome, _, read) = read_under(reader, bytes, walk_peak, read_peak - 1).await;
            let said = outcome.expect_err(&format!("{} {name}", reader.label()));
            assert!(said.contains("line_break_memory"), "{name}: {said}");
            let at = read.refused_at();
            assert!(
                matches!(at, Some(SeparatorTerm::Scalar | SeparatorTerm::Parser)),
                "{} {name}: {at:?}",
                reader.label()
            );
            at_scalar += usize::from(at == Some(SeparatorTerm::Scalar));
            assert_eq!(read.live_of(SeparatorTerm::Scalar), 0, "{name}");
        }
        assert!(at_scalar > 0, "{}", reader.label());
    }
}

#[tokio::test]
async fn each_readers_terms_hold_the_capacities_allocated_and_end_with_their_lifetimes() {
    for reader in READERS {
        for doc in accounting_documents() {
            let bytes = doc.as_bytes();
            let (outcome, walk, read) = read_under(reader, bytes, usize::MAX, usize::MAX).await;
            outcome.unwrap();
            let t = bytes.len();
            // The read: the caller's bytes, and the text the reader keeps, once.
            assert_eq!(read.live_of(SeparatorTerm::Source), t);
            assert_eq!(read.live_of(SeparatorTerm::Canonical), 0, "{doc:?}");
            for term in [
                SeparatorTerm::Parser,
                SeparatorTerm::Frames,
                SeparatorTerm::Scalar,
            ] {
                assert_eq!(read.live_of(term), 0, "{term:?} {doc:?}");
            }
            // The corrected text is allocated once, at most twice the source, and its charge ends
            // when the reader has consumed it; a text with no raw LS or PS is not corrected.
            assert_eq!(read.live_of(SeparatorTerm::Output), 0, "{doc:?}");
            let output = read.peak_of(SeparatorTerm::Output);
            assert!(output <= 2 * t, "{output} for {t}");
            if has_line_separator(&doc) {
                assert!(output > 0, "{doc:?}");
            }
            // A NEL copy is made at the length of its source, and charged at that.
            if doc.contains(NEL) {
                assert!(
                    read.peak_of(SeparatorTerm::Canonical) == t || has_line_separator(&doc),
                    "{doc:?}"
                );
            }
            // A walk ends its NEL copy and its parser, and keeps only the caller's bytes.
            if reader != Reader::Shared {
                assert_eq!(walk.live_of(SeparatorTerm::Source), t);
                assert_eq!(walk.live_of(SeparatorTerm::Canonical), 0);
                assert_eq!(walk.live_of(SeparatorTerm::Parser), 0);
                assert!(walk.peak_of(SeparatorTerm::Parser) > 0);
            }
            // The peak of what is live together is within the allowance for the text read.
            assert!(read.peak() <= SeparatorLedger::allowance(t));
            assert!(walk.peak() <= SeparatorLedger::allowance(t));
        }
    }
}

#[tokio::test]
async fn the_allowance_comes_from_the_text_read_and_not_from_the_readers_ceiling() {
    // A document a few dozen bytes long is allowed what a few dozen bytes can need, not what the
    // 1 MiB the reader accepts could: the same document under the allowance for 1 MiB is not what
    // the entry points use.
    let doc = format!("k: 'a{LS}b'\n");
    let own = SeparatorLedger::allowance(doc.len());
    assert!(own < SeparatorLedger::allowance(1 << 20) / 1_000);
    for reader in READERS {
        let (outcome, walk, read) = read_under(reader, doc.as_bytes(), own, own).await;
        outcome.unwrap();
        assert!(walk.peak().max(read.peak()) <= own);
        // The default entry points build exactly that ledger: the document is read, and a document
        // one byte over what the same length allows would not be (the tight tests above).
        assert!(read.peak() > doc.len());
    }
}

// ---------------------------------------------------------------------------------------------
// Block scalar headers beside indicator-like key text.

/// Documents where a `|` or `>` stands in a key, a tag, an anchor or a comment as well as in the
/// header of the block scalar that holds the raw break. Every one has keys before and after the
/// block, so that a reader which picks the wrong indicator erases part of the mapping.
fn header_documents() -> Vec<String> {
    let mut docs = Vec::new();
    for ind in ['|', '>'] {
        let keys = [
            format!("report{ind}#id"),
            format!("report{ind}"),
            format!("a{ind}b"),
            format!("\"a {ind}#b\""),
            format!("\"a {ind} # b {ind}\""),
            format!("\"{ind}\""),
            format!("\"x{ind}\""),
            format!("\"a {ind}\""),
            format!("'a {ind}#b'"),
            format!("'a {ind} # {ind}'"),
            "report".to_owned(),
        ];
        let tails = [
            format!("{ind}"),
            format!("{ind}-"),
            format!("{ind}+"),
            format!("{ind}2"),
            format!("{ind}2-"),
            format!("{ind} # c"),
            format!("{ind} # c {ind}"),
            format!("{ind}  # {ind}-"),
            format!("{ind}# c {ind}"),
        ];
        let props = ["", "&anc ", "!!str ", "&anc !!str "];
        for key in &keys {
            for tail in &tails {
                for prop in props {
                    docs.push(format!(
                        "before: x\n{key}: {prop}{tail}\n  title{{B}}  detail\nafter: y\n"
                    ));
                }
            }
        }
        // The same shapes nested, in a sequence of mappings, with the block last and not last.
        docs.push(format!(
            "items:\n  - \"a {ind}#b\": {ind} # c {ind}\n      one{{B}}      two\n    n: 1\n  - m: 2\n"
        ));
        docs.push(format!(
            "items:\n  - first: 1\n    report{ind}#id: {ind}-\n      one{{B}}      two\n"
        ));
        // An alias for a key with the indicator in its text.
        docs.push(format!(
            "before: x\nlist:\n  - &k \"a {ind}#b\"\n  - *k : {ind}\n      title{{B}}      detail\n  - z\n"
        ));
        // A block that follows its header after a comment line and a blank line.
        docs.push(format!(
            "a: 1\n\"p {ind}#q\":\n  # {ind} {ind}\n\n  {ind}\n  title{{B}}  detail\nz: 2\n"
        ));
    }
    docs
}

#[tokio::test]
async fn a_block_header_is_the_indicator_that_opens_the_scalar_and_never_one_in_a_key() {
    let (mut same, mut refused, mut ordinary) = (0usize, 0usize, 0usize);
    let docs = header_documents();
    assert!(docs.len() > 700, "{}", docs.len());
    for template in &docs {
        for b in [LS, PS] {
            let text = template.replace("{B}", b);
            let want = legacy(&text);
            assert!(
                matches!(want, Outcome::Value(_)),
                "1.0 must read {}: {want:?}",
                esc(&text)
            );
            for reader in READERS {
                let got = read(reader, text.as_bytes()).await;
                match Class::of(&want, &got) {
                    Class::Same => same += 1,
                    Class::Stricter if got == (Outcome::Refused { named: true }) => {
                        // The safe parser itself refuses a comment glued to the header
                        // (`|# c`), so the only shape it cannot prove is that one.
                        assert!(
                            template.contains("|# c") || template.contains(">#"),
                            "{} {}",
                            reader.label(),
                            esc(&text)
                        );
                        refused += 1;
                    }
                    // An ordinary refusal of the reader (the strict and organization readers' of a tag): it refuses
                    // the same document with a plain line feed for the break, so it is not the correction's.
                    Class::Stricter
                        if read(reader, template.replace("{B}", "\n").as_bytes()).await == got =>
                    {
                        assert!(template.contains("!!str "), "{}", esc(&text));
                        assert_ne!(reader, Reader::Shared, "{}", esc(&text));
                        ordinary += 1;
                    }
                    class => panic!(
                        "{} reads {} as {}: 1.0 {} vs {}",
                        reader.label(),
                        esc(&text),
                        class.label(),
                        want.render(),
                        got.render()
                    ),
                }
            }
        }
    }
    // Nearly every shape is proved; a refusal stays the exception and is always the named one.
    let total = same + refused + ordinary;
    assert_eq!(total, docs.len() * 2 * 3);
    assert!(refused * 8 < total, "refused {refused} of {total}");
    assert_eq!(same, 2 * 3 * docs.len() - refused - ordinary);
}

#[tokio::test]
async fn the_reported_documents_keep_their_whole_mapping() {
    // The documents that were read as one string, or refused as not an object, with a pipe in the key.
    for b in [LS, PS] {
        for key in ["report|#id", "\"report |#id\"", "'report |#id'"] {
            let text = format!("{key}: |\n  title{b}  detail\nnext: 1\n");
            let value = serde_json::json!({
                key.trim_matches(['"', '\'']): format!("title{b}detail\n"),
                "next": 1,
            });
            assert_eq!(legacy(&text), Outcome::Value(value.clone()));
            for reader in READERS {
                assert_eq!(
                    read(reader, text.as_bytes()).await,
                    Outcome::Value(value.clone()),
                    "{} {}",
                    reader.label(),
                    esc(&text)
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// A leading byte-order mark (E63). 1.0 does not drop it: libyaml steps over it and counts it as
// one column of the first line. The reference above therefore reads the original text, mark
// included, and these tests pin that (they are the landed cases of orch-core's `compat_tests` and
// `line_separator_tests`, here on the three ordinary readers and on the reference itself).

const BOM: &str = "\u{feff}";

/// Documents whose first line, after a leading mark, opens a block collection that goes on at
/// column 0: 1.0 refuses each (the second line dedents from a first line that began one column in).
const MARK_FIRST_LINE_REFUSED: &[(&str, &str)] = &[
    ("mapping", concat!("\u{feff}", "a: 1\nb: 2\n")),
    ("mapping, CRLF", concat!("\u{feff}", "a: 1\r\nb: 2\r\n")),
    ("mapping, CR", concat!("\u{feff}", "a: 1\rb: 2\r")),
    ("mapping, NEL", concat!("\u{feff}", "a: 1\u{85}b: 2\n")),
    (
        "mapping, nested value",
        concat!("\u{feff}", "name: x\nitems:\n  - 1\n"),
    ),
    ("sequence", concat!("\u{feff}", "- a\n- b\n")),
    ("explicit key", concat!("\u{feff}", "? a\n: b\n")),
    ("anchored mapping", concat!("\u{feff}", "&x a: 1\nb: *x\n")),
    ("indented mapping", concat!("\u{feff}", "  a: 1\n  b: 2\n")),
    (
        "one column in, second at column 1",
        concat!("\u{feff}", " a: 1\n b: 2\n"),
    ),
];

/// The marks 1.0 reads, because the mark is not what stops the document: a single entry, a first
/// line that holds no collection, a mark alone on its line, and a second line at the column
/// libyaml gives the first.
const MARK_FIRST_LINE_ACCEPTED: &[(&str, &str)] = &[
    ("one key", concat!("\u{feff}", "a: 1\n")),
    (
        "one key, nested",
        concat!("\u{feff}", "a:\n  b: 1\n  c: 2\n"),
    ),
    ("one item", concat!("\u{feff}", "- a\n")),
    ("one explicit key", concat!("\u{feff}", "? a\n")),
    ("flow mapping", concat!("\u{feff}", "{a: 1, b: 2}\n")),
    ("flow sequence over lines", concat!("\u{feff}", "[a,\nb]\n")),
    ("quoted scalar", concat!("\u{feff}", "\"x\"\n")),
    (
        "mark alone on the line",
        concat!("\u{feff}", "\na: 1\nb: 2\n"),
    ),
    (
        "mark alone, then a sequence",
        concat!("\u{feff}", "\n- a\n- b\n"),
    ),
    (
        "mark alone, then an explicit key",
        concat!("\u{feff}", "\n? a\n: b\n"),
    ),
    ("comment first", concat!("\u{feff}", "# note\na: 1\nb: 2\n")),
    (
        "explicit start on line 2",
        concat!("\u{feff}", "\n---\na: 1\nb: 2\n"),
    ),
    ("start and a scalar", concat!("\u{feff}", "--- a\n")),
    (
        "the second line at the first line's column",
        concat!("\u{feff}", " a: 1\n  b: 2\n"),
    ),
    (
        "CRLF, mark alone",
        concat!("\u{feff}", "\r\na: 1\r\nb: 2\r\n"),
    ),
];

#[test]
fn the_reference_counts_a_leading_mark_as_a_column_of_the_first_line() {
    for (name, text) in MARK_FIRST_LINE_REFUSED {
        assert!(
            matches!(legacy(text), Outcome::Refused { .. }),
            "1.0 on {name}: {}",
            esc(text)
        );
        // Without the mark the same document is one 1.0 reads: the mark is what it refuses.
        let bare = text.trim_start_matches(BOM);
        assert!(
            matches!(legacy(bare), Outcome::Value(_)),
            "1.0 without the mark on {name}: {}",
            esc(bare)
        );
    }
    for (name, text) in MARK_FIRST_LINE_ACCEPTED {
        assert!(
            matches!(legacy(text), Outcome::Value(_)),
            "1.0 on {name}: {}",
            esc(text)
        );
    }
}

#[test]
fn the_reference_reads_the_marked_text_and_not_the_text_without_its_mark() {
    // `BOM--- a` is the string `--- a` (the mark is a column, so `---` is no marker); without the
    // mark it is the explicit start of a document holding `a`.
    let marked = format!("{BOM}--- a\n");
    assert_eq!(legacy(&marked), Outcome::Value(serde_json::json!("--- a")));
    assert_eq!(legacy("--- a\n"), Outcome::Value(serde_json::json!("a")));
}

#[tokio::test]
async fn every_reader_refuses_a_first_line_collection_after_a_mark_as_1_0_does() {
    for (name, text) in MARK_FIRST_LINE_REFUSED {
        assert!(
            matches!(legacy(text), Outcome::Refused { .. }),
            "1.0 {name}"
        );
        for reader in READERS {
            assert!(
                matches!(read(reader, text.as_bytes()).await, Outcome::Refused { .. }),
                "{} on {name}",
                reader.label()
            );
            // The mark is what is refused: the same document without it reads as 1.0 reads it.
            let bare = text.trim_start_matches(BOM);
            let want = legacy(bare);
            if reader == Reader::Organization && !matches!(&want, Outcome::Value(Json::Object(_))) {
                continue; // the organization reader reads a mapping only
            }
            assert_eq!(
                read(reader, bare.as_bytes()).await,
                want,
                "{} without the mark on {name}",
                reader.label()
            );
        }
    }
}

/// The entries of [`MARK_FIRST_LINE_ACCEPTED`] that the organization reader refuses whatever stands
/// before them (its root must be a mapping, and it reads no null): it refuses each of them with the
/// mark and without it, so the mark is not why.
const ORGANIZATION_REFUSES: &[&str] = &[
    "one item",
    "one explicit key",
    "flow sequence over lines",
    "quoted scalar",
    "mark alone, then a sequence",
    "start and a scalar",
];

#[tokio::test]
async fn every_reader_reads_a_marked_document_1_0_reads_with_1_0s_value() {
    for (name, text) in MARK_FIRST_LINE_ACCEPTED {
        let want = legacy(text);
        assert!(matches!(want, Outcome::Value(_)), "1.0 on {name}");
        for reader in READERS {
            let got = read(reader, text.as_bytes()).await;
            if reader == Reader::Organization && ORGANIZATION_REFUSES.contains(name) {
                assert!(
                    matches!(got, Outcome::Refused { .. }),
                    "organization on {name}"
                );
                let bare = read(reader, text.trim_start_matches(BOM).as_bytes()).await;
                assert!(
                    matches!(bare, Outcome::Refused { .. }),
                    "organization without the mark on {name}"
                );
            } else {
                assert_eq!(got, want, "{} on {name}", reader.label());
            }
        }
    }
}

#[tokio::test]
async fn a_first_line_mark_keeps_the_refusal_after_a_separator_is_corrected() {
    for separator in [LS, PS] {
        for end in ["\n", NEL] {
            let text = format!("{BOM}k: 'a{separator}b'{end}j: 1\n");
            assert!(
                matches!(legacy(&text), Outcome::Refused { .. }),
                "1.0 {}",
                esc(&text)
            );
            for reader in READERS {
                assert!(
                    matches!(read(reader, text.as_bytes()).await, Outcome::Refused { .. }),
                    "{} {}",
                    reader.label(),
                    esc(&text)
                );
            }
            // The mark alone on its line is the positive control: 1.0 reads it, whole.
            let control = text.replacen(BOM, &format!("{BOM}\n"), 1);
            let want = legacy(&control);
            assert!(matches!(want, Outcome::Value(_)), "1.0 {}", esc(&control));
            for reader in READERS {
                assert_eq!(
                    read(reader, control.as_bytes()).await,
                    want,
                    "{} {}",
                    reader.label(),
                    esc(&control)
                );
            }
        }
    }
}

#[tokio::test]
async fn a_mark_beside_a_separator_that_is_corrected_reads_as_1_0_reads_it() {
    for separator in [LS, PS] {
        for text in [
            format!("{BOM}\nk: 'a{separator}b'\nj: 'c{NEL}  d'\n"),
            format!("{BOM}k: 'a{separator}b' # a comment\n"),
            format!("{BOM}\nk: \"a\\x41\\u00e9\\n{separator} b\"\nj: |\n  l{NEL}  m\n"),
        ] {
            let want = legacy(&text);
            assert!(matches!(want, Outcome::Value(_)), "1.0 {}", esc(&text));
            for reader in READERS {
                assert_eq!(
                    read(reader, text.as_bytes()).await,
                    want,
                    "{} {}",
                    reader.label(),
                    esc(&text)
                );
            }
        }
    }
}

#[tokio::test]
async fn the_block_paths_of_a_marked_document_are_those_of_the_text_the_readers_parse() {
    // The readers parse the mark as one column of the first line (a space where it stood); they do
    // not delete it. The coordinates the Q2 proof uses are those of that text. A whitespace-only
    // block is read as "\n" by the readers and "" by 1.0, so each path found is a leaf where the
    // two values differ, and no other leaf differs.
    for (doc, want) in [
        (format!("{BOM}k: |\n  \n\n"), vec!["/k"]),
        (format!("{BOM}\nk: |\n\n  \n\n"), vec!["/k"]),
        (format!("{BOM}- >\n  \n\n"), vec!["/0"]),
        (format!("{BOM}\n--- |\n  \n\n"), vec![""]),
        // `BOM--- |` is the plain string `--- |` (1.0 reads it so, and so does every reader): no
        // block scalar opens there, so no path.
        (format!("{BOM}--- |\n  \n\n"), vec![]),
    ] {
        let found = whitespace_only_block_paths(&doc);
        assert_eq!(found, want, "{}", esc(&doc));
        // The same coordinates as on the text the product hands the parser.
        let prepared = orch_core::definition_yaml::prepare_text(&doc).unwrap();
        assert_eq!(
            block_paths_in(&prepared, &doc),
            want,
            "prepared {}",
            esc(&doc)
        );
        let (Outcome::Value(w), Outcome::Value(g)) =
            (legacy(&doc), read(Reader::Shared, doc.as_bytes()).await)
        else {
            panic!("a document 1.0 and the shared reader read: {}", esc(&doc));
        };
        let differing = q2_whitespace_only_blocks(&w, &g);
        assert_eq!(differing, Some(found), "{}", esc(&doc));
    }
}
