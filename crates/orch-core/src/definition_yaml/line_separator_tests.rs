//! Raw LS and PS on the ordinary readers: the correction against libyaml (the 1.0 reader), the
//! refusals it names, and the live-byte ledger that bounds it (E26).

use super::line_separators::{
    ALLOWANCE_FIXED_BYTES, BREAK_BYTES, FRAME_BYTES, FRAMES_MAX, Fixed, LOOKAHEAD_CHARS, Ledger,
    MEMORY_RULE, PARSER_BYTES_PER_SOURCE_BYTE, PARSER_FIXED_BYTES, RULE, SCALAR_FIXED_BYTES, Term,
    block_edit, block_header, block_scalar, flow_scalar, parser_bytes, quoted_edit,
    quoted_value_bytes, read_text, scalar_bytes, window,
};
use super::{
    BudgetRefusal, SeparatorLedger, YamlLimits, parse_definition_yaml_bytes,
    parse_definition_yaml_bytes_scratch, parse_yaml_bytes, parse_yaml_bytes_scratch, walk_text,
};
use crate::error::Error;
use serde_json::{Value as Json, json};
use std::path::Path;

thread_local! {
    /// The limits of the ledgers the default entry points made on this thread, newest last.
    static DEFAULT_LIMITS: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Called by the default entry points (in test builds) with the ledger they made.
pub(super) fn note_default_ledger(ledger: &Ledger) {
    DEFAULT_LIMITS.with(|limits| limits.borrow_mut().push(ledger.limit()));
}

const LS: &str = "\u{2028}";
const PS: &str = "\u{2029}";
const NEL: &str = "\u{85}";

/// What a reader made of a document: its value, or that it refused. The words of a refusal
/// differ by reader and by pass, so two refusals are one outcome.
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Value(Json),
    Refused,
}

impl Outcome {
    /// `V:<json>` or `R`, with the characters a terminal or a table cannot show escaped.
    fn render(&self) -> String {
        match self {
            Outcome::Value(v) => format!("V:{}", v.to_string().escape_debug()),
            Outcome::Refused => "R".to_owned(),
        }
    }
}

/// The 1.0 reader (libyaml) on the original `text`, including its leading byte-order mark:
/// the value after merge keys, or a refusal.
fn legacy(text: &str) -> Outcome {
    let parsed = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(text).and_then(|mut v| {
        v.apply_merge()?;
        Ok(v)
    });
    match parsed.ok().and_then(|v| serde_json::to_value(&v).ok()) {
        Some(json) => Outcome::Value(json),
        None => Outcome::Refused,
    }
}

async fn shared(text: &str) -> Outcome {
    match parse_yaml_bytes(Path::new("doc.yml"), text.as_bytes()).await {
        Ok(v) => serde_json::to_value(&v).map_or(Outcome::Refused, Outcome::Value),
        Err(_) => Outcome::Refused,
    }
}

async fn strict(text: &str) -> Outcome {
    match parse_definition_yaml_bytes(Path::new("doc.yml"), text.as_bytes()).await {
        Ok(v) => Outcome::Value(v),
        Err(_) => Outcome::Refused,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Same,
    BothRefused,
    Stricter,
    Lax,
    Different,
}

fn class(want: &Outcome, got: &Outcome) -> Class {
    match (want, got) {
        (Outcome::Value(a), Outcome::Value(b)) if a == b => Class::Same,
        (Outcome::Refused, Outcome::Refused) => Class::BothRefused,
        (Outcome::Value(_), Outcome::Refused) => Class::Stricter,
        (Outcome::Refused, Outcome::Value(_)) => Class::Lax,
        _ => Class::Different,
    }
}

/// The refusal of the shared reader on `text`, if it refused with the named rule.
async fn named_refusal(text: &str) -> Option<BudgetRefusal> {
    let err = parse_yaml_bytes(Path::new("doc.yml"), text.as_bytes())
        .await
        .err()?;
    let Error::Serde { source, .. } = &err else {
        return None;
    };
    source.downcast_ref::<BudgetRefusal>().copied()
}

fn with(template: &str, b: &str) -> String {
    template.replace("{B}", b)
}

// ---------------------------------------------------------------------------------------------
// What is corrected, with 1.0's value written out.

#[tokio::test]
async fn a_raw_ls_or_ps_in_a_quoted_value_reads_as_1_0_reads_it() {
    // The template, and the value libyaml gives it (`{B}` is the break in the source, and in the
    // value where libyaml keeps it).
    let cases: [(&str, Json); 16] = [
        // Blanks beside the break are dropped and nothing folds into a space.
        ("k: 'a{B}b'\n", json!({"k": "a{B}b"})),
        ("k: 'a{B} b'\n", json!({"k": "a{B}b"})),
        ("k: 'a {B}b'\n", json!({"k": "a{B}b"})),
        ("k: 'a \t{B}\t b'\n", json!({"k": "a{B}b"})),
        ("k: '{B}ab'\n", json!({"k": "{B}ab"})),
        ("k: 'ab{B}'\n", json!({"k": "ab{B}"})),
        ("k: '{B}'\n", json!({"k": "{B}"})),
        // An LS first and then an LF: both stay, the LF is not folded.
        ("k: 'a{B}\n  b'\n", json!({"k": "a{B}\nb"})),
        // An LF first and then an LS: the LF is the fold that is dropped.
        ("k: 'a\n  {B}b'\n", json!({"k": "a{B}b"})),
        ("k: \"a{B} b\"\n", json!({"k": "a{B}b"})),
        ("k: \"a\\\n  {B}b\"\n", json!({"k": "a{B}b"})),
        ("- 'x{B}y'\n", json!(["x{B}y"])),
        ("k: ['a{B} b', c]\n", json!({"k": ["a{B}b", "c"]})),
        (
            "a:\n  b: 'p{B} q'\n  c: 1\n",
            json!({"a": {"b": "p{B}q", "c": 1}}),
        ),
        (
            "a: &x 'p{B} q'\nb: *x\n",
            json!({"a": "p{B}q", "b": "p{B}q"}),
        ),
        // A quote and a backslash in the value are data, not syntax, in what the reader parses.
        (
            "k: 'it''s{B} \"q\" \\ done'\n",
            json!({"k": "it's{B}\"q\" \\ done"}),
        ),
    ];
    for b in [LS, PS] {
        for (template, want) in &cases {
            let text = with(template, b);
            let want = Outcome::Value(serde_json::from_str(&with(&want.to_string(), b)).unwrap());
            assert_eq!(legacy(&text), want, "1.0 {text:?}");
            assert_eq!(shared(&text).await, want, "shared {text:?}");
            assert_eq!(strict(&text).await, want, "strict {text:?}");
        }
    }
}

#[tokio::test]
async fn a_raw_ls_or_ps_in_a_block_value_reads_as_1_0_reads_it() {
    // What the 1.0 writer leaves in a file: a literal block with a raw LS or PS on a line.
    let cases: [(&str, Json); 8] = [
        ("k: |-\n  a{B}  b\nj: 1\n", json!({"k": "a{B}b", "j": 1})),
        ("k: |\n  a{B}  b\nj: 1\n", json!({"k": "a{B}b\n", "j": 1})),
        ("k: >\n  a{B}  b\nj: 1\n", json!({"k": "a{B}b\n", "j": 1})),
        ("k: |\n  a{B}\n  b\n", json!({"k": "a{B}\nb\n"})),
        // The break stands on a line of its own: libyaml reads an empty line.
        ("k: |\n  {B}\nj: 1\n", json!({"k": "", "j": 1})),
        (
            "k: |+\n  a\n  {B}\n\nj: 1\n",
            json!({"k": "a\n{B}\n\n", "j": 1}),
        ),
        (
            "- k: |-\n    a{B}    b\n  j: 1\n",
            json!([{"k": "a{B}b", "j": 1}]),
        ),
        ("k: |2-\n   x{B}   y\n", json!({"k": " x{B} y"})),
    ];
    for b in [LS, PS] {
        for (template, want) in &cases {
            let text = with(template, b);
            let want = Outcome::Value(serde_json::from_str(&with(&want.to_string(), b)).unwrap());
            assert_eq!(legacy(&text), want, "1.0 {text:?}");
            assert_eq!(shared(&text).await, want, "shared {text:?}");
            assert_eq!(strict(&text).await, want, "strict {text:?}");
        }
    }
}

#[tokio::test]
async fn a_block_header_is_not_a_pipe_or_an_angle_bracket_in_a_key_a_comment_or_a_tag() {
    // The `|` and `>` of a key or a comment look like a header to a reader of the line; the header
    // is the one that opens the scalar. The mapping around it stays whole.
    let cases: [(&str, Json); 12] = [
        (
            "a|#b: |\n  t{B}  d\nz: 1\n",
            json!({"a|#b": "t{B}d\n", "z": 1}),
        ),
        (
            "\"a |#b\": |-\n  t{B}  d\nz: 1\n",
            json!({"a |#b": "t{B}d", "z": 1}),
        ),
        (
            "'a |#b': >\n  t{B}  d\nz: 1\n",
            json!({"a |#b": "t{B}d\n", "z": 1}),
        ),
        (
            "\"a > # b >\": >2\n   t{B}   d\nz: 1\n",
            json!({"a > # b >": " t{B} d\n", "z": 1}),
        ),
        (
            "\"a |\": | # c |\n  t{B}  d\nz: 1\n",
            json!({"a |": "t{B}d\n", "z": 1}),
        ),
        (
            "k: | # c | d\n  t{B}  d\nz: 1\n",
            json!({"k": "t{B}d\n", "z": 1}),
        ),
        (
            "k: |  # |\n  t{B}  d\nz: 1\n",
            json!({"k": "t{B}d\n", "z": 1}),
        ),
        (
            "\"a |#b\": &x |\n  t{B}  d\nz: *x\n",
            json!({"a |#b": "t{B}d\n", "z": "t{B}d\n"}),
        ),
        (
            "- \"a |#b\": |\n    t{B}    d\n  z: 1\n",
            json!([{"a |#b": "t{B}d\n", "z": 1}]),
        ),
        (
            "- |\n  t{B}  d\n- \"a |#b\": 1\n",
            json!(["t{B}d\n", {"a |#b": 1}]),
        ),
        ("--- |\n  t{B}  d\n", json!("t{B}d\n")),
        (
            "k:\n  # | >\n\n  |\n  t{B}  d\nz: 1\n",
            json!({"k": "t{B}d\n", "z": 1}),
        ),
    ];
    for b in [LS, PS] {
        for (template, want) in &cases {
            let text = with(template, b);
            let want = Outcome::Value(serde_json::from_str(&with(&want.to_string(), b)).unwrap());
            assert_eq!(legacy(&text), want, "1.0 {text:?}");
            assert_eq!(shared(&text).await, want, "shared {text:?}");
            assert_eq!(strict(&text).await, want, "strict {text:?}");
        }
    }
}

#[test]
fn the_header_is_chosen_after_the_previous_events_source_and_proved_from_what_leads_it() {
    // The source of the key, and where it ends: the event before the block's.
    let body = "\"a |#b\": |\n  t\u{2028}  d\n";
    let key_end = body.find(':').unwrap();
    let (start, end) = (body.find("\n  t").unwrap() + 1, body.len());
    let header = body.find(": |").unwrap() + 2;
    let mut ledger = Ledger::new(usize::MAX);
    let edit = block_edit(body, start, end, 2, true, key_end, &mut ledger).unwrap();
    assert_eq!(edit.from, header);

    // Without the key's end the first `|` is the one in the key, behind text that does not lead a
    // header: not proved, and never taken.
    let mut ledger = Ledger::new(usize::MAX);
    let refused = block_edit(body, start, end, 2, true, 0, &mut ledger)
        .err()
        .unwrap();
    assert_eq!(refused.rule, RULE);

    // A `|` glued to text is part of that text; a comment's `|` is not a header.
    for (body, floor, header) in [
        ("a|: |\n  t\u{2028}  d\n", 3, "a|: ".len()),
        ("a: |  # | x |\n  t\u{2028}  d\n", 1, "a: ".len()),
        ("a: &x !!str |\n  t\u{2028}  d\n", 1, "a: &x !!str ".len()),
        ("- - |\n    t\u{2028}  d\n", 0, "- - ".len()),
        ("? |\n  t\u{2028}  d\n", 0, "? ".len()),
        ("|\n t\u{2028}  d\n", 0, 0),
        // A `|` inside a tag that looks like a header's start is text: the header is the last one.
        ("a: !x|#y |\n  t\u{2028}  d\n", 1, "a: !x|#y ".len()),
        // The header on a line of its own, after a comment that holds a `|`.
        ("a: # | x\n  |\n  t\u{2028}  d\n", 1, "a: # | x\n  ".len()),
    ] {
        let start = body
            .rfind("  t")
            .unwrap_or_else(|| body.find('\n').unwrap() + 1);
        assert_eq!(
            block_header(body, start, true, floor),
            Some(header),
            "{body:?}"
        );
    }

    // Anything else between the key and the indicator (a comment, a word) is not proved.
    for body in ["a: word |\n  t\u{2028}  d\n", "a: |x |\n  t\u{2028}  d\n"] {
        let start = body.rfind("  t").unwrap();
        assert_eq!(block_header(body, start, true, 1), None, "{body:?}");
    }
}

#[tokio::test]
async fn the_corrected_text_keeps_a_byte_order_mark_a_nel_and_every_other_byte() {
    // The BOM and a NEL beside the break; escapes and a tag; a second pair after the scalar.
    for text in [
        format!("\u{feff}\nk: 'a{LS}b'\nj: 'c{NEL}  d'\n"),
        format!("k: 'a{LS}b' # a comment\nj:{NEL}  1\n"),
        format!("k: \"a\\x41\\u00e9\\n{PS} b\"\nj: |\n  l{NEL}  m\n"),
        format!("a: !!str 'p{LS} q'\nb: [\"x{PS}y\"]\n"),
    ] {
        let want = legacy(&text);
        assert!(matches!(want, Outcome::Value(_)), "{text:?}");
        assert_eq!(shared(&text).await, want, "{text:?}");
    }
}

// E63 also applies when correction is needed: no BOM stripping in the 1.0 reference, and
// a mark alone on its line keeps the positive correction case above.
#[tokio::test]
async fn a_first_line_mark_keeps_the_legacy_refusal_after_separator_correction() {
    for separator in [LS, PS] {
        for end in ["\n", NEL] {
            let text = format!("\u{feff}k: 'a{separator}b'{end}j: 1\n");
            assert_eq!(legacy(&text), Outcome::Refused, "{text:?}");
            assert_eq!(shared(&text).await, Outcome::Refused, "{text:?}");
            assert_eq!(strict(&text).await, Outcome::Refused, "{text:?}");
            let control = text.replacen('\u{feff}', "\u{feff}\n", 1);
            let want = legacy(&control);
            assert!(matches!(want, Outcome::Value(_)), "{control:?}");
            assert_eq!(shared(&control).await, want, "{control:?}");
            assert_eq!(strict(&control).await, want, "{control:?}");
        }
    }
}

// ---------------------------------------------------------------------------------------------
// What is refused, by name.

#[tokio::test]
async fn a_raw_ls_or_ps_that_cannot_be_proven_is_refused_by_name() {
    let cases = [
        // A plain scalar ends at it, and where it ends depends on the column.
        "k: a{B}b\n",
        "k: a{B}\n  b\n",
        // An implicit key may not span a line to libyaml.
        "'a{B}b': v\n",
        "\"a{B} b\": v\n",
        "{'a{B}b': 1}\n",
        "? 'a{B}b'\n: v\n",
        // A comment, a directive, a gap between tokens, the end of a document.
        "# c{B}d\nk: v\n",
        "k: v # c{B}\n",
        "k: 'v' # c{B}d\n",
        "%YAML 1.1{B}---\nk: v\n",
        "a: 1{B}b: 2\n",
        "a: [1,{B}2]\n",
        "a: 1\n...{B}",
        // A block scalar's header, and a line that ends it where the other parser does not.
        "k: | # c{B}  a\n  x\n",
        "k: |{B}  a\n",
        "k: >\n  a\n{B}  b\n",
        "k: |-\n  {B}#\nj: 1\n",
        // Inside a quoted scalar libyaml refuses a document indicator after the break.
        "k: 'a{B}--- b'\n",
        // An escape after a backslash is a line continuation to libyaml only.
        "k: \"a\\{B}b\"\n",
        // A bare scalar at column 0 is not proven.
        "'a{B}b'\n",
        // The safe parser itself refuses the text, wherever it does so.
        "k: 'unterminated{B}\n",
        "k: [1, 2{B}\n",
        "k: 'a{B}b'\nj: [1, 2\n",
        // A character libyaml's reader refuses is not hidden by rewriting the scalar around it.
        "k: 'a{B}\u{1}b'\n",
        "k: \"a\u{7}{B}b\"\n",
        "k: |\n  a{B}\u{1}b\n",
    ];
    for b in [LS, PS] {
        for template in cases {
            let text = with(template, b);
            let refusal = named_refusal(&text)
                .await
                .unwrap_or_else(|| panic!("not refused by a budget rule: {text:?}"));
            assert_eq!(
                (refusal.rule, refusal.limit, refusal.observed),
                (RULE, 0, 1),
                "{text:?}"
            );
            assert_eq!(strict(&text).await, Outcome::Refused, "{text:?}");
            // Never a value the 1.0 reader does not give it.
            assert_eq!(shared(&text).await, Outcome::Refused, "{text:?}");
        }
    }
}

#[tokio::test]
async fn the_refusal_names_the_rule_and_does_not_quote_the_document() {
    let secret = "synthetic-marker-4711";
    let text = format!("k: {secret}{LS}x\n");
    let err = parse_yaml_bytes(Path::new("doc.yml"), text.as_bytes())
        .await
        .unwrap_err();
    let said = format!("{err:#}");
    assert!(said.contains("line_break"), "{said}");
    assert!(!said.contains(secret), "{said}");
    let err = parse_definition_yaml_bytes(Path::new("doc.yml"), text.as_bytes())
        .await
        .unwrap_err();
    let said = format!("{err:#}");
    assert!(said.contains("line_break"), "{said}");
    assert!(!said.contains(secret), "{said}");
}

// ---------------------------------------------------------------------------------------------
// The emulation of libyaml's scalar scanners, against libyaml.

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

/// The inside of a quoted scalar, from pieces that include every break libyaml knows.
fn quoted_body(rng: &mut Rng, single: bool) -> String {
    let mut parts: Vec<&str> = vec![
        "a", "b", "xy", " ", "  ", "\t", "\n", "\n  ", "\n    ", "\r\n  ", "\r", LS, PS, LS, PS,
        NEL, "é", "#", ":", "-", ",", "[", "]", "{", "}", "---", "...", "\u{a0}", "𝄞",
    ];
    if single {
        parts.extend(["''", "''"]);
    } else {
        parts.extend([
            "\\\\",
            "\\L",
            "\\P",
            "\\N",
            "\\_",
            "\\x41",
            "\\u2028",
            "\\U0001D11E",
            "\\n",
            "\\\n  ",
            "\\\r\n  ",
            "\\\"",
            "\\t",
            "\\ ",
            "\\0",
            "\\e",
            "\\/",
        ]);
    }
    let n = 1 + rng.below(8);
    (0..n).map(|_| rng.pick(&parts)).collect()
}

fn block_body(rng: &mut Rng, indent: usize) -> String {
    // A tab where the indentation ends is refused by libyaml and not by the safe parser, with or
    // without an LS; it is left out so that every difference seen here is the LS or PS's.
    let parts = [
        "a", "b b", " ", "  x", "\n", "\n ", "\n  ", "\n\n", LS, PS, "é", "#", "- ", ": ", NEL,
        "\r\n", "\r", "\n\n ", "t\tu",
    ];
    let pad = " ".repeat(indent);
    let n = 1 + rng.below(6);
    let mut s = pad.clone();
    for _ in 0..n {
        s.push_str(&rng.pick(&parts).replace('\n', &format!("\n{pad}")));
    }
    s.push('\n');
    s
}

#[test]
fn the_flow_scanner_reads_a_quoted_scalar_as_libyaml_does() {
    // Whole-document agreement on `k: <quoted>`: wherever libyaml reads the document, the
    // scanner finds the same value and ends at the closing quote; wherever it refuses, so
    // does the scanner.
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let (mut agreed, mut refused, mut with_separator) = (0, 0, 0);
    for round in 0..60_000 {
        let single = round % 2 == 0;
        let q = if single { "'" } else { "\"" };
        let body = quoted_body(&mut rng, single);
        let doc = format!("k: {q}{body}{q}\nj: 1\n");
        let src = &doc["k: ".len()..];
        let got = flow_scalar(src, single);
        match (legacy(&doc), got) {
            (Outcome::Value(v), Some(flow)) => {
                assert_eq!(v["k"], json!(flow.value), "{doc:?}");
                assert_eq!(&src[flow.len - 1..flow.len], q, "{doc:?}");
                agreed += 1;
                with_separator +=
                    usize::from(doc.contains([LS.chars().next().unwrap(), '\u{2029}']));
            }
            (Outcome::Refused, None) => refused += 1,
            (want, got) => panic!("{doc:?}: 1.0 {want:?}, scanner {got:?}"),
        }
    }
    eprintln!("flow: agreed {agreed} refused {refused} with_separator {with_separator}");
    assert!(agreed > 5_000 && refused > 200 && with_separator > 2_000);
}

#[test]
fn the_block_scanner_reads_a_block_scalar_as_libyaml_does() {
    // A literal or folded scalar under a top-level key, with the indentation the safe parser
    // would report (the column of the first content line).
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    let (mut agreed, mut skipped, mut with_separator) = (0, 0, 0);
    for round in 0..60_000 {
        let literal = round % 2 == 0;
        let ind = if literal { "|" } else { ">" };
        let header = ind.to_owned() + rng.pick(&["", "-", "+", "2", "-2", "3+", " # c"]);
        let explicit = header.chars().any(|c| c.is_ascii_digit());
        let indent = 2 + rng.below(2);
        let body = block_body(&mut rng, indent);
        let doc = format!("k: {header}\n{body}j: 1\n");
        let Outcome::Value(want) = legacy(&doc) else {
            skipped += 1;
            continue;
        };
        let src = &doc["k: ".len()..];
        let column = if explicit {
            header.chars().find_map(|c| c.to_digit(10)).unwrap_or(1) as usize
        } else {
            indent
        };
        let Some(block) = block_scalar(src, literal, column) else {
            skipped += 1;
            continue;
        };
        // The scalar ends where libyaml goes on scanning: what follows is `j: 1`.
        if !src[block.resume..].starts_with("j: 1") {
            skipped += 1;
            continue;
        }
        assert_eq!(want["k"], json!(block.value), "{doc:?}");
        agreed += 1;
        with_separator += usize::from(doc.contains([LS.chars().next().unwrap(), '\u{2029}']));
    }
    assert!(
        agreed > 4_000 && with_separator > 1_000,
        "{agreed} {with_separator} {skipped}"
    );
}

// ---------------------------------------------------------------------------------------------
// Generated documents through the readers.

fn scalar_value(rng: &mut Rng, depth: usize) -> String {
    let single = rng.below(2) == 0;
    let q = if single { "'" } else { "\"" };
    match rng.below(9) {
        0 | 1 => format!("{q}{}{q}", quoted_body(rng, single)),
        2 => format!("!!str {q}{}{q}", quoted_body(rng, single)),
        3 => {
            let header = rng.pick(&["|", ">", "|-", ">+", "|2", "|+", ">-"]);
            format!("{header}\n{}", block_body(rng, 2 + 2 * depth).trim_end())
        }
        4 => format!("[{q}{}{q}, c]", quoted_body(rng, single)),
        5 => format!("a{}b", rng.pick(&[LS, PS])),
        6 => rng.pick(&["plain", "1", "true", "~", "a b"]).to_owned(),
        7 => format!("&x {q}{}{q}", quoted_body(rng, single)),
        _ => format!(
            "{q}{}{q} # c{}",
            quoted_body(rng, single),
            rng.pick(&["", LS, "d"])
        ),
    }
}

fn generated_document(rng: &mut Rng) -> String {
    let mut out = String::new();
    if rng.below(8) == 0 {
        out.push('\u{feff}');
    }
    if rng.below(12) == 0 {
        out.push_str(rng.pick(&["---\n", "%YAML 1.1\n---\n", "# c\n"]));
    }
    for i in 0..1 + rng.below(4) {
        let key = match rng.below(10) {
            0 => format!("'k{i}{}'", rng.pick(&["", LS])),
            1 => format!("\"k{i}\""),
            _ => format!("k{i}"),
        };
        match rng.below(6) {
            0 => {
                out.push_str(&format!("{key}:\n  n{i}: {}\n", scalar_value(rng, 1)));
            }
            1 => {
                out.push_str(&format!("{key}:\n  - {}\n  - z\n", scalar_value(rng, 1)));
            }
            _ => {
                out.push_str(&format!("{key}: {}\n", scalar_value(rng, 0)));
            }
        }
        if rng.below(10) == 0 {
            out.push_str(rng.pick(&["*x\n", "z: *x\n", "# n\n"]));
        }
    }
    out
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
/// neither.
fn whitespace_only_block_paths(doc: &str) -> Vec<String> {
    use saphyr_parser::{Event, ScalarStyle};
    let body = doc.strip_prefix('\u{feff}').unwrap_or(doc);
    let mut ledger = Ledger::for_source(doc.len());
    let prepared = walk_text(doc.len(), body, &mut ledger).unwrap();
    let body = prepared.canonical();
    let mut offsets: Vec<usize> = body.char_indices().map(|(at, _)| at).collect();
    offsets.push(body.len());
    let mut open: Vec<Open> = Vec::new();
    let mut found = Vec::new();
    for event in prepared.events() {
        let (event, span, _) = event.unwrap_or_else(|e| panic!("{doc:?}: {e}"));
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

/// Whether every one of `paths` is the path of a whitespace-only block scalar of `doc`.
fn bound_to_blocks(doc: &str, paths: &[String]) -> bool {
    let blocks = whitespace_only_block_paths(doc);
    paths.iter().all(|path| blocks.contains(path))
}

/// Whether the control (the document with a letter for each LS and PS) differs from 1.0 at exactly
/// `paths`, the paths at which the document's own outcome differs: the same paths, not the same number
/// of them.
fn control_differs_at(paths: &[String], control_want: &Json, control_got: &Json) -> bool {
    q2_whitespace_only_blocks(control_want, control_got).as_deref() == Some(paths)
}

/// One generated reader outcome that differs from 1.0 where the reader reads and 1.0 does not, or
/// reads another value, and the signed Q2 shape that it is. `control` is the same document with
/// an ordinary letter for every LS and PS.
struct Disposition {
    reader: &'static str,
    doc: String,
    want: Outcome,
    got: Outcome,
    control_want: Outcome,
    control_got: Outcome,
    /// The YAML paths (JSON pointers) at which the reader and 1.0 differ, each a signed block.
    paths: Vec<String>,
}

/// The generated documents: the corpus of [`generated_documents_read_as_1_0_reads_them_or_are_refused`].
fn generated_corpus() -> Vec<String> {
    let mut rng = Rng(0xdead_beef_cafe_f00d);
    (0..20_000)
        .map(|_| generated_document(&mut rng))
        .filter(|doc| doc.contains([LS.chars().next().unwrap(), '\u{2029}']))
        .collect()
}

#[tokio::test]
async fn generated_documents_read_as_1_0_reads_them_or_are_refused() {
    // No document is waived because the same kind of difference exists elsewhere. A reader outcome
    // is the 1.0 value, or a refusal (1.0's or not), or it is a difference of exactly one signed
    // kind: a whitespace-only block scalar (Q2, R-3), and then it is proved to be only that.
    let mut counts = std::collections::BTreeMap::new();
    let mut named = 0usize;
    let mut dispositions: Vec<Disposition> = Vec::new();
    for doc in generated_corpus() {
        let want = legacy(&doc);
        // The same document with an ordinary letter for each LS and PS: the control.
        let control = doc.replace([LS.chars().next().unwrap(), '\u{2029}'], "x");
        let control_want = legacy(&control);
        for (label, got, control_got) in [
            ("shared", shared(&doc).await, shared(&control).await),
            ("strict", strict(&doc).await, strict(&control).await),
        ] {
            let c = class(&want, &got);
            *counts.entry((label, c)).or_insert(0usize) += 1;
            if matches!(c, Class::Same | Class::BothRefused | Class::Stricter) {
                continue;
            }
            let (Outcome::Value(w), Outcome::Value(g)) = (&want, &got) else {
                panic!("{label} {c:?} is not a Q2 shape: {doc:?}\n  1.0 {want:?}\n  got {got:?}");
            };
            // 1. Every difference is a signed Q2 leaf (`""` for 1.0, `"\n"` for the reader), and with
            //    those leaves aside the two values are equal: the value of every LS and PS in the
            //    document is 1.0's. These are the exact paths that differ.
            let paths = q2_whitespace_only_blocks(w, g)
                .filter(|paths| !paths.is_empty())
                .unwrap_or_else(|| {
                    panic!("{label}: not only Q2 leaves: {doc:?}\n  1.0 {want:?}\n  got {got:?}")
                });
            // 2. Each of those paths is the path of a whitespace-only block scalar of this document,
            //    as the safe parser's events name it: the difference is that block's, not another
            //    leaf's that a block elsewhere in the document would excuse.
            assert!(
                bound_to_blocks(&doc, &paths),
                "{label}: {paths:?} are not all whitespace-only blocks ({:?}): {doc:?}",
                whitespace_only_block_paths(&doc)
            );
            // 3. The control (no LS or PS at all) differs from 1.0 at exactly the same paths: the
            //    difference does not come from the separators.
            let (Outcome::Value(cw), Outcome::Value(cg)) = (&control_want, &control_got) else {
                panic!("{label}: the control is not read: {control:?}");
            };
            assert!(
                control_differs_at(&paths, cw, cg),
                "{label}: the control differs elsewhere: {control:?}"
            );
            dispositions.push(Disposition {
                reader: label,
                doc: doc.clone(),
                want: want.clone(),
                got: got.clone(),
                control_want: control_want.clone(),
                control_got: control_got.clone(),
                paths,
            });
        }
        named += usize::from(named_refusal(&doc).await.is_some_and(|r| r.rule == RULE));
    }
    let same = |label| counts.get(&(label, Class::Same)).copied().unwrap_or(0);
    assert!(
        same("shared") > 1_500 && same("strict") > 1_000,
        "{counts:?}"
    );
    assert!(named > 1_000, "{named}");
    // The corpus is deterministic. The lower slices leave 26 signed Q2 shapes (14 shared, 12
    // strict). E50 admits further column-zero values: 12 more (8 shared, 4 strict), each with the
    // exact Q2 leaf/path and separator-free control proved above. Nine more that an earlier
    // spelling of E50 listed (5 shared, 4 strict) are not here: each starts with a mark and a
    // first-line block collection that continues at column 0, which 1.0 refuses (E63), so both
    // readers refuse it too and the document is no difference.
    assert_eq!(dispositions.len(), 38, "{counts:?}");
    for (reader, n) in [("shared", 22), ("strict", 16)] {
        assert_eq!(
            dispositions.iter().filter(|d| d.reader == reader).count(),
            n,
            "{reader}"
        );
    }
    assert!(!counts.keys().any(|(_, c)| *c == Class::Lax));
    if let Ok(file) = std::env::var("E48_DISPOSITIONS") {
        let rows: String = dispositions
            .iter()
            .map(|d| {
                format!(
                    "{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                    d.reader,
                    d.doc.escape_debug(),
                    d.want.render(),
                    d.got.render(),
                    d.control_want.render(),
                    d.control_got.render(),
                    d.paths.join(",")
                )
            })
            .collect();
        std::fs::write(file, rows).unwrap();
    }
    eprintln!(
        "generated: {counts:?} named {named} q2 {}",
        dispositions.len()
    );
}

// ---------------------------------------------------------------------------------------------
// E26: the ledger, its terms, their capacities and their lifetimes.

#[test]
fn the_ledger_sums_its_terms_and_refuses_over_its_allowance_inclusively() {
    let mut ledger = Ledger::new(10);
    ledger.charge(Term::Source, 4).unwrap();
    ledger.charge(Term::Canonical, 4).unwrap();
    ledger.charge(Term::Output, 2).unwrap();
    assert_eq!(ledger.peak(), 10);
    assert_eq!(ledger.refused_at(), None);
    let refusal = ledger.charge(Term::Output, 1).unwrap_err();
    assert_eq!(
        (refusal.rule, refusal.limit, refusal.observed),
        (MEMORY_RULE, 10, 11)
    );
    assert_eq!(ledger.refused_at(), Some(Term::Output));
    // A refused charge changes nothing.
    assert_eq!(ledger.live_of(Term::Output), 2);
    ledger.release(Term::Canonical, 4);
    ledger.charge(Term::Output, 4).unwrap();
    assert_eq!((ledger.live_of(Term::Output), ledger.peak()), (6, 10));
    // `hold` makes a term exactly one size, up or down.
    ledger.hold(Term::Output, 0).unwrap();
    ledger.hold(Term::Scalar, 6).unwrap();
    assert_eq!(ledger.live_of(Term::Scalar), 6);
    assert!(ledger.hold(Term::Scalar, 7).is_err());
    // Releasing more than a term holds never goes below zero.
    ledger.release(Term::Source, 99);
    assert_eq!(ledger.live_of(Term::Source), 0);
    // A walk's end gives back its NEL copy and its parser and nothing else.
    let mut ledger = Ledger::new(100);
    for term in [Term::Source, Term::Canonical, Term::Parser, Term::Output] {
        ledger.charge(term, 5).unwrap();
    }
    ledger.end_walk();
    assert_eq!(
        [Term::Source, Term::Canonical, Term::Parser, Term::Output].map(|t| ledger.live_of(t)),
        [5, 0, 0, 0]
    );
}

#[test]
fn the_ledger_never_wraps() {
    let mut ledger = Ledger::new(usize::MAX);
    ledger.charge(Term::Source, usize::MAX).unwrap();
    let refusal = ledger.charge(Term::Output, 1).unwrap_err();
    assert_eq!(refusal.rule, MEMORY_RULE);
    assert_eq!(refusal.observed, u64::MAX);
    assert_eq!(Ledger::allowance(usize::MAX), usize::MAX);
    assert_eq!(parser_bytes(usize::MAX), usize::MAX);
    assert_eq!(scalar_bytes(usize::MAX, true), usize::MAX);
    assert_eq!(scalar_bytes(usize::MAX, false), usize::MAX);
    assert_eq!(quoted_value_bytes(usize::MAX), usize::MAX);
}

#[test]
fn the_allowance_is_the_sum_of_the_terms_at_the_length_read() {
    // Not a multiple of anything the reader allows: of the text in hand.
    assert_eq!(
        Ledger::allowance(0),
        PARSER_FIXED_BYTES + FRAMES_MAX * FRAME_BYTES + SCALAR_FIXED_BYTES
    );
    assert_eq!(
        Ledger::allowance(1_000) - Ledger::allowance(0),
        1_000 * (1 + 1 + 2 * PARSER_BYTES_PER_SOURCE_BYTE + 4 + 2)
    );
    assert_eq!(ALLOWANCE_FIXED_BYTES, Ledger::allowance(0));
}

/// The peak of the live terms while reading `text`.
fn peak_of(text: &str) -> usize {
    let mut ledger = Ledger::new(usize::MAX);
    read_text(text, 128, &mut ledger).unwrap_or_else(|r| panic!("{r:?} for {text:.70?}"));
    ledger.peak()
}

fn memory_refusal(err: &Error) -> BudgetRefusal {
    let Error::Serde { source, .. } = err else {
        panic!("{err:?}");
    };
    *source.downcast_ref::<BudgetRefusal>().unwrap()
}

/// Documents that exercise distinct correction and complete-reader boundaries.
fn tight_documents() -> Vec<String> {
    let deep = format!("{}'a{LS}b'{}", "[".repeat(40), "]".repeat(40));
    let long = format!("k: '{}{LS}'\n", "\"\\ ".repeat(600));
    let nel = format!("k: 'a{LS}b'\nj: 'x{NEL}  y'\n");
    let block = format!("k: |\n  {}{LS}\n  tail\n", "t\t".repeat(300));
    let many = (0..200)
        .map(|i| format!("k{i}: 'a{PS} b'\n"))
        .collect::<String>();
    let nel_only = format!("k: a{NEL}  b\n");
    let plain = "k: v\n".to_owned();
    vec![deep, long, nel, block, many, nel_only, plain]
}

#[tokio::test]
async fn the_shared_reader_refuses_exactly_one_byte_over_its_allowance() {
    // For each document the allowance that equals its peak admits it and one byte fewer refuses
    // it, through the shared reader's own entry.
    for doc in &tight_documents() {
        let correction_peak = peak_of(doc);
        let limits = YamlLimits::SHARED;
        let mut measured = SeparatorLedger::new(usize::MAX);
        parse_yaml_bytes_scratch(Path::new("d.yml"), doc.as_bytes(), &limits, &mut measured)
            .await
            .unwrap();
        // The corrected identity text is parsed again by the guard and arena. Its parser
        // reservation can exceed the correction's peak when quoting grew the text.
        let peak = measured.peak();
        let mut old = SeparatorLedger::new(correction_peak);
        let old_result =
            parse_yaml_bytes_scratch(Path::new("d.yml"), doc.as_bytes(), &limits, &mut old).await;
        println!(
            "reader-boundary source={} correction={correction_peak} complete={peak} old_phase={:?} old_result={:?}",
            doc.len(),
            old.refused_at(),
            old_result.as_ref().map(|_| ()).map_err(memory_refusal)
        );
        let mut ledger = SeparatorLedger::new(peak);
        parse_yaml_bytes_scratch(Path::new("d.yml"), doc.as_bytes(), &limits, &mut ledger)
            .await
            .unwrap_or_else(|e| panic!("{e:#} at peak {peak} for {doc:.60?}"));
        assert_eq!(ledger.peak(), peak);
        let mut ledger = SeparatorLedger::new(peak - 1);
        let err =
            parse_yaml_bytes_scratch(Path::new("d.yml"), doc.as_bytes(), &limits, &mut ledger)
                .await
                .unwrap_err();
        let refusal = memory_refusal(&err);
        assert_eq!(
            (refusal.rule, refusal.limit),
            (MEMORY_RULE, peak as u64 - 1)
        );
        assert!(refusal.observed >= peak as u64, "{refusal:?}");
        let tight_term = if matches!(doc.len(), 1_809 | 618 | 10 | 5) {
            Term::Parser
        } else {
            Term::Scalar
        };
        assert_eq!(ledger.refused_at(), Some(tight_term), "{doc:.60?}");
        println!(
            "reader-boundary new={peak} accepted=true under={} phase={:?} refusal={refusal:?}",
            peak - 1,
            ledger.refused_at()
        );
        let mut ledger = Ledger::new(correction_peak - 1);
        assert_eq!(
            read_text(doc, 128, &mut ledger).unwrap_err().rule,
            MEMORY_RULE
        );
    }
}

#[tokio::test]
async fn the_strict_reader_refuses_exactly_one_byte_over_either_of_its_allowances() {
    // The strict reader's walk and its shared read each have a ledger; each is tight on its own.
    for doc in &tight_documents() {
        let path = Path::new("d.yml");
        let (mut walk, mut read) = (Ledger::new(usize::MAX), Ledger::new(usize::MAX));
        parse_definition_yaml_bytes_scratch(path, doc.as_bytes(), &mut walk, &mut read)
            .await
            .unwrap_or_else(|e| panic!("{e:#} for {doc:.60?}"));
        let (walk_peak, read_peak) = (walk.peak(), read.peak());
        let correction_peak = peak_of(doc);
        let (mut old_walk, mut old_read) = (Ledger::new(usize::MAX), Ledger::new(correction_peak));
        let old_result =
            parse_definition_yaml_bytes_scratch(path, doc.as_bytes(), &mut old_walk, &mut old_read)
                .await;
        println!(
            "strict-boundary source={} correction={correction_peak} walk={walk_peak} complete={read_peak} old_phase={:?} old_result={:?}",
            doc.len(),
            old_read.refused_at(),
            old_result
                .as_ref()
                .map(|_| ())
                .map_err(|e| format!("{e:#}"))
        );
        // The walk's parser is live with its NEL copy and the source: no more than that.
        assert!(walk_peak >= parser_bytes(doc.len().saturating_sub(1)));
        // Neither is live with the other.
        assert_eq!(walk.live_of(Term::Parser), 0);
        assert_eq!(walk.live_of(Term::Canonical), 0);
        let (mut walk, mut read) = (Ledger::new(walk_peak), Ledger::new(read_peak));
        parse_definition_yaml_bytes_scratch(path, doc.as_bytes(), &mut walk, &mut read)
            .await
            .unwrap_or_else(|e| panic!("{e:#} at {walk_peak} {read_peak} for {doc:.60?}"));
        for (w, r) in [(walk_peak - 1, read_peak), (walk_peak, read_peak - 1)] {
            let (mut walk, mut read) = (Ledger::new(w), Ledger::new(r));
            let err =
                parse_definition_yaml_bytes_scratch(path, doc.as_bytes(), &mut walk, &mut read)
                    .await
                    .unwrap_err();
            let said = format!("{err:#}");
            assert!(said.contains(MEMORY_RULE), "{w} {r}: {said}");
            let tight_term = if matches!(doc.len(), 1_809 | 618 | 10 | 5) {
                Term::Parser
            } else {
                Term::Scalar
            };
            if r < read_peak {
                assert_eq!(read.refused_at(), Some(tight_term));
            }
            println!(
                "strict-boundary source={} walk_limit={w} read_limit={r} walk_phase={:?} read_phase={:?} refusal={said}",
                doc.len(),
                walk.refused_at(),
                read.refused_at()
            );
        }
    }
}

/// Documents exercising every scalar scanner, including shapes whose corrected text makes
/// the complete reader's later parser reservation exceed the correction scratch.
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
async fn each_scanners_charge_is_the_tight_one_under_the_shared_and_strict_readers() {
    // Measure the complete reader, including its post-correction parser. Most cases are
    // tight at Scalar; quoted-break and both block outputs make that later Parser tight.
    // Independently isolate correction below so every scanner still refuses at Scalar.
    let path = Path::new("d.yml");
    for (name, doc) in scratch_documents() {
        let bytes = doc.as_bytes();
        let mut shared_ledger = SeparatorLedger::new(usize::MAX);
        let shared_value =
            parse_yaml_bytes_scratch(path, bytes, &YamlLimits::SHARED, &mut shared_ledger)
                .await
                .unwrap_or_else(|e| panic!("{name}: {e:#}"));
        let peak = shared_ledger.peak();
        assert!(shared_ledger.peak_of(Term::Scalar) > 0, "{name}");
        let mut ledger = SeparatorLedger::new(peak);
        let again = parse_yaml_bytes_scratch(path, bytes, &YamlLimits::SHARED, &mut ledger)
            .await
            .unwrap();
        assert_eq!(again, shared_value, "{name}");
        let mut ledger = SeparatorLedger::new(peak - 1);
        let err = parse_yaml_bytes_scratch(path, bytes, &YamlLimits::SHARED, &mut ledger)
            .await
            .unwrap_err();
        assert_eq!(memory_refusal(&err).rule, MEMORY_RULE, "{name}");
        let tight_term = if matches!(name, "quoted breaks" | "block" | "block breaks") {
            Term::Parser
        } else {
            Term::Scalar
        };
        assert_eq!(ledger.refused_at(), Some(tight_term), "{name}");
        assert_eq!(ledger.live_of(Term::Scalar), 0, "{name}");
        let correction_peak = peak_of(&doc);
        let mut correction = Ledger::new(correction_peak - 1);
        assert_eq!(
            read_text(&doc, 128, &mut correction).unwrap_err().rule,
            MEMORY_RULE
        );
        assert_eq!(correction.refused_at(), Some(Term::Scalar), "{name}");
        println!(
            "scanner-boundary {name} correction={correction_peak} complete={peak} under={} phase={:?} correction_phase={:?}",
            peak - 1,
            ledger.refused_at(),
            correction.refused_at()
        );

        // The strict reader's shared read has its own ledger and the same bound.
        let (mut walk, mut read) = (Ledger::new(usize::MAX), Ledger::new(usize::MAX));
        parse_definition_yaml_bytes_scratch(path, bytes, &mut walk, &mut read)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e:#}"));
        let peak = read.peak();
        let (mut walk, mut read) = (Ledger::new(usize::MAX), Ledger::new(peak));
        parse_definition_yaml_bytes_scratch(path, bytes, &mut walk, &mut read)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e:#}"));
        let (mut walk, mut read) = (Ledger::new(usize::MAX), Ledger::new(peak - 1));
        let err = parse_definition_yaml_bytes_scratch(path, bytes, &mut walk, &mut read)
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains(MEMORY_RULE), "{name}: {err:#}");
        assert_eq!(read.refused_at(), Some(tight_term), "{name}");
    }
}

#[test]
fn every_term_is_charged_before_it_is_allocated_and_in_order() {
    // Raise the allowance a little at a time: the term that is refused first is the one whose
    // charge crosses it, and it moves forward through the order the allocations are made in. A term
    // is refused before its allocation, so nothing past it was made.
    let doc = format!("k: 'a{LS}b'\nj: 'x{NEL}  y'\n");
    let order = [
        Term::Source,
        Term::Canonical,
        Term::Parser,
        Term::Frames,
        Term::Scalar,
        Term::Output,
    ];
    let peak = peak_of(&doc);
    let mut seen = Vec::new();
    let mut last = 0usize;
    for limit in (0..peak).step_by(7) {
        let mut ledger = Ledger::new(limit);
        let err = read_text(&doc, 128, &mut ledger).unwrap_err();
        assert_eq!(err.rule, MEMORY_RULE);
        let term = ledger
            .refused_at()
            .expect("a memory refusal names its term");
        let at = order.iter().position(|t| *t == term).unwrap();
        assert!(at >= last, "{term:?} refused after {:?}", order[last]);
        last = at;
        if seen.last() != Some(&term) {
            seen.push(term);
        }
    }
    // The output is charged only once the first pass has released its parser, which is the larger
    // term, so no allowance refuses at the output first; it is charged before the second pass's.
    assert_eq!(seen, order[..5].to_vec(), "{seen:?}");
    // Nothing past the refusing term is live: the allocation was not made.
    let mut ledger = Ledger::new(2 * doc.len());
    assert_eq!(
        read_text(&doc, 128, &mut ledger).unwrap_err().rule,
        MEMORY_RULE
    );
    assert_eq!(ledger.refused_at(), Some(Term::Parser));
    assert_eq!(ledger.live_of(Term::Parser), 0);
    assert_eq!(ledger.live_of(Term::Output), 0);
    // At the peak less one it is the second pass's scalar that is refused, with the output and the
    // parser held beside it: the output is charged, and allocated, before that pass begins.
    let mut ledger = Ledger::new(peak - 1);
    assert_eq!(
        read_text(&doc, 128, &mut ledger).unwrap_err().rule,
        MEMORY_RULE
    );
    assert_eq!(ledger.refused_at(), Some(Term::Scalar));
    assert!(ledger.peak_of(Term::Output) > 0);
    assert_eq!(ledger.live_of(Term::Output), 0);
    assert!(ledger.live_of(Term::Parser) > 0);
}

#[test]
fn the_terms_hold_the_capacities_that_were_allocated_and_end_when_they_do() {
    // A NEL and an LS: the copy's capacity is the source's length, not the shorter text it holds;
    // the corrected text is allocated once at its length; the parser, frames and scratch are gone.
    let doc = format!("k: 'a{LS}b'\nj: 'x{NEL}  y'\nl:\n  - m: |\n      p{PS}      q\n");
    let canonical = super::canonical_line_breaks(&doc).into_owned();
    assert!(canonical.len() < doc.len());
    assert_eq!(canonical.capacity(), doc.len());
    let mut ledger = Ledger::new(Ledger::allowance(doc.len()));
    let out = read_text(&doc, 128, &mut ledger).unwrap();
    assert_eq!(ledger.peak_of(Term::Source), doc.len());
    assert_eq!(ledger.peak_of(Term::Canonical), canonical.capacity());
    assert_eq!(ledger.peak_of(Term::Parser), parser_bytes(canonical.len()));
    assert_eq!(ledger.peak_of(Term::Frames), 128 * FRAME_BYTES);
    assert_eq!(ledger.peak_of(Term::Output), out.capacity());
    assert_eq!(out.capacity(), out.len());
    assert!(ledger.peak_of(Term::Scalar) > 0);
    // What is live afterwards: the caller's bytes and the text the reader keeps.
    assert_eq!(
        [
            Term::Source,
            Term::Canonical,
            Term::Parser,
            Term::Frames,
            Term::Scalar,
            Term::Output
        ]
        .map(|t| ledger.live_of(t)),
        [doc.len(), 0, 0, 0, 0, out.capacity()]
    );
}

#[test]
fn a_nel_copy_that_is_the_text_kept_is_charged_once() {
    let doc = format!("k: a{NEL}b\nj: c{NEL}d\n");
    let mut ledger = Ledger::new(2 * doc.len());
    let out = read_text(&doc, 128, &mut ledger).unwrap();
    assert_eq!(out.canonical(), "k: a\nb\nj: c\nd\n");
    // The source and one buffer, which was the NEL copy and is now the kept text.
    assert_eq!(ledger.peak(), 2 * doc.len());
    assert_eq!(out.capacity(), doc.len());
    assert_eq!(ledger.live_of(Term::Canonical), 0);
    assert_eq!(ledger.live_of(Term::Output), out.capacity());
    // One byte under that is refused before the copy is made.
    let mut ledger = Ledger::new(2 * doc.len() - 1);
    assert_eq!(
        read_text(&doc, 128, &mut ledger).unwrap_err().rule,
        MEMORY_RULE
    );
    assert_eq!(ledger.refused_at(), Some(Term::Canonical));
}

#[test]
fn a_text_without_ls_or_ps_pays_the_source_and_one_copy_and_never_the_parser() {
    for text in [
        "k: v\n",
        "k: 'a\r\n b'\n",
        "k: \"a\\Lb\"\n",
        "\u{feff}a: 1\n",
        "",
    ] {
        let mut ledger = Ledger::new(2 * text.len());
        let read = read_text(text, 128, &mut ledger).unwrap();
        // A leading mark is one column of the first line, so its text is a copy with a space for
        // the mark ([`super::prepare_text`]): charged as the canonical copy while it is made, and
        // then kept as the output. No other text is copied.
        let marked = text.starts_with('\u{feff}');
        let kept = if marked { text.len() - 2 } else { text.len() };
        assert_eq!(read.canonical(), if marked { " a: 1\n" } else { text });
        assert_eq!(ledger.peak(), text.len() + kept, "{text:?}");
        assert_eq!(read.capacity(), ledger.live_of(Term::Output));
        for term in [Term::Parser, Term::Frames, Term::Scalar] {
            assert_eq!(ledger.peak_of(term), 0, "{term:?}");
        }
        assert_eq!(
            ledger.peak_of(Term::Canonical),
            if marked { kept } else { 0 }
        );
        assert_eq!(ledger.live_of(Term::Canonical), 0, "{text:?}");
    }
}

#[test]
fn the_deepest_document_is_refused_at_the_readers_depth_with_its_frames_allocated_once() {
    let deep = format!("{}'a{LS}b'{}", "[".repeat(100), "]".repeat(100));
    let mut ledger = Ledger::new(Ledger::allowance(deep.len()));
    let refusal = read_text(&deep, 64, &mut ledger).unwrap_err();
    assert_eq!(
        (refusal.rule, refusal.limit, refusal.observed),
        ("depth", 64, 65)
    );
    assert_eq!(ledger.peak_of(Term::Frames), 64 * FRAME_BYTES);
    // A reader that allows more still never holds more than the ledger's own maximum.
    let mut ledger = Ledger::new(usize::MAX);
    let refusal = read_text(&deep, 1 << 40, &mut ledger).err();
    assert!(refusal.is_none());
    assert_eq!(ledger.peak_of(Term::Frames), FRAMES_MAX * FRAME_BYTES);
    let very_deep = format!(
        "{}'a{LS}b'{}",
        "[".repeat(FRAMES_MAX + 2),
        "]".repeat(FRAMES_MAX + 2)
    );
    let mut ledger = Ledger::new(usize::MAX);
    let refusal = read_text(&very_deep, 1 << 40, &mut ledger);
    // The safe parser's own flow-depth limit (255) refuses it first: refused, by name.
    assert_eq!(refusal.unwrap_err().rule, RULE);
}

#[test]
fn the_scalar_scratch_is_allocated_once_at_its_charge_and_never_grows() {
    // Both scanners allocate every string at a capacity set by the window they were given, before
    // they read it, and hand back exactly those capacities: nothing grew, so there was no moment at
    // which an old and a new buffer were live together, and the charge is what was held.
    let big = 50_000usize;
    let cases: Vec<(String, bool)> = vec![
        // A long run of blanks, then breaks, then blanks, in one scalar.
        (
            format!("'{}{LS}{}'", " ".repeat(big), "\n".repeat(big)),
            true,
        ),
        (
            format!("\"{}{LS}{}\"", "\t".repeat(big), "\r\n".repeat(big / 2)),
            false,
        ),
        (
            format!("'a{}{LS}b{}'", " \n".repeat(big / 2), PS.repeat(big / 3)),
            true,
        ),
        (format!("\"{}\"", "\\0".repeat(big)), false),
        // Two bytes of source for three of value: the value outgrows its source.
        (format!("\"{}\"", "\\L".repeat(big)), false),
        (format!("\"{}{LS}\"", "\\P".repeat(big)), false),
        (format!("'{}'", "q".repeat(big)), true),
        ("''".to_owned(), true),
    ];
    for (src, single) in &cases {
        let flow = flow_scalar(src, *single).unwrap();
        assert_eq!(flow.len, src.len());
        assert_eq!(flow.value.capacity(), quoted_value_bytes(src.len()));
        assert_eq!(flow.scratch, 2 * src.len() + BREAK_BYTES);
        assert_eq!(
            flow.value.capacity() + flow.scratch,
            scalar_bytes(src.len(), true)
        );
        assert!(flow.value.len() <= flow.value.capacity());
        // A scalar the window does not hold is refused, not read on.
        assert!(flow_scalar(&src[..src.len() - 1], *single).is_none());
    }
    let blocks = [
        format!("|\n{}{LS}\n{}\n", "  ".repeat(3), "\n".repeat(big)),
        format!(">+\n  a{LS}\n{}\n  b\n", "\n".repeat(big)),
        format!("|-\n{}\n", format!("  {PS}\n").repeat(big / 4)),
        "|\n".to_owned(),
    ];
    for src in &blocks {
        let literal = src.starts_with('|');
        let block = block_scalar(src, literal, 2).unwrap();
        assert_eq!(block.value.capacity(), src.len());
        assert_eq!(block.scratch, src.len() + BREAK_BYTES);
        assert_eq!(
            block.value.capacity() + block.scratch,
            scalar_bytes(src.len(), false)
        );
    }
}

#[test]
fn a_scalars_scanner_reads_no_further_than_the_window_it_was_charged_for() {
    // The window is the span and LOOKAHEAD_CHARS characters (of any width) past it, or what is left.
    let text = format!("k: 'a{LS}b' {PS}c d");
    assert_eq!(window(&text, 3, 9).unwrap(), format!("'a{LS}b' {PS}c"));
    assert_eq!(window(&text, 3, text.len()).unwrap(), &text[3..]);
    assert_eq!(
        window(&text, 3, 3).unwrap().chars().count(),
        LOOKAHEAD_CHARS
    );
    assert_eq!(window("é", 0, 0).unwrap(), "é");
    // Not a boundary, out of order, out of range: no window, and no panic.
    assert!(window(&text, 3, 6).is_none());
    assert!(window(&text, 9, 3).is_none());
    assert!(window(&text, 3, text.len() + 1).is_none());
    assert!(window(&text, text.len() + 1, text.len() + 1).is_none());

    // A quoted scalar that the safe parser ended early and libyaml would read on to a far quote: the
    // scanner is given the window and no more, so it neither reads nor charges for the rest.
    let far = 1_000_000usize;
    let body = format!("'a{LS}{}'\n", "\n".repeat(far));
    let end = format!("'a{LS}").len();
    let mut ledger = Ledger::new(usize::MAX);
    let refused = quoted_edit(&body, 0, end, true, &mut ledger).err().unwrap();
    assert_eq!(refused.rule, RULE);
    let held = scalar_bytes(end + LOOKAHEAD_CHARS, true);
    assert_eq!(ledger.peak_of(Term::Scalar), held);
    assert!(held < 100, "{held}");

    // The same for a block scalar: a run of blank lines after its content, and then more content,
    // that the safe parser's span does not reach.
    let body = format!("k: |\n  a{LS}\n{}  b\n", "\n".repeat(far));
    let (start, end) = (7, body.find("\n\n").unwrap() + 1);
    let mut ledger = Ledger::new(usize::MAX);
    let refused = block_edit(&body, start, end, 2, true, 1, &mut ledger)
        .err()
        .unwrap();
    assert_eq!(refused.rule, RULE);
    let header = 3;
    let held = scalar_bytes(end - header + LOOKAHEAD_CHARS, false);
    assert_eq!(ledger.peak_of(Term::Scalar), held);
    assert!(held < 100, "{held}");

    // Whereas the whole of it (the blank lines and the line after them are its own), with the span
    // that is the whole of it, is read and charged for.
    let mut ledger = Ledger::new(usize::MAX);
    let edit = block_edit(&body, start, body.len(), 2, true, 1, &mut ledger).unwrap();
    assert_eq!(edit.to - edit.from, body.len() - header);
    assert_eq!(
        ledger.peak_of(Term::Scalar),
        scalar_bytes(body.len() - header, false)
    );
}

#[test]
fn a_fixed_string_refuses_what_would_grow_it() {
    // The scanners' working strings are made at a capacity and never pushed past it: a push that
    // would grow one is refused and changes nothing, so no old and new buffer are ever live together.
    let mut fixed = Fixed::new(5);
    let capacity = fixed.text.capacity();
    assert!(capacity >= 5);
    assert!(fixed.put("abc").is_some());
    assert!(fixed.put_char('é').is_some());
    assert_eq!(fixed.text, "abcé");
    assert!(fixed.put_char('x').is_none());
    assert!(fixed.put("xy").is_none());
    assert!(fixed.put_char(LS.chars().next().unwrap()).is_none());
    assert!(fixed.put("").is_some());
    assert_eq!(fixed.text, "abcé");
    assert_eq!(fixed.text.capacity(), capacity);
    // The exact fit is allowed, and an empty string of no capacity takes nothing.
    let mut exact = Fixed::new(LS.len());
    assert!(exact.put_char(LS.chars().next().unwrap()).is_some());
    assert!(Fixed::new(0).put_char('a').is_none());
    assert!(Fixed::new(0).put("").is_some());
}

#[tokio::test]
async fn a_value_longer_than_its_source_is_read_not_refused() {
    // `\L` and `\P` are two bytes of source and three of value: a value is up to half as long again
    // as the window it is read from, and a bound at the window's length would refuse a text 1.0
    // reads.
    for body in [
        format!("\\L\\L\\L\\L\\L\\L{LS}x"),
        format!("{PS}\\P\\P\\P\\P\\P\\P\\P\\P"),
        format!("\\L{LS}\\P"),
    ] {
        let doc = format!("k: \"{body}\"\nj: 1\n");
        let want = legacy(&doc);
        assert!(matches!(want, Outcome::Value(_)), "{doc:?}");
        // Compared as read, through both readers.
        assert_eq!(shared(&doc).await, want, "{doc:?}");
        assert_eq!(strict(&doc).await, want, "{doc:?}");
        let src = &doc["k: ".len()..doc.len() - "\nj: 1\n".len()];
        let flow = flow_scalar(src, false).unwrap();
        assert!(flow.value.len() > src.len() - 2, "{doc:?}");
    }
}

#[test]
fn the_live_bytes_stay_within_the_allowance_on_the_worst_documents_for_it() {
    // Bytes that cost the most to write back (a double quote becomes two bytes; so does `\0`, from
    // two bytes), a NEL so the canonical copy is live, one scalar that is the whole document, and
    // the same as many small ones.
    let size = 100_000usize;
    let worst = [
        format!("k: '{}{LS}'\nj: 'a{NEL}  b'\n", "\"".repeat(size)),
        format!("k: '{}{LS}'\n", "\t".repeat(size)),
        format!("k: \"{LS}{}\"\nj: 'a{NEL}  b'\n", "\\0".repeat(size / 2)),
        format!("k: |\n  x{}{LS}\n  x{NEL}  y\n", "\t".repeat(size)),
        (0..size / 12)
            .map(|_| format!("k: '\"{LS}'\n"))
            .collect::<String>()
            + NEL,
    ];
    for doc in &worst {
        let mut ledger = Ledger::new(Ledger::allowance(doc.len()));
        let out = read_text(doc, 128, &mut ledger).unwrap_or_else(|r| {
            panic!(
                "{r:?} for a document of {} bytes: {:.40?}",
                doc.len(),
                doc.get(..40)
            )
        });
        assert!(ledger.peak() <= Ledger::allowance(doc.len()));
        // The output is at most twice the source; the whole of its sum is the allowance's.
        assert!(
            out.len() <= 2 * doc.len(),
            "{} over {}",
            out.len(),
            doc.len()
        );
        assert_eq!(ledger.live_of(Term::Output), out.capacity());
    }
}

#[test]
fn a_walk_charges_the_source_its_one_nel_copy_and_the_parser_it_makes_next() {
    let text = format!("k: a{NEL}b\n");
    let mut ledger = Ledger::new(Ledger::allowance(text.len()));
    let walked = walk_text(text.len(), &text, &mut ledger).unwrap();
    assert!(walked.owns_canonical());
    // The NEL is two bytes and the LF that replaces it one; the copy is charged at the source's
    // length, its capacity.
    assert_eq!(ledger.live_of(Term::Canonical), text.len());
    assert_eq!(ledger.live_of(Term::Parser), parser_bytes(walked.len()));
    let both = text.len() + text.len() + parser_bytes(walked.len());
    assert_eq!(ledger.peak(), both);
    ledger.end_walk();
    assert_eq!(ledger.live_of(Term::Source), text.len());
    assert_eq!(
        ledger.live_of(Term::Parser) + ledger.live_of(Term::Canonical),
        0
    );
    // A text without a NEL is borrowed and charged as the source and the parser.
    let mut ledger = Ledger::new("k: v\n".len() + parser_bytes("k: v\n".len()));
    assert!(walk_text(5, "k: v\n", &mut ledger).is_ok());
    // One byte fewer is refused at the parser, before it is made.
    let mut ledger = Ledger::new("k: v\n".len() + parser_bytes("k: v\n".len()) - 1);
    assert_eq!(
        walk_text(5, "k: v\n", &mut ledger).unwrap_err().rule,
        MEMORY_RULE
    );
    assert_eq!(ledger.refused_at(), Some(Term::Parser));
    // And one under the NEL copy is refused at the copy.
    let mut ledger = Ledger::new(2 * text.len() - 1);
    assert_eq!(
        walk_text(text.len(), &text, &mut ledger).unwrap_err().rule,
        MEMORY_RULE
    );
    assert_eq!(ledger.refused_at(), Some(Term::Canonical));
}

#[tokio::test]
async fn the_output_of_every_generated_document_is_within_the_allowance() {
    // Over the same corpus as above: what is read never holds more than the allowance for its
    // length, and the corrected text is never more than twice the source.
    let mut read = 0usize;
    for doc in generated_corpus() {
        let mut ledger = Ledger::new(Ledger::allowance(doc.len()));
        if let Ok(out) = read_text(&doc, 128, &mut ledger) {
            read += 1;
            assert!(ledger.peak() <= Ledger::allowance(doc.len()), "{doc:?}");
            assert!(out.len() <= 2 * doc.len(), "{doc:?}");
            assert_eq!(out.capacity(), out.len(), "{doc:?}");
        }
    }
    assert!(read > 1_500, "{read}");
}

#[tokio::test]
async fn the_default_entry_points_take_their_allowance_from_the_length_read() {
    // The test runtime is single-threaded: the entry points make their ledgers on this thread.
    let doc = format!("k: 'a{LS}b'\n");
    DEFAULT_LIMITS.with(|limits| limits.borrow_mut().clear());
    parse_yaml_bytes(Path::new("d.yml"), doc.as_bytes())
        .await
        .unwrap();
    parse_definition_yaml_bytes(Path::new("d.yml"), doc.as_bytes())
        .await
        .unwrap();
    let seen = DEFAULT_LIMITS.with(|limits| limits.borrow().clone());
    assert_eq!(seen, vec![Ledger::allowance(doc.len()); 2]);
    assert_ne!(seen[0], Ledger::allowance(YamlLimits::SHARED.source_bytes));
    assert_eq!(
        Ledger::for_source(doc.len()).limit(),
        Ledger::allowance(doc.len())
    );
}

#[test]
fn the_constants_of_the_model_are_the_calibrated_ones() {
    // Measured, not derived from the source alone: see the module docs. A change to any of them is
    // a change to what the readers may hold and needs the calibration redone.
    assert_eq!(PARSER_BYTES_PER_SOURCE_BYTE, 768);
    assert_eq!(PARSER_FIXED_BYTES, 64 * 1024);
    assert_eq!(FRAMES_MAX, 1024);
    assert_eq!(FRAME_BYTES, 16);
    assert_eq!(BREAK_BYTES, 3);
    assert_eq!(LOOKAHEAD_CHARS, 4);
    assert_eq!(SCALAR_FIXED_BYTES, 4);
    assert_eq!(Ledger::allowance(1), 1_544 + 65_536 + 16_384 + 4);
    assert_eq!(parser_bytes(10), 10 * 768 + 64 * 1024);
    // A quoted scalar: its value (3/2), blanks, waiting breaks and one break. A block scalar's: its
    // value, waiting breaks and one break.
    assert_eq!(scalar_bytes(10, true), 15 + 10 + 10 + 3);
    assert_eq!(scalar_bytes(11, true), 17 + 11 + 11 + 3);
    assert_eq!(scalar_bytes(10, false), 10 + 10 + 3);
    // One scalar that is nearly the whole text holds exactly its scratch, beside the rest: the span
    // and the one character of lookahead the text has.
    let doc = format!("k: '{}{LS}'\n", "q".repeat(500));
    let mut ledger = Ledger::new(usize::MAX);
    read_text(&doc, 128, &mut ledger).unwrap();
    assert_eq!(
        ledger.peak_of(Term::Scalar),
        scalar_bytes(doc.len() - "k: ".len(), true)
    );
    assert_eq!(ledger.peak_of(Term::Parser), 768 * doc.len() + 64 * 1024);
}

#[test]
fn the_q2_mapping_accepts_only_whitespace_only_blocks_and_nothing_else() {
    let q2 = q2_whitespace_only_blocks;
    let paths = |p: &[&str]| Some(p.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>());
    assert_eq!(q2(&json!({"a": ""}), &json!({"a": "\n"})), paths(&["/a"]));
    assert_eq!(
        q2(
            &json!({"a": ["", {"b": ""}], "c": "x", "d/e~f": ""}),
            &json!({"a": ["\n", {"b": "\n"}], "c": "x", "d/e~f": "\n"})
        ),
        paths(&["/a/0", "/a/1/b", "/d~1e~0f"])
    );
    assert_eq!(q2(&json!({"a": "x"}), &json!({"a": "x"})), paths(&[]));
    assert_eq!(q2(&json!(""), &json!("\n")), paths(&[""]));
    // Any other difference is not Q2: a value, a type, a shape, a missing or extra key, and the
    // reverse direction (1.0 reads "\n", the reader ""), and a leaf that is not empty.
    for (want, got) in [
        (json!({"a": "x"}), json!({"a": "y"})),
        (json!({"a": "x"}), json!({"a": "x\n"})),
        (json!({"a": ""}), json!({"a": " "})),
        (json!({"a": ""}), json!({"a": "\n\n"})),
        (json!({"a": "\n"}), json!({"a": ""})),
        (json!({"a": ""}), json!({"a": null})),
        (json!({"a": ""}), json!({"b": "\n"})),
        (json!({"a": ""}), json!({"a": "\n", "b": 1})),
        (json!(["", ""]), json!(["\n"])),
        (
            json!({"a": "", "b": "\u{2028}"}),
            json!({"a": "\n", "b": "\n"}),
        ),
    ] {
        assert_eq!(q2(&want, &got), None, "{want} {got}");
    }
}

#[test]
fn a_difference_is_bound_to_the_path_of_a_whitespace_only_block_and_to_no_other() {
    // The paths of the whitespace-only blocks of a document, from the safe parser's events: a block
    // at the end of the text, with nothing in it but blank lines, read as "\n".
    let blocks = whitespace_only_block_paths;
    for (doc, want) in [
        ("k: |\n\n", vec!["/k"]),
        ("k: >\n  \n", vec!["/k"]),
        ("k: |2\n\n", vec!["/k"]),
        ("a: x\nb:\n  n: |\n\n", vec!["/b/n"]),
        ("a: x\nb:\n  - >\n\n", vec!["/b/0"]),
        ("'a': 'x'\n\"b\": >\n\n", vec!["/b"]),
        ("\u{feff}a: [1, 2]\nb: |\n\n", vec!["/b"]),
        // Not one: a block with content, a quoted "\n", an empty one (strip), one that is not at the
        // end (the safe parser reads it "", as 1.0 does), a plain scalar, and a keep block that the
        // safe parser reads "\n\n" (not the signed leaf).
        ("k: |+\n  \n  \n", vec![]),
        ("k: |\n  x\n", vec![]),
        ("k: \"\\n\"\n", vec![]),
        ("k: |-\n\n", vec![]),
        ("k: |\n\nj: 1\n", vec![]),
        ("k: v\n", vec![]),
    ] {
        assert_eq!(blocks(doc), want, "{doc:?}");
    }
    // A document with a block at /b and a difference at /a is not bound: the document holds a
    // whitespace-only block, but the leaf that differs is not it.
    let doc = "a: x\nb: |\n\n";
    let differs =
        q2_whitespace_only_blocks(&json!({"a": "", "b": ""}), &json!({"a": "\n", "b": ""}))
            .unwrap();
    assert_eq!(differs, ["/a"]);
    assert!(!bound_to_blocks(doc, &differs));
    let differs =
        q2_whitespace_only_blocks(&json!({"a": "x", "b": ""}), &json!({"a": "x", "b": "\n"}))
            .unwrap();
    assert!(bound_to_blocks(doc, &differs));
    assert!(!bound_to_blocks(doc, &["/b".to_owned(), "/a".to_owned()]));
    // The control must differ at the same paths, not just as many: one leaf at /a for the document
    // and one at /b for the control is not the same difference.
    let own = vec!["/a".to_owned()];
    let control_at_b = (json!({"a": "x", "b": ""}), json!({"a": "x", "b": "\n"}));
    assert!(!control_differs_at(&own, &control_at_b.0, &control_at_b.1));
    assert!(control_differs_at(
        &own,
        &json!({"a": ""}),
        &json!({"a": "\n"})
    ));
    assert!(!control_differs_at(
        &own,
        &json!({"a": ""}),
        &json!({"a": ""})
    ));
    assert!(!control_differs_at(
        &own,
        &json!({"a": ""}),
        &json!({"a": "y"})
    ));
}

#[test]
fn a_quoted_scalar_that_the_two_parsers_end_differently_is_not_proven() {
    // libyaml closes the scalar at its closing quote. The safe parser's span may run on over
    // trailing blanks and a comment, and over nothing else; and it may not stop short of the quote.
    let body = format!("'a{LS}b' # c\n");
    let close = format!("'a{LS}b'").len();
    let mut ledger = Ledger::new(usize::MAX);
    for end in [close, close + 1, body.len() - 1] {
        let edit = quoted_edit(&body, 0, end, true, &mut ledger)
            .unwrap_or_else(|r| panic!("{end}: {r:?}"));
        assert_eq!((edit.from, edit.to, edit.handled), (0, close, 1));
    }
    for end in [close - 1, close - 3] {
        assert_eq!(
            quoted_edit(&body, 0, end, true, &mut ledger)
                .err()
                .map(|r| r.rule),
            Some(RULE),
            "{end}"
        );
    }
    let run_on = format!("'a{LS}b'x\n");
    assert_eq!(
        quoted_edit(&run_on, 0, run_on.len() - 1, true, &mut ledger)
            .err()
            .map(|r| r.rule),
        Some(RULE)
    );
    // A comment may not hold the separator the scalar's own reading does not cover.
    assert!(quoted_edit(&body, 0, close, false, &mut ledger).is_err());
}

#[tokio::test]
async fn the_allowance_at_the_readers_ceiling_is_under_a_gibibyte_and_a_text_that_long_is_read() {
    // E26: the most the correction may hold for the longest text an ordinary reader takes (1 MiB)
    // is the sum of the terms, and under 1 GiB.
    let ceiling = YamlLimits::SHARED.source_bytes;
    assert!(
        Ledger::allowance(ceiling) < 1 << 30,
        "{}",
        Ledger::allowance(ceiling)
    );
    // A text at the ceiling, one scalar the length of the document, is read through the default entry
    // point, and holds at most that allowance.
    let tail = format!("{LS}'\n");
    let doc = format!(
        "k: '{}{tail}",
        "q".repeat(ceiling - "k: '".len() - tail.len())
    );
    assert_eq!(doc.len(), ceiling);
    let mut ledger = SeparatorLedger::for_source(doc.len());
    let value = parse_yaml_bytes_scratch(
        Path::new("d.yml"),
        doc.as_bytes(),
        &YamlLimits::SHARED,
        &mut ledger,
    )
    .await
    .unwrap();
    let quoted = ceiling - "k: '".len() - tail.len();
    assert_eq!(value["k"].as_str().map(str::len), Some(quoted + LS.len()));
    assert!(ledger.peak() <= Ledger::allowance(doc.len()));
    assert_eq!(
        ledger.live_of(Term::Parser) + ledger.live_of(Term::Scalar),
        0
    );
}

#[tokio::test]
async fn directive_refusal_survives_shared_correction_and_preserves_scalar_text() {
    let path = Path::new("d.yml");
    let doc = "%TAG !e! tag:example.com,2000:\n---\nk: 'a\u{2028}b'\n";
    let err = parse_yaml_bytes(path, doc.as_bytes()).await.unwrap_err();
    let Error::Serde { source, .. } = err else {
        panic!("expected structured refusal")
    };
    assert_eq!(
        source.downcast_ref::<BudgetRefusal>().unwrap().rule,
        "directive"
    );
    for doc in ["k: 'a\u{2028}%TAG b'\n", "k: |\n  a\u{2028}  %TAG b\n"] {
        let value = parse_yaml_bytes(path, doc.as_bytes()).await.unwrap();
        assert_eq!(
            value,
            serde_yaml_ng::from_str::<serde_yaml_ng::Value>(doc).unwrap()
        );
    }
}

#[test]
fn corrected_parser_allowance_growth_stays_within_e52_cap() {
    // E48 accounting fixture 1 is 909 bytes; correction may double its text.
    let source = 909;
    assert!(Ledger::allowance(source) >= source + 2 * source + parser_bytes(2 * source));
    // The signed E50.3 source length already consumes its original allowance.
    assert_eq!(Ledger::allowance(20_011), 15_610_460);
    for source in [
        0,
        1,
        909,
        10_000,
        20_010,
        20_011,
        20_012,
        1 << 20,
        usize::MAX,
    ] {
        let original = source
            .saturating_mul(super::line_separators::ALLOWANCE_PER_SOURCE_BYTE)
            .saturating_add(ALLOWANCE_FIXED_BYTES);
        let allowance = Ledger::allowance(source);
        assert!(allowance >= original);
        if allowance > original {
            assert!(allowance <= 15_610_460);
        }
        if original >= 15_610_460 {
            assert_eq!(allowance, original);
        }
    }
}
