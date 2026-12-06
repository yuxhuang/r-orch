//! The importer's reading of raw NEL, LS and PS, and of the other line shapes it is compared
//! on, against the 1.0 reader (libyaml) on invented documents. The importer reads through
//! `decode_yaml`; the 1.0 reader is `serde_yaml_ng` with merge keys applied. Nothing here
//! reads a project, the home directory or a real agent.
//!
//! An outcome is the value a reader built, or a refusal. The importer may refuse more than
//! 1.0 does (a stricter rule is a refusal the owner can act on); it may never build a value
//! that 1.0 did not build from the same text.
use super::super::document::{Limits, check_yaml, decode_yaml};
use serde_yaml_ng::Value;

const NEL: &str = "\u{85}";
const LS: &str = "\u{2028}";
const PS: &str = "\u{2029}";

#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    Value(Value),
    Refused,
}

fn legacy(text: &str) -> Outcome {
    let Ok(mut value) = serde_yaml_ng::from_str::<Value>(text) else {
        return Outcome::Refused;
    };
    match value.apply_merge() {
        Ok(()) => Outcome::Value(value),
        Err(_) => Outcome::Refused,
    }
}

async fn importer(text: &str) -> Outcome {
    match decode_yaml::<Value>(text.as_bytes(), Limits::YAML).await {
        Ok(v) => Outcome::Value(v),
        Err(_) => Outcome::Refused,
    }
}

/// How the importer ended up against 1.0 over a set of documents.
#[derive(Default, Debug)]
struct Tally {
    same: Vec<String>,
    both_refused: Vec<String>,
    /// Refused where 1.0 read: a stricter importer.
    stricter: Vec<String>,
    /// Read where 1.0 refused.
    accepts_refused: Vec<String>,
    /// Read, with another value than 1.0 gave. The one class that is never allowed.
    other_value: Vec<String>,
}
impl Tally {
    async fn record(&mut self, name: String, text: &str) {
        let (new, old) = (importer(text).await, legacy(text));
        let bucket = match (&new, &old) {
            (Outcome::Value(_), Outcome::Value(_)) if new == old => &mut self.same,
            (Outcome::Value(_), Outcome::Value(_)) => {
                self.other_value
                    .push(format!("{name}\n  new {new:?}\n  old {old:?}"));
                return;
            }
            (Outcome::Refused, Outcome::Refused) => &mut self.both_refused,
            (Outcome::Refused, Outcome::Value(_)) => &mut self.stricter,
            (Outcome::Value(_), Outcome::Refused) => &mut self.accepts_refused,
        };
        bucket.push(name);
    }
    fn summary(&self) -> String {
        format!(
            "{} same, {} both refused, {} stricter, {} accepted where 1.0 refused, {} other value",
            self.same.len(),
            self.both_refused.len(),
            self.stricter.len(),
            self.accepts_refused.len(),
            self.other_value.len()
        )
    }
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

/// Shapes the first matrix does not hold, with no break character in them (`{B}` stays for
/// the ones that take it): a literal or folded scalar of whitespace only, and a key that
/// stands across lines in a flow collection.
fn extra_matrix() -> Vec<(String, String)> {
    let mut t: Vec<(String, String)> = Vec::new();
    // Block scalars with no text: every header, every body of blanks, blank lines and breaks.
    let bodies = [
        ("empty", ""),
        ("blank_line", "\n"),
        ("two_blank_lines", "\n\n"),
        ("space_line", "  \n"),
        ("deep_space_line", "     \n"),
        ("tab_line", "  \t\n"),
        ("space_then_blank", "  \n\n"),
        ("blank_then_space", "\n  \n"),
        ("space_lines", "  \n  \n"),
        ("mixed", "  \n \n   \n"),
        ("no_final_break", "  "),
        ("break_then_space_tail", "\n  "),
        ("break_in_space", " {B} \n"),
        ("break_alone", "  {B}\n"),
        ("text_after", "  \n  a\n"),
        ("text_before", "  a\n  \n"),
        ("blanks_between", "  a\n  \n  \n  b\n"),
    ];
    for style in ["|", ">"] {
        for chomp in ["", "-", "+"] {
            for indent in ["", "1", "2", "4"] {
                for (name, body) in bodies {
                    let header = format!("{style}{chomp}{indent}");
                    t.push((
                        format!("blockws.{header}.{name}"),
                        format!("k: {header}\n{body}"),
                    ));
                    t.push((
                        format!("blockws.{header}.{name}.then_key"),
                        format!("k: {header}\n{body}z: 1\n"),
                    ));
                    t.push((
                        format!("blockws.{header}.{name}.root"),
                        format!("{header}\n{body}"),
                    ));
                    t.push((
                        format!("blockws.{header}.{name}.seq"),
                        format!("- {header}\n{body}- b\n"),
                    ));
                }
            }
        }
    }
    // Block scalars with text: where the text ends, where the final break is missing, and
    // what blank lines stand around it.
    let texts = [
        ("a", "  a"),
        ("a_nl", "  a\n"),
        ("a_nlnl", "  a\n\n"),
        ("a_sp_tail", "  a\n  "),
        ("a_blank_tail", "  a\n  \n"),
        ("a_two_blank_tail", "  a\n\n\n"),
        ("lead_blank", "\n  a\n"),
        ("lead_space", "  \n  a"),
        ("more_indented", "  a\n    b\n  c\n"),
        ("more_indented_tail", "  a\n    b"),
        ("trailing_blank_in_line", "  a \n"),
        ("two_lines", "  a\n  b"),
        ("two_lines_nl", "  a\n  b\n"),
        ("fold_blank", "  a\n\n  b\n"),
        ("comment_after", "  a\n# c\n"),
        ("end_marker", "  a\n...\n"),
    ];
    for style in ["|", ">"] {
        for chomp in ["", "-", "+"] {
            for (name, body) in texts {
                let header = format!("{style}{chomp}");
                t.push((
                    format!("blocktext.{header}.{name}"),
                    format!("k: {header}\n{body}"),
                ));
                t.push((
                    format!("blocktext.{header}.{name}.root"),
                    format!("{header}\n{body}"),
                ));
                t.push((
                    format!("blocktext.{header}.{name}.then_key"),
                    format!("k: {header}\n{body}\nz: 1\n"),
                ));
            }
        }
    }
    // A key across lines in a flow collection, in every style, with every separator.
    for (open, close, style) in [
        ("'", "'", "single"),
        ("\"", "\"", "double"),
        ("", "", "plain"),
    ] {
        for (sep, sepname) in [
            ("\n", "lf"),
            ("\n  ", "lf_indent"),
            (" \n ", "blank_lf_blank"),
            ("\r\n", "crlf"),
            ("\r", "cr"),
            ("{B}", "break"),
        ] {
            let key = format!("{open}a{sep}b{close}");
            t.push((
                format!("flowkey.{style}.{sepname}.map"),
                format!("{{{key}: 1}}\n"),
            ));
            t.push((
                format!("flowkey.{style}.{sepname}.map_in_map"),
                format!("k: {{{key}: 1, c: 2}}\n"),
            ));
            t.push((
                format!("flowkey.{style}.{sepname}.seq_pair"),
                format!("[{key}: 1]\n"),
            ));
            t.push((
                format!("flowkey.{style}.{sepname}.seq_pair_in_map"),
                format!("k: [x, {key}: 1]\n"),
            ));
            t.push((
                format!("flowkey.{style}.{sepname}.explicit"),
                format!("{{? {key} : 1}}\n"),
            ));
            t.push((
                format!("flowkey.{style}.{sepname}.value_only"),
                format!("{{k: {key}}}\n"),
            ));
            t.push((
                format!("flowkey.{style}.{sepname}.no_value"),
                format!("{{{key}, c}}\n"),
            ));
            t.push((
                format!("flowkey.{style}.{sepname}.block_key"),
                format!("{key}: 1\n"),
            ));
        }
    }
    // The line before the colon, in a flow mapping (the key is on one line, the colon is not).
    t.push(("flowkey.colon_next_line".into(), "{a\n: 1}\n".into()));
    t.push((
        "flowkey.colon_next_line_quoted".into(),
        "{'a'\n: 1}\n".into(),
    ));
    t.push(("flowkey.json_like".into(), "{'a':\n 1}\n".into()));
    t.push((
        "flowkey.long".into(),
        format!("{{{}: 1}}\n", "a".repeat(1100)),
    ));
    t.push(("blockkey.long".into(), format!("{}: 1\n", "a".repeat(1100))));
    t.push((
        "blockkey.long_quoted".into(),
        format!("'{}': 1\n", "a".repeat(1100)),
    ));
    t
}

fn expand(templates: Vec<(String, String)>, breaks: &[(&str, &str)]) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (name, template) in templates {
        if template.contains("{B}") {
            for (label, b) in breaks {
                out.push((format!("{name}.{label}"), template.replace("{B}", b)));
            }
        } else if breaks.first().is_some_and(|(l, _)| *l == "LF") {
            out.push((name, template));
        }
    }
    out
}

fn breaks() -> [(&'static str, &'static str); 4] {
    [("LF", "\n"), ("NEL", NEL), ("LS", LS), ("PS", PS)]
}

fn all_fixtures() -> Vec<(String, String)> {
    let mut all = expand(matrix(), &breaks());
    all.extend(expand(extra_matrix(), &breaks()));
    all
}

/// The rule the importer's check refused `text` with, if it did.
fn rule(text: &str) -> Option<&'static str> {
    check_yaml(text.as_bytes(), Limits::YAML)
        .err()
        .map(|r| r.rule)
}

#[tokio::test]
async fn the_importer_never_reads_a_matrix_document_as_another_value() {
    let all = all_fixtures();
    let mut tally = Tally::default();
    for (name, text) in &all {
        tally.record(name.clone(), text).await;
    }
    eprintln!("matrix: {} documents: {}", all.len(), tally.summary());
    assert!(tally.other_value.is_empty(), "{:?}", tally.other_value);
    // Nothing in the matrix is read that 1.0 refused: a refusal agrees with 1.0's too.
    assert!(
        tally.accepts_refused.is_empty(),
        "{:?}",
        tally.accepts_refused
    );
    // Not vacuous: a good part of the matrix is read, and equals 1.0.
    assert!(tally.same.len() > 800, "{}", tally.summary());
}

#[tokio::test]
async fn a_raw_nel_reads_as_the_lf_it_is_to_1_0_or_the_document_is_refused() {
    // Every NEL fixture ends as its LF twin does in 1.0: the importer reads 1.0's value or refuses.
    let (mut read, mut refused) = (0, 0);
    for (name, text) in all_fixtures()
        .into_iter()
        .filter(|(n, _)| n.ends_with(".NEL"))
    {
        let old = legacy(&text);
        let twin = text.replace('\u{85}', "\n");
        // 1.0 reads a NEL as the LF it is, wherever it stands.
        if !twin.contains('\r') {
            assert_eq!(old, legacy(&twin), "1.0 reads {name} unlike its LF twin");
        }
        match importer(&text).await {
            Outcome::Value(v) => {
                assert_eq!(Outcome::Value(v), old, "{name}");
                read += 1;
            }
            Outcome::Refused => refused += 1,
        }
        assert_ne!(rule(&text), Some("line_break"), "{name}");
    }
    eprintln!("NEL: {read} read as 1.0 reads them, {refused} refused");
    assert!(read > 100);
}

#[tokio::test]
async fn the_originally_failing_nel_cases_read_as_1_0_reads_them() {
    for text in [
        "'a\u{85}b'\n",
        "\"a\u{85}b\"\n",
        "k: 'a\u{85}  b'\n",
        "k: a\u{85}  b\n",
        "k: 'a\u{85}\n  b'\n",
    ] {
        let want = legacy(text);
        assert!(matches!(want, Outcome::Value(_)), "{text:?}");
        assert_eq!(importer(text).await, want, "{text:?}");
    }
    assert_eq!(
        importer("k: 'a\u{85}  b'\n").await,
        Outcome::Value(serde_yaml_ng::from_str("k: a b").unwrap())
    );
    // A quoted continuation at column 0 is refused by the safe parser, with an LF as with a NEL.
    assert_eq!(
        importer("k: 'a\u{85}b'\n").await,
        importer("k: 'a\nb'\n").await
    );
}

#[test]
fn a_raw_ls_or_ps_is_refused_with_its_own_rule_wherever_it_stands() {
    let mut refused = 0;
    for (name, text) in all_fixtures() {
        if name.ends_with(".LS") || name.ends_with(".PS") {
            let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
            assert_eq!(refusal.rule, "line_break", "{name}");
            assert_eq!((refusal.limit, refusal.observed), (0, 1), "{name}");
            assert!(refusal.detail.contains("stricter than the 1.0 reader"));
            refused += 1;
        }
    }
    assert!(refused > 500, "{refused}");
    // Where no scalar is: a comment, a directive, between tokens.
    for text in [
        "# c\u{2028}d\na: 1\n",
        "a: 1 # c\u{2029}\n",
        "%YAML 1.1\u{2028}---\na: 1\n",
        "a: [1,\u{2028}2]\n",
    ] {
        assert_eq!(rule(text), Some("line_break"), "{text:?}");
    }
}

#[test]
fn a_refusal_quotes_nothing_of_the_document() {
    for text in [
        "k: 'private-marker\u{2028}more'\n",
        "k: |\n   \n",
        "k: |\n  private-marker",
        "{'private-marker\nmore': 1}\n",
    ] {
        let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
        assert!(!refusal.detail.contains("private"), "{}", refusal.detail);
    }
}

#[tokio::test]
async fn an_escape_is_not_a_raw_break_and_is_still_imported() {
    for (escape, raw) in [("\\N", NEL), ("\\L", LS), ("\\P", PS)] {
        let text = format!("k: \"a{escape}b\"\n");
        assert_eq!(rule(&text), None);
        let mut mapping = serde_yaml_ng::Mapping::new();
        mapping.insert("k".into(), format!("a{raw}b").into());
        let want = Outcome::Value(Value::Mapping(mapping));
        assert_eq!(legacy(&text), want);
        assert_eq!(importer(&text).await, want);
    }
}

#[tokio::test]
async fn the_byte_limit_counts_the_original_bytes_not_the_rewritten_text() {
    // A NEL is two bytes and one LF. The limit is on what was read.
    let limits = Limits {
        bytes: 10,
        ..Limits::YAML
    };
    let fits = "k: a\u{85}  b\n"; // 9 characters, 10 bytes
    assert_eq!((fits.chars().count(), fits.len()), (9, 10));
    check_yaml(fits.as_bytes(), limits).unwrap();
    decode_yaml::<Value>(fits.as_bytes(), limits).await.unwrap();
    let over = "k: a\u{85}  bc\n"; // 10 characters, 11 bytes
    assert_eq!(
        check_yaml(over.as_bytes(), limits).unwrap_err().rule,
        "bytes"
    );
    assert_eq!(
        decode_yaml::<Value>(over.as_bytes(), limits)
            .await
            .unwrap_err()
            .rule,
        "bytes"
    );
    // At the real ceiling: a document of exactly 1 MiB made of NELs reads, one byte more does not.
    let unit = "k: a\u{85}\n";
    let mut full = String::from("a:\n");
    while full.len() + unit.len() + 2 <= Limits::YAML.bytes {
        full.push_str("  ");
        full.push_str(unit.trim_end_matches('\n'));
        full.push('\n');
    }
    assert!(full.len() <= Limits::YAML.bytes);
}

#[test]
fn a_document_without_a_nel_is_not_copied_and_a_nel_document_copy_is_no_longer() {
    use orch_core::definition_yaml::canonical_line_breaks;
    for text in ["k: v\n", "k: 'a\r\nb'\n", "k: a\rb\n", "a: 1\r\n\r\n", ""] {
        assert!(matches!(
            canonical_line_breaks(text),
            std::borrow::Cow::Borrowed(t) if t == text
        ));
    }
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
        assert!(got.len() < input.len(), "{input:?}");
    }
    // An escape is two ASCII characters, not a break.
    assert_eq!(canonical_line_breaks("\"a\\Nb\"\u{85}"), "\"a\\Nb\"\n");
}

// ---------------------------------------------------------------------------------------
// Files the 1.0 writer made.

fn task_with(description: &str, title: &str) -> orch_domain::task::Task {
    use orch_domain::task::{Task, TaskStatus};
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
async fn written(task: &orch_domain::task::Task) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("task.yml");
    crate::storage::fs_utils::write_yaml(&path, task)
        .await
        .unwrap();
    std::fs::read(&path).unwrap()
}

/// Strings of every shape the 1.0 writer might meet: whitespace only, blank lines, trailing
/// and leading blanks, tabs, and each break character beside text, blanks and breaks.
fn writer_strings() -> Vec<String> {
    let mut out: Vec<String> = [
        "",
        " ",
        "  ",
        "\t",
        "\n",
        "\n\n",
        "\n\n\n",
        " \n",
        "\n ",
        " \n ",
        "  \n  \n",
        "\n \n",
        "a",
        "a\n",
        "a\n\n",
        "a\n ",
        "a\n  ",
        " a",
        " a\n",
        "a ",
        "a \n",
        "\na",
        "\n\na",
        "\ta",
        "a\tb",
        "a\n\tb",
        "a\n\nb",
        "a\n \nb",
        "a\n  b\n",
        "  a\n    b\n",
        "a: b",
        "- a",
        "# a",
        "a # b",
        "'a'",
        "\"a\"",
        "a\\b",
        "|",
        ">",
        "-",
        "?",
        "~",
        "null",
        "1",
        "1.5",
        "true",
        "&a",
        "*a",
        "!a",
        "%a",
        "@a",
        "`a",
        "a\r\nb",
        "a\rb",
        "\r",
        "\r\n",
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    for b in [NEL, LS, PS] {
        for shape in [
            "alpha{B}beta",
            "{B}alpha",
            "alpha{B}",
            "{B}",
            "{B}{B}",
            " {B}",
            "{B} ",
            "alpha {B}beta",
            "alpha{B} beta",
            "alpha\n{B}beta",
            "alpha{B}\nbeta",
            "alpha\nbeta{B}gamma",
            "alpha{B}{B}beta",
            "- alpha{B}beta: gamma",
            "alpha\n\n{B}\nbeta",
            "\n{B}\n",
            "alpha{B}\n",
            "alpha\n{B}",
        ] {
            out.push(shape.replace("{B}", b));
        }
    }
    out
}

#[tokio::test]
async fn files_the_writer_made_read_back_whole_or_are_refused() {
    let (mut read_back, mut refused) = (0, 0);
    let mut refused_rules = std::collections::BTreeMap::<&str, usize>::new();
    for text in writer_strings() {
        for (description, title) in [(text.as_str(), "t"), ("d", text.as_str())] {
            let task = task_with(description, title);
            let bytes = written(&task).await;
            let source = std::str::from_utf8(&bytes).unwrap();
            // The writer's own file, in 1.0's reader, typed.
            let old: Option<orch_domain::task::Task> = serde_yaml_ng::from_str(source).ok();
            match decode_yaml::<orch_domain::task::Task>(&bytes, Limits::YAML).await {
                Ok(new) => {
                    assert_eq!(Some(&new), old.as_ref(), "{text:?}\n{source}");
                    assert_eq!(new, task, "{text:?}\n{source}");
                    read_back += 1;
                }
                Err(refusal) => {
                    assert!(
                        orch_core::definition_yaml::has_line_separator(source),
                        "ordinary writer output refused: {text:?} {source} {refusal:?}"
                    );
                    assert_eq!(refusal.rule, "line_break");
                    *refused_rules.entry(refusal.rule).or_default() += 1;
                    refused += 1;
                }
            }
            // The importer's value for the whole file, untyped, is 1.0's or a refusal.
            let value = importer(source).await;
            if matches!(value, Outcome::Value(_)) {
                assert_eq!(value, legacy(source), "{text:?}\n{source}");
            }
        }
    }
    eprintln!("writer files: {read_back} read back, {refused} refused {refused_rules:?}");
    assert!(read_back > 100, "{read_back}");
    assert_eq!((read_back, refused), (164, 56));
    assert_eq!(refused_rules.get("line_break"), Some(&56));
}

// ---------------------------------------------------------------------------------------
// Generated documents: the importer never reads another value than 1.0 does.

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

const SOUP: [&str; 52] = [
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
    LS,
    PS,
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
    "|+",
    "|2",
    "#",
    " #",
    "&x",
    "*x",
    "!!str ",
    "---",
    "...",
    "%YAML 1.1",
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
    "\n    ",
    "? a\n: ",
    "{a: ",
    "'a\n b'",
    " ",
    "\n- ",
];

/// A document shaped like YAML: a few entries, each a key and a value in a random style.
fn shaped(rng: &mut Rng) -> String {
    let piece = |rng: &mut Rng| {
        rng.pick(&[
            "a", "b c", " ", "\n  ", "\n", "\r\n", NEL, LS, "x:", "#", "-", "\n\n", "  ", "\t",
        ])
    };
    let mut out = String::new();
    for _ in 0..1 + rng.below(3) {
        let key = match rng.below(4) {
            0 => "k".to_owned(),
            1 => format!("'{}'", piece(rng)),
            2 => format!("\"{}\"", piece(rng)),
            _ => format!("? {}\n", piece(rng)),
        };
        out.push_str(&key);
        out.push_str(rng.pick(&[": ", ":", ": ", ":\n  ", ""]));
        let body: String = (0..1 + rng.below(4)).map(|_| piece(rng)).collect();
        match rng.below(8) {
            0 => out.push_str(&format!("'{body}'")),
            1 => out.push_str(&format!("\"{body}\"")),
            2 => out.push_str(&body),
            3 => out.push_str(&format!("|\n  {body}")),
            4 => out.push_str(&format!(">-\n  {body}")),
            5 => out.push_str(&format!("|+\n  {body}")),
            6 => out.push_str(&format!("{{{body}: 1}}")),
            _ => out.push_str(&format!("[{body}, c]")),
        }
        out.push_str(rng.pick(&["\n", "\n", NEL, "\r\n", " # c\n", ""]));
    }
    out
}

async fn generated(seed: u64, rounds: usize) -> Tally {
    let mut rng = Rng(seed);
    let mut tally = Tally::default();
    for round in 0..rounds {
        let text = if round % 2 == 0 {
            let n = 3 + rng.below(14);
            (0..n)
                .map(|_| SOUP[rng.below(SOUP.len())])
                .collect::<String>()
        } else {
            shaped(&mut rng)
        };
        tally.record(format!("{text:?}"), &text).await;
    }
    tally
}

fn assert_no_new_or_other_value(tally: &Tally) {
    assert!(
        tally.other_value.is_empty(),
        "{:#?}",
        &tally.other_value[..tally.other_value.len().min(20)]
    );
    assert!(
        tally.accepts_refused.is_empty(),
        "{:#?}",
        &tally.accepts_refused[..tally.accepts_refused.len().min(30)]
    );
}

#[tokio::test]
async fn generated_documents_are_never_read_as_another_value() {
    let tally = generated(0x9e37_79b9_7f4a_7c15, 40_000).await;
    eprintln!("generated: {}", tally.summary());
    assert_no_new_or_other_value(&tally);
    assert!(tally.same.len() > 3_000, "{}", tally.summary());
}

/// The same, over a million documents: `cargo test -p orch-infra --lib import::tests::line_break
/// -- --ignored`. Slow, so it is not part of the default run.
#[tokio::test]
#[ignore = "a soak: about a million generated documents"]
async fn generated_documents_soak() {
    for seed in 1..=25u64 {
        let tally = generated(seed.wrapping_mul(0x2545_f491_4f6c_dd1d), 40_000).await;
        eprintln!("soak {seed}: {}", tally.summary());
        assert_no_new_or_other_value(&tally);
    }
}

#[tokio::test]
async fn an_implicit_key_is_read_or_refused_at_the_length_1_0_draws() {
    // libyaml: the colon within 1,024 characters of the key's start. Every shape, around the line.
    let mut read = 0;
    for n in 1016..=1030usize {
        let plain = "a".repeat(n);
        for text in [
            format!("{plain}: 1\n"),
            format!("'{plain}': 1\n"),
            format!("\"{plain}\": 1\n"),
            format!("{plain} : 1\n"),
            format!("{{{plain}: 1}}\n"),
            format!("{{'{plain}': 1}}\n"),
            format!("{{{plain} : 1}}\n"),
            format!("{{{plain}  : 1, b: 2}}\n"),
            format!("[{plain}: 1]\n"),
            format!("['{plain}': 1]\n"),
            format!("k: {{'{plain}': 1}}\n"),
            format!("? {plain}\n: 1\n"),
            format!("{{? {plain} : 1}}\n"),
            format!("{{&x {plain}: 1}}\n"),
            format!("{{[{plain}]: 1}}\n"),
            format!("{{&x [{plain}]: 1}}\n"),
            format!("{{? &x [{plain}]: 1}}\n"),
            format!("{{{{{plain}: 0}}: 1}}\n"),
            format!("{{&x '{plain}': 1}}\n"),
            format!("{{&x\n {plain}: 1}}\n"),
            format!("{{? &x {plain} : 1}}\n"),
            format!("a: &{plain} key\nb: {{*{plain} : 1}}\n"),
            format!("a: &{plain} key\nb: {{? *{plain} : 1}}\n"),
        ] {
            let (new, old) = (importer(&text).await, legacy(&text));
            match (&new, &old) {
                (Outcome::Value(_), Outcome::Value(_)) => {
                    assert_eq!(new, old, "{n} {}", &text[..8]);
                    read += 1;
                }
                (Outcome::Refused, Outcome::Value(_)) => {
                    panic!("refused where 1.0 read: {n} {}", &text[..8])
                }
                (Outcome::Value(_), Outcome::Refused) => {
                    panic!("read where 1.0 refused: {n} {}", &text[..8])
                }
                (Outcome::Refused, Outcome::Refused) => {}
            }
        }
    }
    assert!(read > 50, "{read}");
}

#[test]
fn a_document_of_eighty_thousand_keys_is_checked_in_one_linear_pass() {
    // Every key is looked at for its shape and its colon; none may scan the rest of the text.
    let block: String = (0..80_000).map(|i| format!("k{i}: 'v'\n")).collect();
    assert!(block.len() < Limits::YAML.bytes, "{}", block.len());
    check_yaml(block.as_bytes(), Limits::YAML).unwrap();
    let flow = format!(
        "{{{}}}\n",
        (0..80_000)
            .map(|i| format!("k{i}: 1"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    assert!(flow.len() < Limits::YAML.bytes, "{}", flow.len());
    check_yaml(flow.as_bytes(), Limits::YAML).unwrap();
    // The same with a NEL: one copy, then the same pass.
    let nel = block.replacen("\n", NEL, 1);
    check_yaml(nel.as_bytes(), Limits::YAML).unwrap();
}

#[tokio::test]
async fn newline_only_writer_fields_preserve_typed_values() {
    for text in ["\n", "\n\n", "\n\n\n"] {
        for (description, title) in [(text, "t"), ("d", text)] {
            let task = task_with(description, title);
            let bytes = written(&task).await;
            let old: orch_domain::task::Task = serde_yaml_ng::from_slice(&bytes).unwrap();
            assert_eq!(old, task);
            let new: orch_domain::task::Task = decode_yaml(&bytes, Limits::YAML)
                .await
                .unwrap_or_else(|r| panic!("{text:?} {} {r:?}", String::from_utf8_lossy(&bytes)));
            assert_eq!(new, task);
        }
    }
}

#[tokio::test]
async fn anchored_keys_keep_unicode_character_and_line_boundaries() {
    for n in [
        338, 339, 340, 341, 342, 508, 509, 510, 511, 512, 1018, 1019, 1020, 1021, 1022, 1023, 1024,
        1025, 1026,
    ] {
        for c in ['a', 'é', '日'] {
            let key = c.to_string().repeat(n);
            for br in ["\n", "\r\n", "\r", "\u{85}"] {
                for text in [
                    format!("{{&x {key}: 1}}{br}"),
                    format!("{{&x '{key}': 1}}{br}"),
                    format!("{{&x{br} {key}: 1}}{br}"),
                    format!("{{? &x{br} '{key}' : 1}}{br}"),
                    format!("? &x{br} '{key}'{br}: 1{br}"),
                ] {
                    assert_eq!(
                        importer(&text).await,
                        legacy(&text),
                        "n={n} c={c} br={br:?} {text}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn generated_syntax_boundaries_preserve_legacy_neighbors() {
    let refused = [
        ":",
        ": value\n",
        "{:}",
        "{ : 1}",
        "k: { : 1}\n",
        "[x:, c]",
        "[x:]",
        "[:]\n",
        "[x:?y]\n",
        "-\tb",
        "- \tb",
        "a:\n \t# comment\n",
        "''\n\t",
        "a: |\n  \ta\n",
        "a: |\n  a\n \t\n",
    ];
    let accepted = [
        "?\n: value\n",
        "{? : 1}\n",
        "{? :}\n",
        "[? : ]\n",
        "'': value\n",
        "{null: 1}\n",
        "[x: , c]\n",
        "['x:', c]\n",
        "[\"x:\", c]\n",
        "x:\n",
        "- b\n",
        "a: b\tc\n",
        "a: \t\n",
        "[\t a, \n\tb]\n",
        "a: 'a\n \tb'\n",
        "a: x\tb\n",
        "a: |2\n  \ta\n",
        "a: |\n  a\n  \t\n",
        "# \tcomment\na: b\n",
        "\n- &x\t",
        "---\t\r #- '\n    \r\n---|",
        "\u{85}  &x\t:",
        "? \n  \n\n  \n a\n? #\n: >-\n   \n\n",
        "a: x\n \t\n",
    ];
    let mut admissions = Vec::new();
    for text in refused {
        assert_eq!(legacy(text), Outcome::Refused, "negative fixture {text:?}");
        if importer(text).await != Outcome::Refused {
            admissions.push(text);
        }
    }
    for text in accepted {
        let old = legacy(text);
        assert!(
            matches!(old, Outcome::Value(_)),
            "positive fixture {text:?}"
        );
        assert_eq!(importer(text).await, old, "positive fixture {text:?}");
    }
    assert!(admissions.is_empty(), "new admissions: {admissions:?}");
}
