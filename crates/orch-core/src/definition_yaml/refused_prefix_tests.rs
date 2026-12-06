//! E51 refused-prefix evidence for the shared and strict readers: each directive and invalid-name
//! form is refused at the event that carries it, with its recorded rule and diagnostic, and the
//! ledgers never hold more than the selected limit. The limit is exact: the peak of the refused
//! read admits the same refusal, and one byte less refuses on memory first. Synthetic documents
//! only.

use super::*;
use std::path::Path;

const TAG: &str = "%TAG !e! tag:example.com,2000:";
type Rule = (&'static str, u64, u64);
const DIRECTIVE: Rule = ("directive", 0, 1);
const NAME: Rule = ("anchor_name", 0, 1);

struct Doc {
    label: String,
    text: String,
    rule: Rule,
}

/// Documents whose first fault is a `%TAG` directive or an invalid anchor name, with the rule the
/// shared reader names for it. The dependency parser would refuse some of them later still (an
/// unterminated flow collection, a second document): the carrying event is admitted first.
fn refused_prefixes() -> Vec<Doc> {
    let mut docs = Vec::new();
    let mut add = |label: String, rule: Rule, text: String| docs.push(Doc { label, text, rule });
    for (label, b) in [
        ("LF", "\n"),
        ("CRLF", "\r\n"),
        ("CR", "\r"),
        ("NEL", "\u{85}"),
    ] {
        for (place, text) in [
            ("at the start", format!("{TAG}{b}---{b}k: v{b}")),
            ("after a comment", format!("# c{b}{TAG}{b}---{b}k: v{b}")),
            ("after a blank line", format!("{b}{TAG}{b}---{b}k: v{b}")),
            ("after %YAML", format!("%YAML 1.2{b}{TAG}{b}---{b}k: v{b}")),
            (
                "after a document end",
                format!("k: v{b}...{b}{TAG}{b}---{b}j: w{b}"),
            ),
        ] {
            add(format!("{label} directive {place}"), DIRECTIVE, text);
        }
    }
    for (label, text) in [
        ("BOM then directive", format!("\u{feff}{TAG}\n---\nk: v\n")),
        (
            "tab-separated directive",
            "%TAG\t!e!\ttag:x:\n---\nk: v\n".to_owned(),
        ),
        (
            "directive, then an unterminated flow",
            format!("{TAG}\n---\nk: [\n"),
        ),
        (
            "directive, then an invalid name",
            format!("{TAG}\n---\nk: &a.b v\n"),
        ),
        (
            "LS in a comment, then a directive",
            format!("# a\u{2028}b\n{TAG}\n---\nk: 'x\u{2028}y'\n"),
        ),
        (
            "PS in a comment, then a directive",
            format!("# a\u{2029}b\n{TAG}\n---\nk: v\n"),
        ),
    ] {
        add(label.to_owned(), DIRECTIVE, text);
    }
    for s in [
        "a.b", "a:b", "a/b", "a$", "a@", "a'", "é", "日本", "a.", ".a", "a..b",
    ] {
        for (ctx, t) in [
            ("block value", "k: &{s} v\n"),
            ("block sequence", "- &{s} v\n"),
            ("on a key", "&{s} k: v\n"),
            ("on a flow sequence", "k: &{s} [x]\n"),
            ("in a flow sequence", "[&{s} x]\n"),
            ("in a flow mapping", "{&{s} a: b}\n"),
            ("explicit key", "? &{s} k\n: v\n"),
            ("root", "&{s} v\n"),
            ("empty value", "k: &{s}\n"),
        ] {
            add(format!("anchor {s:?} {ctx}"), NAME, t.replace("{s}", s));
        }
    }
    for (label, text) in [
        ("after a valid anchor", "a: &x 1\nb: &c.d 2\n"),
        ("then an unterminated flow", "k: &a.b v\nj: [\n"),
        ("then a second document", "k: &a.b v\n---\nj: 1\n"),
        ("used again as an alias", "a: &a.b x\nb: *a.b\n"),
        (
            "before a repeated valid name",
            "c: &y.z 3\na: &x 1\nb: &x 2\n",
        ),
        ("after %YAML", "%YAML 1.2\n---\nk: &a.b v\n"),
    ] {
        add(format!("invalid name {label}"), NAME, text.to_owned());
    }
    docs
}

fn rule_of(err: &Error) -> Option<Rule> {
    match err {
        Error::Serde { source, .. } => source
            .downcast_ref::<BudgetRefusal>()
            .map(|r| (r.rule, r.limit, r.observed)),
        _ => None,
    }
}

async fn shared(text: &str, limit: Option<usize>) -> (Error, SeparatorLedger) {
    let mut ledger = limit.map_or_else(
        || SeparatorLedger::for_source(text.len()),
        SeparatorLedger::new,
    );
    let err = parse_yaml_bytes_scratch(
        Path::new("d.yml"),
        text.as_bytes(),
        &YamlLimits::SHARED,
        &mut ledger,
    )
    .await
    .unwrap_err();
    (err, ledger)
}

/// The strict reader's refusal message, and the ledgers of its preliminary walk and shared read.
async fn strict(
    text: &str,
    walk_limit: Option<usize>,
) -> (String, SeparatorLedger, SeparatorLedger) {
    let mut walk = walk_limit.map_or_else(
        || SeparatorLedger::for_source(text.len()),
        SeparatorLedger::new,
    );
    let mut read = SeparatorLedger::for_source(text.len());
    let err = parse_definition_yaml_bytes_scratch(
        Path::new("d.yml"),
        text.as_bytes(),
        &mut walk,
        &mut read,
    )
    .await
    .unwrap_err();
    (err.to_string(), walk, read)
}

#[tokio::test]
async fn the_shared_reader_refuses_each_prefix_with_its_rule_within_the_selected_limit() {
    for doc in refused_prefixes() {
        let (err, ledger) = shared(&doc.text, None).await;
        assert_eq!(rule_of(&err), Some(doc.rule), "{}: {err}", doc.label);
        assert!(ledger.peak() <= ledger.limit(), "{}", doc.label);
        assert_eq!(ledger.live_of(SeparatorTerm::Output), 0, "{}", doc.label);
    }
}

#[tokio::test]
async fn the_shared_refused_prefix_limit_is_exact() {
    for doc in refused_prefixes() {
        let (_, ledger) = shared(&doc.text, None).await;
        let peak = ledger.peak();
        let (at, _) = shared(&doc.text, Some(peak)).await;
        assert_eq!(rule_of(&at), Some(doc.rule), "{}: at {peak}", doc.label);
        let (below, _) = shared(&doc.text, Some(peak - 1)).await;
        assert_eq!(
            rule_of(&below).map(|r| r.0),
            Some(LINE_BREAK_MEMORY_RULE),
            "{}: below {peak}: {below}",
            doc.label
        );
    }
}

#[tokio::test]
async fn the_strict_walk_refuses_each_prefix_within_the_selected_limit_and_never_reaches_the_read()
{
    for doc in refused_prefixes() {
        if has_line_separator(&doc.text) {
            continue; // The strict walk reports any text holding an LS or PS by that name (issue 636).
        }
        let want = if doc.rule == DIRECTIVE {
            "`%TAG` directive"
        } else {
            "anchor or alias name"
        };
        let (message, walk, read) = strict(&doc.text, None).await;
        assert!(message.contains(want), "{}: {message}", doc.label);
        assert!(walk.peak() <= walk.limit(), "{}", doc.label);
        assert_eq!(walk.live_of(SeparatorTerm::Output), 0, "{}", doc.label);
        assert_eq!(
            read.peak(),
            0,
            "{}: the shared read must not be reached",
            doc.label
        );
        let peak = walk.peak();
        let (at, _, _) = strict(&doc.text, Some(peak)).await;
        assert_eq!(at, message, "{}: at {peak}", doc.label);
        let (below, _, _) = strict(&doc.text, Some(peak - 1)).await;
        assert!(
            below.contains(LINE_BREAK_MEMORY_RULE),
            "{}: below {peak}: {below}",
            doc.label
        );
    }
}

#[tokio::test]
async fn a_percent_yaml_refusal_keeps_the_parsers_diagnostic_in_both_readers() {
    for (text, shared_says, strict_says) in [
        (
            "%YAML 1.2\n%YAML 1.2\n---\nk: v\n",
            "duplicate version directive",
            "invalid YAML document",
        ),
        (
            "%YAML\n---\nk: v\n",
            "did not find expected version number",
            "invalid YAML document",
        ),
        (
            "%YAML 1.2 extra\n---\nk: v\n",
            "did not find expected comment or line break",
            "invalid YAML document",
        ),
        (
            "%YAML 1.2\nk: v\n",
            "did not find expected <document start>",
            "invalid YAML document",
        ),
        (
            "a: 1\n%YAML 1.2\n---\nb: 2\n",
            "missing explicit document end marker before directive",
            "invalid YAML document",
        ),
        (
            "%FOO bar\n---\nk: v\n",
            "unknown YAML directive",
            "unknown YAML directive",
        ),
        // The parser refuses before it emits the document start that would carry the directive.
        (
            "%YAML 1.2\n%YAML 1.2\n%TAG !e! tag:x:\n---\nk: v\n",
            "duplicate version directive",
            "invalid YAML document",
        ),
    ] {
        let (err, ledger) = shared(text, None).await;
        assert!(
            rule_of(&err).is_none() && err.to_string().contains(shared_says),
            "{text:?}: {err}"
        );
        assert!(ledger.peak() <= ledger.limit(), "{text:?}");
        let (message, walk, _) = strict(text, None).await;
        assert!(message.contains(strict_says), "{text:?}: {message}");
        assert!(walk.peak() <= walk.limit(), "{text:?}");
    }
}

/// The dependency's own work before the carrying event is counted against the limit, not hidden:
/// a long run of comments, and the flow collection whose queued tokens are the largest the parser
/// holds, each stay within the allowance that is derived from the source length.
#[tokio::test]
async fn a_long_refused_prefix_stays_within_the_limit_and_the_limit_is_exact() {
    let comments =
        "# xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n"
            .repeat(800);
    let flow = format!("[{}&a.b x]\n", "a:,".repeat(21_845));
    for (label, text, rule) in [
        (
            "comments then %TAG",
            format!("{comments}{TAG}\n---\nk: v\n"),
            DIRECTIVE,
        ),
        (
            "comments then invalid name",
            format!("{comments}k: &a.b v\n"),
            NAME,
        ),
        (
            "a flow collection of pairs, then an invalid name",
            flow,
            NAME,
        ),
    ] {
        let (err, ledger) = shared(&text, None).await;
        assert_eq!(rule_of(&err), Some(rule), "{label}: {err}");
        assert!(ledger.peak() <= ledger.limit(), "{label}");
        let peak = ledger.peak();
        let (at, _) = shared(&text, Some(peak)).await;
        assert_eq!(rule_of(&at), Some(rule), "{label}: at {peak}");
        let (below, _) = shared(&text, Some(peak - 1)).await;
        assert_eq!(
            rule_of(&below).map(|r| r.0),
            Some(LINE_BREAK_MEMORY_RULE),
            "{label}: below {peak}"
        );
    }
}

/// The refusal a policy fault is reported as when the text also holds a raw LS or PS: its own rule
/// or diagnostic, as the signed contract preserves, not `line_break`. Covers an invalid name, a
/// repeat, an unknown directive and a misplaced byte-order mark. Failed at 9d7c62f34: the
/// correction passes reported every policy fault but `%TAG` as an unprovable separator.
#[tokio::test]
async fn a_raw_separator_does_not_hide_the_rule_of_an_invalid_name_a_repeat_or_an_unknown_directive()
 {
    for b in ["\u{2028}", "\u{2029}"] {
        for (text, rule, says) in [
            (format!("a: 'x{b}y'\nk: &a.b v\n"), Some(NAME), ""),
            (format!("k: &a.b v\na: 'x{b}y'\n"), Some(NAME), ""),
            (format!("k: 'x{b}y'\n...\n---\nj: &a.b 1\n"), Some(NAME), ""),
            (
                format!("a: 'x{b}y'\nb: &x 1\nc: &x 2\n"),
                None,
                "defined more than once",
            ),
            (
                format!("b: &x 1\nc: &x 2\na: 'x{b}y'\n"),
                None,
                "defined more than once",
            ),
            (
                format!("%FOO bar\n---\nk: 'x{b}y'\n"),
                None,
                "unknown YAML directive",
            ),
            // A byte-order mark that is not the first character of the source.
            (
                format!("a: 'x{b}y'\n# \u{feff}c\nk: v\n"),
                None,
                "a byte-order mark may begin the source once",
            ),
            (
                format!("# \u{feff}c\na: 'x{b}y'\n"),
                None,
                "a byte-order mark may begin the source once",
            ),
        ] {
            let (err, _) = shared(&text, None).await;
            assert_eq!(rule_of(&err), rule, "{text:?}: {err}");
            assert!(err.to_string().contains(says), "{text:?}: {err}");
        }
    }
}
