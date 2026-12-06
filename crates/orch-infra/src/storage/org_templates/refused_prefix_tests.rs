//! E51 refused-prefix evidence for the organization reader, which walks the text itself before it
//! hands it to the shared read: each directive and invalid-name form is refused in that walk, with
//! the shared reader's rule and diagnostic, the shared read is never reached, and the walk's ledger
//! never holds more than the selected limit. Synthetic documents only.

use super::*;
use orch_core::definition_yaml::{
    BudgetRefusal, LINE_BREAK_MEMORY_RULE, SeparatorLedger, SeparatorTerm,
};

const TAG: &str = "%TAG !e! tag:example.com,2000:";
type Rule = (&'static str, u64, u64);
const DIRECTIVE: Rule = ("directive", 0, 1);
const NAME: Rule = ("anchor_name", 0, 1);

fn rule_of(err: &Error) -> Option<Rule> {
    match err {
        Error::Serde { source, .. } => source
            .downcast_ref::<BudgetRefusal>()
            .map(|r| (r.rule, r.limit, r.observed)),
        _ => None,
    }
}

async fn read(text: &str, walk_limit: Option<usize>) -> (Error, SeparatorLedger, SeparatorLedger) {
    let mut walk = walk_limit.map_or_else(
        || SeparatorLedger::for_source(text.len()),
        SeparatorLedger::new,
    );
    let mut shared = SeparatorLedger::for_source(text.len());
    let err = parse_document_scratch(Path::new("d.yml"), text.as_bytes(), &mut walk, &mut shared)
        .await
        .unwrap_err();
    (err, walk, shared)
}

fn refused_prefixes() -> Vec<(String, String, Rule)> {
    let mut docs = Vec::new();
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
            ("with a tagged body", format!("{TAG}{b}---{b}!e!x a{b}")),
        ] {
            docs.push((format!("{label} directive {place}"), text, DIRECTIVE));
        }
    }
    for (label, text) in [
        ("BOM then directive", format!("\u{feff}{TAG}\n---\nk: v\n")),
        (
            "directive, then an unterminated flow",
            format!("{TAG}\n---\nk: [\n"),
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
        docs.push((label.to_owned(), text, DIRECTIVE));
    }
    for s in ["a.b", "a:b", "a/b", "a$", "é", "日本", "a.", ".a"] {
        for (ctx, t) in [
            ("block value", "k: &{s} v\n"),
            ("block sequence", "- &{s} v\n"),
            ("on a key", "&{s} k: v\n"),
            ("in a flow sequence", "[&{s} x]\n"),
            ("in a flow mapping", "{&{s} a: b}\n"),
            ("explicit key", "? &{s} k\n: v\n"),
            ("empty value", "k: &{s}\n"),
        ] {
            docs.push((format!("anchor {s:?} {ctx}"), t.replace("{s}", s), NAME));
        }
    }
    for (label, text) in [
        ("after a valid anchor", "a: &x 1\nb: &c.d 2\n"),
        ("then an unterminated flow", "k: &a.b v\nj: [\n"),
        ("then a second document", "k: &a.b v\n---\nj: 1\n"),
        ("before a tagged node", "k: &a.b !foo v\n"),
        ("after a tag property", "k: !foo &a.b v\n"),
        ("after %YAML", "%YAML 1.2\n---\nk: &a.b v\n"),
    ] {
        docs.push((format!("invalid name {label}"), text.to_owned(), NAME));
    }
    docs
}

#[tokio::test]
async fn the_organization_walk_refuses_each_prefix_with_its_rule_within_the_selected_limit() {
    for (label, text, rule) in refused_prefixes() {
        let (err, walk, shared) = read(&text, None).await;
        assert_eq!(rule_of(&err), Some(rule), "{label}: {err}");
        assert!(walk.peak() <= walk.limit(), "{label}");
        assert_eq!(walk.live_of(SeparatorTerm::Output), 0, "{label}");
        assert_eq!(
            shared.peak(),
            0,
            "{label}: the shared read must not be reached"
        );
    }
}

#[tokio::test]
async fn the_organization_refused_prefix_limit_is_exact() {
    for (label, text, rule) in refused_prefixes() {
        let (_, walk, _) = read(&text, None).await;
        let peak = walk.peak();
        let (at, _, _) = read(&text, Some(peak)).await;
        assert_eq!(rule_of(&at), Some(rule), "{label}: at {peak}");
        let (below, _, _) = read(&text, Some(peak - 1)).await;
        assert!(
            below.to_string().contains(LINE_BREAK_MEMORY_RULE),
            "{label}: below {peak}: {below}"
        );
    }
}

#[tokio::test]
async fn a_long_prefix_before_the_carrying_event_is_counted_and_stays_within_the_limit() {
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
        ("flow pairs then invalid name", flow, NAME),
    ] {
        let (err, walk, shared) = read(&text, None).await;
        assert_eq!(rule_of(&err), Some(rule), "{label}: {err}");
        assert!(walk.peak() <= walk.limit(), "{label}");
        assert_eq!(shared.peak(), 0, "{label}");
        let peak = walk.peak();
        let (below, _, _) = read(&text, Some(peak - 1)).await;
        assert!(
            below.to_string().contains(LINE_BREAK_MEMORY_RULE),
            "{label}: below {peak}"
        );
    }
}

/// As the shared reader's test of the same name: the organization walk must name the fault, not
/// `line_break`, when the text also holds a raw LS or PS: an invalid name, a repeat, an unknown
/// directive or a misplaced byte-order mark. Failed at 9d7c62f34, whose walk mapped every policy
/// fault but `%TAG` to the separator refusal.
#[tokio::test]
async fn a_raw_separator_does_not_hide_the_rule_of_an_invalid_name_a_repeat_or_an_unknown_directive()
 {
    for b in ["\u{2028}", "\u{2029}"] {
        for (text, rule, says) in [
            (format!("a: 'x{b}y'\nk: &a.b v\n"), Some(NAME), ""),
            (format!("k: &a.b v\na: 'x{b}y'\n"), Some(NAME), ""),
            (
                format!("a: 'x{b}y'\nb: &x 1\nc: &x 2\n"),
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
            let (err, _, _) = read(&text, None).await;
            assert_eq!(rule_of(&err), rule, "{text:?}: {err}");
            assert!(err.to_string().contains(says), "{text:?}: {err}");
        }
    }
}
