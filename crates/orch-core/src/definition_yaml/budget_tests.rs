//! The event walk's budgets and the lexical rules of the constructing-decoder
//! amendment (F-2), against small injected limits. Synthetic documents only.

use super::*;
use std::path::Path;

fn refusal(err: &Error) -> BudgetRefusal {
    match err {
        Error::Serde { source, .. } => *source
            .downcast_ref::<BudgetRefusal>()
            .unwrap_or_else(|| panic!("not a budget refusal: {err}")),
        other => panic!("not a budget refusal: {other}"),
    }
}

fn refused(rule: &'static str, limit: u64, observed: u64) -> BudgetRefusal {
    BudgetRefusal {
        rule,
        limit,
        observed,
    }
}

fn limits(f: impl FnOnce(&mut YamlLimits)) -> YamlLimits {
    let mut l = YamlLimits::SHARED;
    f(&mut l);
    l
}

fn walk(text: &str, limits: &YamlLimits) -> Result<u64> {
    guard_yaml(Path::new("doc.yml"), &Prepared::ready(text), limits)
}

fn why(text: &str, limits: &YamlLimits) -> BudgetRefusal {
    refusal(&walk(text, limits).expect_err(text))
}

#[test]
fn the_documented_limits_are_the_limits() {
    let s = YamlLimits::SHARED;
    assert_eq!(
        (
            s.source_bytes,
            s.nodes,
            s.scalar_bytes,
            s.tag_bytes,
            s.depth,
            s.aliases
        ),
        (1_048_576, 200_000, 4_194_304, 4_194_304, 128, 64)
    );
    let t = YamlLimits::STRICT;
    assert_eq!(
        (
            t.source_bytes,
            t.nodes,
            t.scalar_bytes,
            t.tag_bytes,
            t.depth,
            t.aliases
        ),
        (1_048_576, 200_000, 4_194_304, 0, 64, 64)
    );
}

#[test]
fn nodes_scalar_bytes_and_tag_bytes_are_walked_with_the_decoders_counts() {
    // Same rules as the decoder's: a key is a node, an alias expands in full, a
    // tagged value is two nodes, bytes are UTF-8.
    let doc = "a: &x [1, 2]\nb: *x\n";
    assert_eq!(walk(doc, &YamlLimits::SHARED).unwrap(), 9);
    assert!(walk(doc, &limits(|l| l.nodes = 9)).is_ok());
    assert_eq!(
        why(doc, &limits(|l| l.nodes = 8)),
        refused("expanded_nodes", 8, 9)
    );

    let doc = "a: &x abcd\nb: *x\n";
    assert!(walk(doc, &limits(|l| l.scalar_bytes = 10)).is_ok());
    assert_eq!(
        why(doc, &limits(|l| l.scalar_bytes = 9)),
        refused("expanded_bytes", 9, 10)
    );
    assert_eq!(
        why("日本語日本", &limits(|l| l.scalar_bytes = 14)),
        refused("expanded_bytes", 14, 15)
    );

    assert_eq!(walk("!foo bar", &YamlLimits::SHARED).unwrap(), 2);
    assert!(walk("!foo bar", &limits(|l| l.tag_bytes = 4)).is_ok());
    assert_eq!(
        why("!foo bar", &limits(|l| l.tag_bytes = 3)),
        refused("expanded_tag_bytes", 3, 4)
    );
    let doc = "a: &x !foo bar\nb: *x\nc: *x\n";
    assert_eq!(
        why(doc, &limits(|l| l.tag_bytes = 11)),
        refused("expanded_tag_bytes", 11, 12)
    );
    // The standard `!!` handle is its resolved text: `tag:yaml.org,2002:str`.
    assert_eq!(
        why("!!str a", &limits(|l| l.tag_bytes = 20)),
        refused("expanded_tag_bytes", 20, 21)
    );
    // No tag at all on a reader that allows none, on a node or a collection.
    for doc in ["!foo bar", "a: !x [1]\n", "a: !x {b: c}\n"] {
        assert_eq!(
            why(doc, &YamlLimits::STRICT),
            refused("tag", 0, 1),
            "{doc:?}"
        );
    }
}

#[test]
fn the_walk_and_the_decoder_charge_alike_on_documents_both_parsers_agree_on() {
    for doc in [
        "a: &x [1, 2]\nb: *x\n",
        "a: &d {x: 1}\nb: {<<: *d, y: 2}\n",
        "l:\n  - &a one\n  - &b [two, three]\n  - *a\n  - *b\n  - {k: *b}\n",
        "k: |\n  a block\n  of text\nm: >\n  folded\n",
        "[[[x]]]",
        "\"héllo\": \"wörld\"\n",
    ] {
        let walked = walk(doc, &YamlLimits::SHARED).unwrap();
        let (value, charged) = decode::decode_charged(doc, &YamlLimits::SHARED);
        value.unwrap();
        assert_eq!(walked, charged.nodes, "{doc:?}");
    }
}

#[test]
fn depth_is_counted_through_aliases_and_at_each_readers_limit() {
    let nest = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
    assert!(walk(&nest(64), &YamlLimits::STRICT).is_ok());
    assert_eq!(
        why(&nest(65), &YamlLimits::STRICT),
        refused("depth", 64, 65)
    );
    assert!(walk(&nest(128), &YamlLimits::SHARED).is_ok());
    assert_eq!(
        why(&nest(129), &YamlLimits::SHARED),
        refused("depth", 128, 129)
    );
    let doc = "a: &x [[1]]\nb: [*x]\n";
    assert!(walk(doc, &limits(|l| l.depth = 4)).is_ok());
    assert_eq!(why(doc, &limits(|l| l.depth = 3)), refused("depth", 3, 4));
    assert!(walk("x", &limits(|l| l.depth = 0)).is_ok());
}

#[test]
fn the_source_limit_counts_a_leading_bom_and_the_documents_are_read_without_it() {
    let text = "\u{feff}a: 1\n";
    let tight = limits(|l| l.source_bytes = text.len());
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let ok = rt
        .block_on(parse_yaml_bytes_with(
            Path::new("d.yml"),
            text.as_bytes(),
            &tight,
        ))
        .unwrap();
    // The mark is not part of the first key, as libyaml reads it.
    assert_eq!(ok["a"].as_u64(), Some(1));
    let tighter = limits(|l| l.source_bytes = text.len() - 1);
    let err = rt
        .block_on(parse_yaml_bytes_with(
            Path::new("d.yml"),
            text.as_bytes(),
            &tighter,
        ))
        .unwrap_err();
    assert_eq!(
        refusal(&err),
        refused("bytes", text.len() as u64 - 1, text.len() as u64)
    );
    // libyaml counts the mark as a column, so `---` after it is not a marker: the first line
    // is a plain scalar that begins with it, and `---` then a mapping is a refusal. A marker
    // on a later line is one.
    assert!(walk("\u{feff}--- a\n", &YamlLimits::SHARED).is_ok());
    assert!(walk("\u{feff}---\na: 1\n", &YamlLimits::SHARED).is_err());
    assert!(walk("\u{feff}\n---\na: 1\n", &YamlLimits::SHARED).is_ok());
    // One mark only: libyaml would drop a second, saphyr would read it, so both refuse.
    assert!(decode::decode_value("\u{feff}\u{feff}a: 1\n", &YamlLimits::SHARED).is_err());
    let err = walk("\u{feff}\u{feff}a: 1\n", &YamlLimits::SHARED).unwrap_err();
    assert!(err.to_string().contains("byte-order mark"), "{err}");
}

#[test]
fn a_line_initial_tag_directive_is_refused_before_any_node_whatever_ends_the_line() {
    let body = "---\n!e!x a\n";
    let doc_end = "a: 1\n...\n";
    for (label, text) in [
        ("LF", format!("%TAG !e! tag:x:\n{body}")),
        (
            "CRLF",
            format!("%TAG !e! tag:x:\r\n{}", body.replace('\n', "\r\n")),
        ),
        (
            "CR",
            format!("%TAG !e! tag:x:\r{}", body.replace('\n', "\r")),
        ),
        ("BOM", format!("\u{feff}%TAG !e! tag:x:\n{body}")),
        (
            "BOM and CRLF",
            format!("\u{feff}%TAG !e! tag:x:\r\n{}", body.replace('\n', "\r\n")),
        ),
        ("tab after the name", format!("%TAG\t!e!\ttag:x:\n{body}")),
        ("after a comment", format!("# c\n%TAG !e! tag:x:\n{body}")),
        ("after blank lines", format!("\n\n%TAG !e! tag:x:\n{body}")),
        (
            "after another directive",
            format!("%YAML 1.2\n%TAG !e! tag:x:\n{body}"),
        ),
        (
            "after an explicit document end",
            format!("{doc_end}%TAG !e! tag:x:\n{body}"),
        ),
        ("after NEL", format!("# c\u{85}%TAG !e! tag:x:\n{body}")),
        ("after LS", format!("# c\u{2028}%TAG !e! tag:x:\n{body}")),
        ("after PS", format!("# c\u{2029}%TAG !e! tag:x:\n{body}")),
    ] {
        assert_eq!(
            why(&text, &YamlLimits::SHARED),
            refused("directive", 0, 1),
            "{label}"
        );
    }
}

#[test]
fn directive_looking_text_that_is_scalar_data_is_not_a_directive() {
    for text in [
        // Block, plain, quoted and flow scalars, at the start of a line or not.
        "k: |\n  %TAG !e! tag:x:\n",
        "k: >\n  %TAG !e! tag:x:\n",
        "k: \"a\n  %TAG b\"\n",
        "a\n%TAG b\n",
        "\"a\n%TAG b\"\n",
        "k: [a\n%TAG b]\n",
        "k: '%TAG !e! tag:x:'\n",
        "k: x%TAG\n",
        // Other directives, and a directive the parsers never saw as `TAG`.
        "%YAML 1.2\n---\na: 1\n",
    ] {
        walk(text, &YamlLimits::SHARED).unwrap_or_else(|e| panic!("{text:?}: {e}"));
    }
}

#[test]
fn anchor_and_alias_names_are_ascii_letters_digits_underscore_and_dash() {
    for text in [
        "a: &é 1\n",
        "a: &x.y 1\n",
        "a: &x:y 1\n",
        "a: &x/y 1\n",
        "a: &x@y 1\n",
        "a: &日本 1\n",
        "a: [&x\u{a0}1]\n",
        "a: &x 1\nb: *x\nc: &y\u{2028}2\n",
    ] {
        assert_eq!(
            why(text, &YamlLimits::SHARED),
            refused("anchor_name", 0, 1),
            "{text:?}"
        );
    }
    // A bad name is refused by its rule, and none of it is echoed.
    let err = walk("a: &x\u{202e}y 1\n", &YamlLimits::SHARED).unwrap_err();
    let message = err.to_string();
    assert!(
        !message.contains('\u{202e}') && !message.contains("x"),
        "{message}"
    );
    for text in [
        "a: &Az_09-x 1\nb: *Az_09-x\n",
        "a: &_ 1\nb: *_\n",
        "a: &- 1\nb: *-\n",
        "a: &X 1\nb: &x 2\nc: [*X, *x]\n",
    ] {
        walk(text, &YamlLimits::SHARED).unwrap_or_else(|e| panic!("{text:?}: {e}"));
    }
}

#[test]
fn a_name_is_defined_once_per_document_and_the_table_starts_empty_at_each_document() {
    walk("a: &x 1\nb: *x\n---\nc: &x 2\nd: *x\n", &YamlLimits::SHARED).unwrap();
    // A big first document does not leave its table's capacity to the second.
    let big: String = (0..2000).map(|n| format!("- &a{n} v\n")).collect();
    let text = format!("{big}---\n- &z 1\n");
    let mut names = AnchorNames::new(&text);
    let mut starts = 0;
    for event in saphyr_parser::Parser::new_from_str(&text) {
        let (event, span) = event.unwrap();
        let second_start = matches!(event, Event::DocumentStart(_)) && starts == 1;
        starts += usize::from(matches!(event, Event::DocumentStart(_)));
        names.observe(&event, span).unwrap();
        if second_start {
            assert_eq!(
                names.names.capacity(),
                0,
                "the table was cleared, not replaced"
            );
            assert_eq!(names.stats().name_bytes, 0);
        }
    }
}

/// What a parse of the text builds, from the parser's own events and its own
/// alias numbers, with scalars kept as text. The decoder resolves the same
/// document with a different parser, so where the two trees agree the aliases
/// mean the same nodes.
#[derive(Clone, Debug, PartialEq)]
enum Tree {
    Scalar(String),
    List(Vec<Tree>),
    Map(Vec<(Tree, Tree)>),
}

fn saphyr_tree(text: &str) -> Tree {
    use saphyr_parser::{Event, Parser};
    enum Open {
        List(Vec<Tree>),
        Map(Vec<Tree>),
    }
    let mut anchors: std::collections::HashMap<usize, Tree> = Default::default();
    let mut stack: Vec<(usize, Open)> = Vec::new();
    let mut root = None;
    let put = |tree: Tree, stack: &mut Vec<(usize, Open)>, root: &mut Option<Tree>| match stack
        .last_mut()
    {
        Some((_, Open::List(items) | Open::Map(items))) => items.push(tree),
        None => *root = Some(tree),
    };
    for event in Parser::new_from_str(text) {
        match event.unwrap().0 {
            Event::Scalar(value, _, id, _) => {
                let tree = Tree::Scalar(value.to_string());
                if id != 0 {
                    anchors.insert(id, tree.clone());
                }
                put(tree, &mut stack, &mut root);
            }
            Event::SequenceStart(id, _) => stack.push((id, Open::List(Vec::new()))),
            Event::MappingStart(id, _) => stack.push((id, Open::Map(Vec::new()))),
            Event::SequenceEnd | Event::MappingEnd => {
                let (id, open) = stack.pop().unwrap();
                let tree = match open {
                    Open::List(items) => Tree::List(items),
                    Open::Map(items) => {
                        let mut pairs = Vec::new();
                        let mut it = items.into_iter();
                        while let (Some(k), Some(v)) = (it.next(), it.next()) {
                            pairs.push((k, v));
                        }
                        Tree::Map(pairs)
                    }
                };
                if id != 0 {
                    anchors.insert(id, tree.clone());
                }
                put(tree, &mut stack, &mut root);
            }
            Event::Alias(id) => {
                let tree = anchors.get(&id).expect("alias of a closed anchor").clone();
                put(tree, &mut stack, &mut root);
            }
            _ => {}
        }
    }
    root.expect("one node")
}

fn value_tree(value: &serde_yaml_ng::Value) -> Tree {
    use serde_yaml_ng::Value;
    match value {
        Value::String(s) => Tree::Scalar(s.clone()),
        Value::Sequence(items) => Tree::List(items.iter().map(value_tree).collect()),
        Value::Mapping(map) => Tree::Map(
            map.iter()
                .map(|(k, v)| (value_tree(k), value_tree(v)))
                .collect(),
        ),
        other => panic!("the corpus holds string scalars only: {other:?}"),
    }
}

/// Alias identity, traced separately from cost. For every alias form the readers
/// accept (a name defined once, in the restricted alphabet), the decoder's value is
/// the tree the guard's parser resolved its aliases to, node for node. Documents
/// with a repeated or unrestricted name are not in this corpus: they are refused.
#[test]
fn an_alias_means_the_same_node_to_both_parsers_for_every_accepted_name() {
    for text in [
        "a: &x one\nb: *x\n",
        "a: &x [one, two]\nb: *x\nc: [*x, *x]\n",
        "a: &x {k: v}\nb: {<<: *x, j: w}\n",
        "- &first one\n- &second [*first, two]\n- &third {k: *second}\n- *third\n- *first\n",
        "&root_a [one, &inner two, *inner]\n",
        "k: &x\n  - one\n  - two\nm: *x\n",
        "a: &x |\n  block text\nb: *x\n",
        "a: &x \"quoted\"\nb: [*x, {c: *x}]\n",
        "&k key: &v value\nother: *k\nthird: *v\n",
        "a: &A one\nb: &a two\nc: [*A, *a]\n",
        "a: &x 'one'\nb: &y [*x]\nc: &z {d: *y}\ne: [*z, *y, *x]\n",
        "a: &1 one\nb: &22 two\nc: [*1, *22]\n",
        "a: &x-y_z one\nb: *x-y_z\n",
        "a: {&k key: &v value}\nb: [*k, *v]\n",
    ] {
        assert!(
            walk(text, &YamlLimits::SHARED).is_ok(),
            "the guard accepts {text:?}"
        );
        let (value, charged) = decode::decode_charged(text, &YamlLimits::SHARED);
        let value = value.unwrap_or_else(|e| panic!("{text:?}: {e:?}"));
        assert_eq!(value_tree(&value), saphyr_tree(text), "{text:?}");
        assert_eq!(
            charged.nodes,
            walk(text, &YamlLimits::SHARED).unwrap(),
            "{text:?}"
        );
    }
}

/// The class the lexer rules close: a repeated name, or a name the two parsers end
/// in different places, is refused by the guard before any value is built.
#[test]
fn a_name_the_two_parsers_would_read_differently_never_reaches_the_decoder() {
    for text in [
        "a: &x 1\nb: &x 2\nc: &y 3\nd: *x\n",
        "a: &x:y 1\nb: &x 2\nc: *x\n",
        "a: &a&b 1\nb: *a&b\n",
        "a: &x,y [1]\n",
    ] {
        let err = walk(text, &YamlLimits::SHARED).expect_err(text);
        assert!(
            matches!(&err, Error::Domain(_) | Error::Serde { .. }),
            "{text:?}: {err}"
        );
    }
}

/// The value is built by the budgeted decoder, not by the library's own: an empty
/// stream is no event at all to the walk, but the decoder builds one null node for
/// it, so only the decoder's charge can refuse it under a limit of no nodes.
#[tokio::test]
async fn the_read_pipeline_builds_its_value_with_the_budgeted_decoder() {
    let none = limits(|l| l.nodes = 0);
    for text in ["", "# only a comment\n"] {
        let err = parse_yaml_bytes_with(Path::new("d.yml"), text.as_bytes(), &none)
            .await
            .expect_err(text);
        assert_eq!(refusal(&err), refused("expanded_nodes", 0, 1), "{text:?}");
    }
    let one = limits(|l| l.nodes = 1);
    let value = parse_yaml_bytes_with(Path::new("d.yml"), b"", &one)
        .await
        .unwrap();
    assert!(value.is_null());
}

#[tokio::test]
async fn the_strict_reader_names_the_rule_it_refused_under() {
    let big = format!(
        "a: &x [{}]\nl:\n{}",
        "1,".repeat(3500),
        "  - *x\n".repeat(60)
    );
    let err = parse_definition_yaml_bytes(Path::new("d.yml"), big.as_bytes())
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("budget expanded_nodes: limit 200000"),
        "{err}"
    );
    for (doc, needle) in [
        ("%TAG !e! tag:x:\n---\na: 1\n", "%TAG"),
        ("a: &x.y 1\n", "anchor or alias name"),
        ("a: !t 1\n", "explicit YAML tags"),
        ("\u{feff}\u{feff}a: 1\n", "byte-order mark"),
    ] {
        let err = parse_definition_yaml_bytes(Path::new("d.yml"), doc.as_bytes())
            .await
            .unwrap_err();
        assert!(err.to_string().contains(needle), "{doc:?}: {err}");
    }
    // The mark is a column of the first line (libyaml), so a second key at column 0 is a
    // dedent and a refusal, as in 1.0; the mark alone on its line, or one key, reads.
    assert!(
        parse_definition_yaml_bytes(Path::new("d.yml"), "\u{feff}a: 1\r\nb: [x]\r\n".as_bytes())
            .await
            .is_err()
    );
    let ok = parse_definition_yaml_bytes(
        Path::new("d.yml"),
        "\u{feff}\r\na: 1\r\nb: [x]\r\n".as_bytes(),
    )
    .await
    .unwrap();
    assert_eq!(ok["a"], 1);
    let ok = parse_definition_yaml_bytes(Path::new("d.yml"), "\u{feff}a: [x]\r\n".as_bytes())
        .await
        .unwrap();
    assert_eq!(ok["a"][0], "x");
}

#[tokio::test]
async fn original_source_limit_is_separate_from_growing_correction_scratch() {
    // Small ordinary quoted values: rendering the literal quotes/backslashes grows source text.
    for doc in [
        "k: '\"\\\"\\\"\\\"\\\u{2028}x'\n",
        "k: |\n  \"\\\"\\\"\\\"\\\u{2028}  x\n",
    ] {
        let tight = limits(|l| l.source_bytes = doc.len());
        let path = Path::new("d.yml");
        let mut scratch = SeparatorLedger::for_source(doc.len());
        let corrected = line_separators::read_text(doc, tight.depth, &mut scratch).unwrap();
        assert!(corrected.len() > doc.len(), "{doc:?}: {corrected:?}");
        let value = parse_yaml_bytes_with(path, doc.as_bytes(), &tight)
            .await
            .unwrap();
        assert_eq!(
            value,
            serde_yaml_ng::from_str::<serde_yaml_ng::Value>(doc).unwrap()
        );
        let over = format!("{doc} ");
        let err = parse_yaml_bytes_with(path, over.as_bytes(), &tight)
            .await
            .unwrap_err();
        assert_eq!(
            refusal(&err),
            refused("bytes", doc.len() as u64, over.len() as u64)
        );
    }
}

#[tokio::test]
async fn scalar_and_tag_refusals_explain_the_shared_and_strict_migration() {
    for (doc, tight, rule) in [
        (
            "k: abcd\n",
            limits(|l| l.scalar_bytes = 4),
            "expanded_bytes",
        ),
        (
            "!foo bar",
            limits(|l| l.tag_bytes = 3),
            "expanded_tag_bytes",
        ),
    ] {
        let path = Path::new("d.yml");
        let err = parse_yaml_bytes_with(path, doc.as_bytes(), &tight)
            .await
            .unwrap_err();
        assert_eq!(refusal(&err).rule, rule);
        let strict = strict_yaml_error(path, &err);
        for message in [err.to_string(), strict.to_string()] {
            assert!(message.contains("stricter than 1.0"), "{message}");
            assert!(
                message.contains("Preserve the original and edit a copy"),
                "{message}"
            );
            assert!(message.len() < 512, "{message}");
        }
    }
}
