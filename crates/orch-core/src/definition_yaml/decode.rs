//! Construct values only from safe, pinned saphyr events. The temporary arena
//! retains source nodes without expanding aliases; finished anchors refer to arena
//! indexes, never copies of values. Separate staging and construction budgets bound
//! unfinished/refused prefixes and every eventual expansion, respectively.

use super::Prepared;
use super::{BudgetRefusal, EventError, YamlLimits};
use saphyr_parser::{Event, ScalarStyle};
use serde::de;
use serde_yaml_ng::value::{Tag, TaggedValue};
use serde_yaml_ng::{Mapping, Value};
use std::{borrow::Cow, cell::Cell, collections::HashMap, fmt};

const MAX_DIAGNOSTIC_KEY_CHARS: usize = 64;

#[derive(Debug)]
pub(super) enum Fault {
    Budget(BudgetRefusal),
    Yaml(serde_yaml_ng::Error),
}

struct Budget<'l> {
    limits: &'l YamlLimits,
    nodes: Cell<u64>,
    bytes: Cell<u64>,
    tag_bytes: Cell<u64>,
    /// The first refusal. The serde error that carries it up through the library is
    /// only a message; this is what the caller reads.
    fault: Cell<Option<BudgetRefusal>>,
}

impl Budget<'_> {
    fn charge(
        &self,
        counter: &Cell<u64>,
        amount: u64,
        rule: &'static str,
        limit: u64,
    ) -> Result<(), BudgetRefusal> {
        let sum = counter.get().checked_add(amount);
        let observed = sum.unwrap_or(u64::MAX);
        if sum.is_none() || observed > limit {
            return Err(BudgetRefusal {
                rule,
                limit,
                observed,
            });
        }
        counter.set(observed);
        Ok(())
    }

    fn refuse(&self, refusal: BudgetRefusal) -> serde_yaml_ng::Error {
        if self.fault.get().is_none() {
            self.fault.set(Some(refusal));
        }
        de::Error::custom(refusal)
    }

    fn node(&self) -> DecodeResult<()> {
        self.charge(&self.nodes, 1, "expanded_nodes", self.limits.nodes)
            .map_err(|r| self.refuse(r))
    }

    fn text(&self, len: usize) -> DecodeResult<()> {
        self.charge(
            &self.bytes,
            len as u64,
            "expanded_bytes",
            self.limits.scalar_bytes,
        )
        .map_err(|r| self.refuse(r))
    }

    fn tag(&self, len: u64) -> DecodeResult<()> {
        let (rule, limit) = if self.limits.tag_bytes == 0 {
            ("tag", 0)
        } else {
            ("expanded_tag_bytes", self.limits.tag_bytes)
        };
        match self.charge(&self.tag_bytes, len, rule, limit) {
            Ok(()) => Ok(()),
            // With no tag allowed the first tag is the whole story.
            Err(_) if limit == 0 => Err(self.refuse(BudgetRefusal {
                rule,
                limit,
                observed: 1,
            })),
            Err(r) => Err(self.refuse(r)),
        }
    }

    /// Enter a collection that has `depth` collections around it.
    fn open(&self, depth: u64) -> DecodeResult<()> {
        let levels = depth.saturating_add(1);
        if levels > self.limits.depth {
            return Err(self.refuse(BudgetRefusal {
                rule: "depth",
                limit: self.limits.depth,
                observed: levels,
            }));
        }
        self.node()
    }
}

enum Kind<'t> {
    Scalar(Cow<'t, str>, ScalarStyle),
    Sequence(Vec<usize>),
    Mapping(Vec<usize>),
    Alias(usize),
}

struct Node<'t> {
    kind: Kind<'t>,
    tag: Option<Cow<'t, saphyr_parser::Tag>>,
    anchor: usize,
}

type DecodeResult<T> = Result<T, serde_yaml_ng::Error>;

fn invalid(message: impl fmt::Display) -> serde_yaml_ng::Error {
    de::Error::custom(message)
}

/// Tokens and their text are moved out of the parser after staging charges.
/// There is no event replay, reparsing, or expansion in this arena.
fn arena<'t>(prepared: &'t Prepared<'t>, budget: &Budget<'_>) -> DecodeResult<Vec<Node<'t>>> {
    let mut anchors = HashMap::new();
    let mut open: Vec<usize> = Vec::new();
    let mut nodes: Vec<Node<'t>> = Vec::new();
    let mut documents = 0usize;
    let mut aliases = 0usize;
    for event in prepared.checked_events() {
        let (event, _, _) = event.map_err(|error| match error {
            EventError::Parser(error) => invalid(error),
            EventError::Policy(fault) => budget.refuse(fault.refusal()),
        })?;
        let sequence = matches!(event, Event::SequenceStart(..));
        let (kind, tag, anchor, collection) = match event {
            Event::DocumentStart(_) => {
                documents += 1;
                anchors = HashMap::new();
                if documents > 1 {
                    return Err(invalid(
                        "deserializing from YAML containing more than one document is not supported",
                    ));
                }
                continue;
            }
            Event::Scalar(text, style, anchor, tag) => {
                budget.node()?;
                budget.text(text.len())?;
                (Kind::Scalar(text, style), tag, anchor, false)
            }
            Event::SequenceStart(anchor, tag) | Event::MappingStart(anchor, tag) => {
                budget.open(open.len() as u64)?;
                let kind = if sequence {
                    Kind::Sequence(Vec::new())
                } else {
                    Kind::Mapping(Vec::new())
                };
                (kind, tag, anchor, true)
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let index = open
                    .pop()
                    .ok_or_else(|| invalid("unbalanced YAML collection"))?;
                if nodes[index].anchor != 0 {
                    anchors.insert(nodes[index].anchor, index);
                }
                continue;
            }
            Event::Alias(id) => {
                aliases += 1;
                if aliases > budget.limits.aliases {
                    return Err(budget.refuse(BudgetRefusal {
                        rule: "aliases",
                        limit: budget.limits.aliases as u64,
                        observed: aliases as u64,
                    }));
                }
                let target = *anchors
                    .get(&id)
                    .ok_or_else(|| invalid("unknown or recursive YAML alias"))?;
                (Kind::Alias(target), None, 0, false)
            }
            _ => continue,
        };
        if let Some(tag) = tag.as_deref() {
            let (bytes, wrapper) = super::tag_cost(Some(tag));
            budget.tag(bytes)?;
            if wrapper != 0 {
                budget.node()?;
            }
        }
        let index = nodes.len();
        if let Some(parent) = open.last() {
            match &mut nodes[*parent].kind {
                Kind::Sequence(children) | Kind::Mapping(children) => children.push(index),
                _ => return Err(invalid("invalid YAML parent")),
            }
        }
        nodes.push(Node { kind, tag, anchor });
        if collection {
            open.push(index);
        } else if anchor != 0 {
            anchors.insert(anchor, index);
        }
    }
    Ok(nodes)
}

/// Number::from_str resolves one already scanned scalar through upstream's
/// numeric visitor; it never creates a YAML parser or calls libyaml.
fn scalar(text: &str, style: ScalarStyle, tag: Option<&saphyr_parser::Tag>) -> DecodeResult<Value> {
    let core = tag
        .filter(|t| t.is_yaml_core_schema())
        .map(|t| t.suffix.as_str());
    let null = matches!(text, "~" | "null" | "Null" | "NULL");
    let boolean = match text {
        "true" | "True" | "TRUE" => Some(true),
        "false" | "False" | "FALSE" => Some(false),
        _ => None,
    };
    match core {
        Some("null") => {
            return if null {
                Ok(Value::Null)
            } else {
                Err(invalid("invalid YAML null"))
            };
        }
        Some("bool") => {
            return boolean
                .map(Value::Bool)
                .ok_or_else(|| invalid("invalid YAML boolean"));
        }
        Some("int") => {
            let n = text
                .parse::<serde_yaml_ng::Number>()
                .map_err(|_| invalid("invalid YAML integer"))?;
            return if n.is_i64() || n.is_u64() {
                Ok(Value::Number(n))
            } else {
                Err(invalid("invalid YAML integer"))
            };
        }
        Some("float") => {
            return float(text)
                .map(|n| Value::Number(n.into()))
                .ok_or_else(|| invalid("invalid YAML float"));
        }
        _ => {}
    }
    let resolve =
        style == ScalarStyle::Plain && tag.is_none_or(|t| super::tag_cost(Some(t)).1 != 0);
    if resolve {
        if text.is_empty() || null {
            return Ok(Value::Null);
        }
        if let Some(b) = boolean {
            return Ok(Value::Bool(b));
        }
        match text.parse::<serde_yaml_ng::Number>() {
            Ok(n) => return Ok(Value::Number(n)),
            // Number's public FromStr uses the same numeric visitor as the old
            // decoder. Preserve its u128/i128 refusal rather than silently
            // reinterpreting an unsupported integer as a string.
            Err(error) if error.to_string() != "failed to parse YAML number" => return Err(error),
            Err(_) => {}
        }
    }
    Ok(Value::String(text.to_owned()))
}

/// An explicit `!!float`: the grammar of the 1.0 reader's own `parse_f64`
/// (serde_yaml_ng 0.10 `de.rs`), spelling for spelling. A `+` may precede a number or
/// `.inf` only, and no second sign may follow it; `-.inf` and `.nan` are the only
/// spellings of their kind, so `+-.inf`, `+-1.5` and `+.nan` stay refused.
fn float(text: &str) -> Option<f64> {
    let unpositive = if let Some(unpositive) = text.strip_prefix('+') {
        if unpositive.starts_with(['+', '-']) {
            return None;
        }
        unpositive
    } else {
        text
    };
    match (unpositive, text) {
        (".inf" | ".Inf" | ".INF", _) => return Some(f64::INFINITY),
        (_, "-.inf" | "-.Inf" | "-.INF") => return Some(f64::NEG_INFINITY),
        (_, ".nan" | ".NaN" | ".NAN") => return Some(f64::NAN.copysign(1.0)),
        _ => {}
    }
    unpositive.parse::<f64>().ok().filter(|f| f.is_finite())
}

fn construct(
    index: usize,
    nodes: &[Node<'_>],
    budget: &Budget<'_>,
    depth: u64,
) -> DecodeResult<Value> {
    let node = &nodes[index];
    if let Kind::Alias(target) = node.kind {
        // Pay for at least the next node before following a reference. Targets
        // only enter the table when closed, making the arena a backwards DAG.
        if budget.nodes.get() >= budget.limits.nodes {
            return Err(budget.refuse(BudgetRefusal {
                rule: "expanded_nodes",
                limit: budget.limits.nodes,
                observed: budget.nodes.get().saturating_add(1),
            }));
        }
        return construct(target, nodes, budget, depth);
    }
    let wrapped = if let Some(tag) = node.tag.as_deref() {
        let (bytes, wrapper) = super::tag_cost(Some(tag));
        budget.tag(bytes)?;
        if wrapper != 0 {
            budget.node()?;
        }
        wrapper != 0
    } else {
        false
    };
    let value = match &node.kind {
        Kind::Scalar(text, style) => {
            budget.node()?;
            budget.text(text.len())?;
            scalar(text, *style, node.tag.as_deref())?
        }
        Kind::Sequence(children) => {
            budget.open(depth)?;
            let mut values = Vec::new();
            for child in children {
                values.push(construct(*child, nodes, budget, depth + 1)?);
            }
            Value::Sequence(values)
        }
        Kind::Mapping(children) => {
            budget.open(depth)?;
            let mut mapping = Mapping::new();
            for pair in children.chunks(2) {
                let key = construct(pair[0], nodes, budget, depth + 1)?;
                if mapping.contains_key(&key) {
                    return Err(invalid(DuplicateKey(&key)));
                }
                let child = *pair.get(1).ok_or_else(|| invalid("missing YAML value"))?;
                let value = construct(child, nodes, budget, depth + 1)?;
                mapping.insert(key, value);
            }
            Value::Mapping(mapping)
        }
        Kind::Alias(_) => return Err(invalid("invalid YAML alias")),
    };
    if wrapped {
        let tag = node
            .tag
            .as_deref()
            .ok_or_else(|| invalid("missing YAML tag"))?;
        // One resolved tag allocation; Tag::new consumes it without copying.
        let mut resolved = format!("{}{}", tag.handle, tag.suffix);
        // Match the former decoder's tag visitor: it removes one leading `!`
        // except for the lone `!`. Removing in place makes no second copy.
        if resolved.starts_with('!') && resolved.len() > 1 {
            resolved.remove(0);
        }
        let tag = Tag::new(resolved);
        Ok(Value::Tagged(Box::new(TaggedValue { tag, value })))
    } else {
        Ok(value)
    }
}

/// `serde_yaml_ng`'s duplicate-key message, with a long string key cut to
/// [`MAX_DIAGNOSTIC_KEY_CHARS`] characters (escaped, as before) instead of echoed whole.
struct DuplicateKey<'a>(&'a Value);

impl fmt::Display for DuplicateKey<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("duplicate entry ")?;
        match self.0 {
            Value::Null => f.write_str("with null key"),
            Value::Bool(boolean) => write!(f, "with key `{boolean}`"),
            Value::Number(number) => write!(f, "with key {number}"),
            Value::String(string) => {
                let mut chars = string.chars();
                let head: String = chars.by_ref().take(MAX_DIAGNOSTIC_KEY_CHARS).collect();
                let cut = if chars.next().is_some() { "…" } else { "" };
                write!(f, "with key {head:?}{cut}")
            }
            Value::Sequence(_) | Value::Mapping(_) | Value::Tagged(_) => f.write_str("in YAML map"),
        }
    }
}

/// What a decode charged, for the tests that pin the counting rules.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Charged {
    pub(super) nodes: u64,
    pub(super) bytes: u64,
    pub(super) tag_bytes: u64,
}

#[cfg(test)]
pub(super) fn decode_value(text: &str, limits: &YamlLimits) -> Result<Value, Fault> {
    decode_charged(text, limits).0
}

// Only raw-source tests use this entry. Production passes the admitted original length
// separately: LS/PS correction can grow the text and has its own scratch ledger.
#[cfg(test)]
pub(super) fn decode_charged(text: &str, limits: &YamlLimits) -> (Result<Value, Fault>, Charged) {
    decode_source_charged(&Prepared::ready(text), text.len(), limits)
}

/// Builds the value of `text`, which may be the corrected spelling of the source, under the
/// source-byte limit applied to `source_bytes`, the length of the bytes the reader was given.
pub(super) fn decode_corrected_value(
    text: &Prepared<'_>,
    source_bytes: usize,
    limits: &YamlLimits,
) -> Result<Value, Fault> {
    decode_source_charged(text, source_bytes, limits).0
}

fn decode_source_charged(
    prepared: &Prepared<'_>,
    source_bytes: usize,
    limits: &YamlLimits,
) -> (Result<Value, Fault>, Charged) {
    let make_budget = || Budget {
        limits,
        nodes: Cell::new(0),
        bytes: Cell::new(0),
        tag_bytes: Cell::new(0),
        fault: Cell::new(None),
    };
    let staging = make_budget();
    let construction = make_budget();
    let mut constructing = false;
    let result = (|| {
        if source_bytes > limits.source_bytes {
            return Err(staging.refuse(BudgetRefusal {
                rule: "bytes",
                limit: limits.source_bytes as u64,
                observed: source_bytes as u64,
            }));
        }
        if let Some(reason) = prepared.text_fault() {
            return Err(invalid(reason));
        }
        let nodes = arena(prepared, &staging)?;
        constructing = true;
        if nodes.is_empty() {
            construction.node()?;
            Ok(Value::Null)
        } else {
            construct(0, &nodes, &construction, 0)
        }
    })();
    let budget = if constructing {
        &construction
    } else {
        &staging
    };
    let result = result.map_err(|e| match budget.fault.take() {
        Some(r) => Fault::Budget(r),
        None => Fault::Yaml(e),
    });
    (
        result,
        Charged {
            nodes: budget.nodes.get(),
            bytes: budget.bytes.get(),
            tag_bytes: budget.tag_bytes.get(),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits(f: impl FnOnce(&mut YamlLimits)) -> YamlLimits {
        let mut l = YamlLimits::SHARED;
        f(&mut l);
        l
    }

    fn refusal(text: &str, limits: &YamlLimits) -> BudgetRefusal {
        match decode_value(text, limits) {
            Err(Fault::Budget(r)) => r,
            other => panic!("expected a budget refusal for {text:?}, got {other:?}"),
        }
    }

    fn refused(rule: &'static str, limit: u64, observed: u64) -> BudgetRefusal {
        BudgetRefusal {
            rule,
            limit,
            observed,
        }
    }

    /// The documents whose value `serde_yaml_ng` builds are the documents this
    /// builds, node for node: tags, merges, aliases, numbers and the empty stream.
    #[test]
    fn it_builds_exactly_the_value_serde_yaml_ng_builds() {
        for text in [
            "",
            "# only a comment
",
            "a: 1
b: [x, y, {c: true, d: null}]
e: 1.5
f: ~
g: \"q\"\n",
            "- 1\n- two\n- [3, 4]\n- {five: 5}\n",
            "a: &x [1, 2]\nb: *x\nc: {<<: {k: v}, j: w}\n",
            "a: &d {x: 1}\nb: {<<: *d, y: 2}\n",
            "t: !foo bar\nu: !foo [1, 2]\nv: !foo {a: b}\nw: !!str 12\nx: !!int '7'\n",
            "k: |\n  line one\n  line two\nm: >\n  folded\n  text\n",
            "\"héllo wörld\": \"日本語\"\n",
            "[[[[[1]]]]]\n",
            "! a\n",
            "--- a\n",
            "0x1F: 0o17\n.inf: -.inf\n",
        ] {
            let ours = decode_value(text, &YamlLimits::SHARED);
            let theirs: Result<Value, _> = serde_yaml_ng::from_str(text);
            match (ours, theirs) {
                (Ok(a), Ok(b)) => assert_eq!(a, b, "{text:?}"),
                (Err(Fault::Yaml(a)), Err(b)) => {
                    assert_eq!(a.to_string(), b.to_string(), "{text:?}")
                }
                (a, b) => panic!("{text:?}: {a:?} vs {b:?}"),
            }
        }
    }

    #[test]
    fn a_second_document_and_a_bad_document_are_still_the_librarys_errors() {
        let err = match decode_value("a: 1\n---\nb: 2\n", &YamlLimits::SHARED) {
            Err(Fault::Yaml(e)) => e.to_string(),
            other => panic!("{other:?}"),
        };
        assert!(err.contains("more than one document"), "{err}");
        let err = match decode_value("a: 1\na: 2\n", &YamlLimits::SHARED) {
            Err(Fault::Yaml(e)) => e.to_string(),
            other => panic!("{other:?}"),
        };
        assert!(err.contains("duplicate entry with key \"a\""), "{err}");
    }

    #[test]
    fn a_long_duplicate_key_is_quoted_cut_and_escaped() {
        let long = "k".repeat(100_000);
        let err = match decode_value(
            &format!("? {long}\n: 1\n? {long}\n: 2\n"),
            &YamlLimits::SHARED,
        ) {
            Err(Fault::Yaml(e)) => e.to_string(),
            other => panic!("{other:?}"),
        };
        assert!(err.len() < 200, "{} bytes", err.len());
        assert!(err.contains('…'), "{err}");
    }

    #[test]
    fn nodes_count_scalars_collections_keys_and_each_alias_expansion() {
        let counted = |text: &str| decode_charged(text, &YamlLimits::SHARED).1.nodes;
        assert_eq!(counted("a"), 1);
        assert_eq!(counted("[1, 2, 3]"), 4);
        // The mapping, its key and its value.
        assert_eq!(counted("{a: 1}"), 3);
        // The mapping 1, key a 1, the sequence and its two items 3, key b 1, and the
        // alias's whole expansion 3.
        assert_eq!(counted("a: &x [1, 2]\nb: *x\n"), 9);
        // An empty stream is one null node, as the library builds it.
        assert_eq!(counted(""), 1);
    }

    #[test]
    fn the_node_budget_passes_at_its_limit_and_refuses_one_over() {
        let doc = "a: &x [1, 2]\nb: *x\n";
        assert!(decode_value(doc, &limits(|l| l.nodes = 9)).is_ok());
        // The first over-limit charge is the ninth node: nothing past it is built.
        assert_eq!(
            refusal(doc, &limits(|l| l.nodes = 8)),
            refused("expanded_nodes", 8, 9)
        );
    }

    #[test]
    fn an_aliased_collection_is_charged_at_every_expansion() {
        let doc = format!("a: &x [1, 2, 3, 4]\nl:\n{}", "  - *x\n".repeat(10));
        // 1 map + key a + seq(5) + key l + seq 1 + 10 expansions of 5 nodes.
        let all = 1 + 1 + 5 + 1 + 1 + 10 * 5;
        assert_eq!(decode_charged(&doc, &YamlLimits::SHARED).1.nodes, all);
        assert_eq!(
            refusal(&doc, &limits(|l| l.nodes = all - 1)),
            refused("expanded_nodes", all - 1, all)
        );
    }

    #[test]
    fn scalar_bytes_are_utf8_bytes_of_keys_values_and_alias_expansions() {
        let counted = |text: &str| decode_charged(text, &YamlLimits::SHARED).1.bytes;
        assert_eq!(counted("héllo"), 6);
        assert_eq!(counted("{k: v}"), 2);
        // a, abcd, b and abcd again for the alias.
        assert_eq!(counted("a: &x abcd\nb: *x\n"), 10);
        let doc = "a: &x abcd\nb: *x\n";
        assert!(decode_value(doc, &limits(|l| l.scalar_bytes = 10)).is_ok());
        assert_eq!(
            refusal(doc, &limits(|l| l.scalar_bytes = 9)),
            refused("expanded_bytes", 9, 10)
        );
        // Bytes, not characters: five characters of three bytes each.
        assert_eq!(
            refusal("日本語日本", &limits(|l| l.scalar_bytes = 14)),
            refused("expanded_bytes", 14, 15)
        );
    }

    #[test]
    fn a_tag_is_charged_as_text_and_its_wrapper_as_a_node() {
        let (value, charged) = decode_charged("!foo bar", &YamlLimits::SHARED);
        assert!(matches!(value, Ok(Value::Tagged(_))));
        // `!foo` is four bytes. The wrapper and the scalar it holds are two nodes.
        assert_eq!(
            charged,
            Charged {
                nodes: 2,
                bytes: 3,
                tag_bytes: 4
            }
        );
        assert!(decode_value("!foo bar", &limits(|l| l.tag_bytes = 4)).is_ok());
        assert_eq!(
            refusal("!foo bar", &limits(|l| l.tag_bytes = 3)),
            refused("expanded_tag_bytes", 3, 4)
        );
        // Every alias expansion pays for its tags again.
        let doc = "a: &x !foo bar\nb: *x\nc: *x\n";
        assert_eq!(decode_charged(doc, &YamlLimits::SHARED).1.tag_bytes, 12);
        assert_eq!(
            refusal(doc, &limits(|l| l.tag_bytes = 11)),
            refused("expanded_tag_bytes", 11, 12)
        );
    }

    #[test]
    fn a_reader_that_allows_no_tag_refuses_the_first_one() {
        for doc in ["!foo bar", "a: !foo [1]\n", "a: !x {b: c}\n"] {
            assert_eq!(
                refusal(doc, &YamlLimits::STRICT),
                refused("tag", 0, 1),
                "{doc:?}"
            );
        }
    }

    #[test]
    fn depth_counts_collections_open_at_once_including_through_aliases() {
        assert!(decode_value("[[[1]]]", &limits(|l| l.depth = 3)).is_ok());
        assert_eq!(
            refusal("[[[1]]]", &limits(|l| l.depth = 2)),
            refused("depth", 2, 3)
        );
        // A lone scalar has depth 0, so a limit of 0 admits it and no collection.
        assert!(decode_value("x", &limits(|l| l.depth = 0)).is_ok());
        assert_eq!(
            refusal("[x]", &limits(|l| l.depth = 0)),
            refused("depth", 0, 1)
        );
        // The mapping, `b`'s sequence, then the expansion of `[[1]]` under it.
        let doc = "a: &x [[1]]\nb: [*x]\n";
        assert!(decode_value(doc, &limits(|l| l.depth = 4)).is_ok());
        assert_eq!(
            refusal(doc, &limits(|l| l.depth = 3)),
            refused("depth", 3, 4)
        );
    }

    #[test]
    fn the_strict_depth_is_64_and_the_shared_depth_is_128() {
        let nest = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
        assert!(decode_value(&nest(64), &YamlLimits::STRICT).is_ok());
        assert_eq!(
            refusal(&nest(65), &YamlLimits::STRICT),
            refused("depth", 64, 65)
        );
        assert!(decode_value(&nest(128), &YamlLimits::SHARED).is_ok());
    }

    /// What the library has loaded of a document that then fails to parse is
    /// still visited, so it is still charged, and the refusal comes first.
    #[test]
    fn a_refused_prefix_is_charged_before_the_parse_error_is_reported() {
        // Block style: a flow collection is scanned to its end before its first event.
        let bad = "- 1\n- 2\n- 3\n- 4\n- 5\n- @\n";
        assert!(matches!(
            decode_value(bad, &YamlLimits::SHARED),
            Err(Fault::Yaml(_))
        ));
        assert_eq!(
            refusal(bad, &limits(|l| l.nodes = 3)),
            refused("expanded_nodes", 3, 4)
        );
    }

    #[test]
    fn numeric_and_typed_scalars_pay_before_type_resolution() {
        for text in ["12345", "!!int '12345'", "!!str 12345"] {
            assert_eq!(
                refusal(text, &limits(|l| l.scalar_bytes = 4)),
                refused("expanded_bytes", 4, 5),
                "{text}"
            );
        }
    }

    #[test]
    fn overflow_is_refused_even_when_the_limit_is_u64_max() {
        let l = YamlLimits::SHARED;
        let budget = Budget {
            limits: &l,
            nodes: Cell::new(u64::MAX),
            bytes: Cell::new(0),
            tag_bytes: Cell::new(0),
            fault: Cell::new(None),
        };
        assert!(
            budget
                .charge(&budget.nodes, 1, "expanded_nodes", u64::MAX)
                .is_err()
        );
    }

    #[test]
    fn scalar_resolution_matches_baseline_at_numeric_and_style_boundaries() {
        for text in [
            "0",
            "+0",
            "-0",
            "01",
            "-01",
            "+01",
            "0b101",
            "-0b101",
            "0o17",
            "-0o17",
            "+0x1f",
            "-0x1f",
            "18446744073709551615",
            "18446744073709551616",
            "-9223372036854775809",
            "1e999",
            "1e3",
            "!!float 01",
            "!!int 1.0",
            "!!bool 'TRUE'",
            "!!str true",
            "! 12",
            "!local 12",
            "!<!!local> 12",
            "!<!!> [1]",
            "!<!> {a: b}",
            "!<tag:example.com,2026:x> 12",
            "!!null ''",
            "!!null '~'",
            "!!float '.NaN'",
            "!!int '0x1f'",
            "!!float '0x1f'",
            "'true'",
            "\"12\"",
        ] {
            let ours = decode_value(text, &YamlLimits::SHARED);
            let theirs = serde_yaml_ng::from_str::<Value>(text);
            match (ours, theirs) {
                (Ok(a), Ok(b)) => assert_eq!(a, b, "{text:?}"),
                (Err(_), Err(_)) => {}
                (a, b) => panic!("{text:?}: {a:?} vs {b:?}"),
            }
        }
    }

    #[test]
    fn counters_never_wrap() {
        let l = YamlLimits::SHARED;
        let budget = Budget {
            limits: &l,
            nodes: Cell::new(u64::MAX - 1),
            bytes: Cell::new(0),
            tag_bytes: Cell::new(0),
            fault: Cell::new(None),
        };
        let err = budget
            .charge(&budget.nodes, 5, "expanded_nodes", u64::MAX - 1)
            .unwrap_err();
        assert_eq!(err.observed, u64::MAX);
        // A refused charge does not move the counter.
        assert_eq!(budget.nodes.get(), u64::MAX - 1);
        let err = budget
            .charge(&budget.bytes, u64::MAX, "expanded_bytes", 10)
            .unwrap_err();
        assert_eq!(err.observed, u64::MAX);
    }
}
