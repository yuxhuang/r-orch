//! Budget checks run before deserialization on the same retained bytes.
use serde::de::DeserializeOwned;
use std::{collections::HashMap, fmt, io::Read, path::Path};

/// Source document ceilings from the spec's Import bounds table.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) bytes: usize,
    pub(crate) depth: u64,
    pub(crate) nodes: u64,
    pub(crate) aliases: u64,
    pub(crate) expanded_bytes: u64,
}
impl Limits {
    pub(crate) const YAML: Self = Self {
        bytes: 1_048_576,
        depth: 64,
        nodes: 200_000,
        aliases: 64,
        expanded_bytes: 4_194_304,
    };
    pub(crate) const JSON: Self = Self {
        bytes: 16_777_216,
        depth: 64,
        nodes: 1_000_000,
        aliases: 0,
        expanded_bytes: 0,
    };
    pub(crate) const EVENT: Self = Self {
        bytes: 65_536,
        ..Self::JSON
    };
}

/// A path-free refusal; the caller supplies the escaped source-relative path.
#[derive(Debug)]
pub(crate) struct Refusal {
    pub(crate) rule: &'static str,
    pub(crate) limit: u64,
    pub(crate) observed: u64,
    pub(crate) detail: String,
}
impl Refusal {
    fn budget(rule: &'static str, limit: u64, observed: u64) -> Self {
        let compatibility = if matches!(rule, "depth" | "expanded_bytes" | "tag") {
            "; this import rule is stricter than the 1.0 reader"
        } else {
            ""
        };
        Self {
            rule,
            limit,
            observed,
            detail: format!("{rule}: limit {limit}, observed at least {observed}{compatibility}"),
        }
    }
    pub(super) fn invalid(rule: &'static str, error: impl fmt::Display) -> Self {
        Self {
            rule,
            limit: 0,
            observed: 0,
            detail: error.to_string(),
        }
    }
}
impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.detail)
    }
}
impl std::error::Error for Refusal {}
type Result<T> = std::result::Result<T, Refusal>;

fn within(rule: &'static str, value: u64, limit: u64) -> Result<u64> {
    if value > limit {
        Err(Refusal::budget(rule, limit, value))
    } else {
        Ok(value)
    }
}
fn add(rule: &'static str, a: u64, b: u64, limit: u64) -> Result<u64> {
    let sum = a
        .checked_add(b)
        .ok_or_else(|| Refusal::budget(rule, limit, u64::MAX))?;
    within(rule, sum, limit)
}

/// Reads at most the ceiling plus one byte. Does not open or modify a path.
pub(crate) fn read_bounded(reader: impl Read, limit: usize) -> Result<Vec<u8>> {
    let cap = (limit as u64)
        .checked_add(1)
        .ok_or_else(|| Refusal::invalid("bytes", "invalid byte ceiling"))?;
    let mut bytes = Vec::new();
    reader
        .take(cap)
        .read_to_end(&mut bytes)
        .map_err(|e| Refusal::invalid("io", e))?;
    within("bytes", bytes.len() as u64, limit as u64)?;
    Ok(bytes)
}

#[derive(Clone, Copy, Default)]
struct Count {
    nodes: u64,
    bytes: u64,
    height: u64,
}
fn place(
    node: Count,
    frames: &mut [(usize, Count)],
    total: &mut Count,
    limits: Limits,
) -> Result<()> {
    let target = frames.last_mut().map_or(total, |(_, count)| count);
    target.nodes = add("expanded_nodes", target.nodes, node.nodes, limits.nodes)?;
    target.bytes = add(
        "expanded_bytes",
        target.bytes,
        node.bytes,
        limits.expanded_bytes,
    )?;
    target.height = target.height.max(node.height);
    Ok(())
}

/// Iterative event fold. Anchors memoize counts and heights, never expanded trees.
/// Uses the same maintained event parser as the guarded 1.0 reader.
///
/// The fold reads the text the constructor builds from, not the bytes as they arrived: the
/// leading byte-order mark prepared with its first-line column and each raw NEL read as LF, so a line
/// break the reader ends a comment at is one here too. The byte limit and the caller's hash
/// stay on the original bytes. A raw LS or PS is refused by name, whole: libyaml keeps it as data
/// where the safe parser's events do not agree about it, and the reader would otherwise correct
/// some of them into a value the 1.0 writer's file does not read back as.
pub(crate) fn check_yaml(bytes: &[u8], limits: Limits) -> Result<()> {
    use orch_core::definition_yaml::{
        LINE_BREAK_RULE, SeparatorLedger, has_line_separator, walk_text,
    };
    use saphyr_parser::{Event, Parser};
    within("bytes", bytes.len() as u64, limits.bytes as u64)?;
    let source = std::str::from_utf8(bytes).map_err(|e| Refusal::invalid("parse", e))?;
    if has_line_separator(source) {
        // Neither the separator's place nor the text around it is reported.
        return Err(Refusal::budget(LINE_BREAK_RULE, 0, 1));
    }
    let mut ledger = SeparatorLedger::for_source(bytes.len());
    let prepared = walk_text(bytes.len(), source, &mut ledger)
        .map_err(|refusal| Refusal::budget(refusal.rule, refusal.limit, refusal.observed))?;
    if let Some(reason) = prepared.text_fault() {
        return Err(Refusal::invalid("parse", reason));
    }
    let text = prepared.canonical();
    let mut anchors = HashMap::new();
    let mut frames: Vec<(usize, Count)> = Vec::new();
    let mut total = Count::default();
    let mut aliases = 0;
    let mut documents = 0;
    for event in Parser::new_from_str(text) {
        let (event, _) = event.map_err(|e| {
            // saphyr's scanner can look ahead before emitting the first event.
            // Its u8 flow-level counter refuses the 256th open collection.
            if e.info() == "recursion limit exceeded" {
                Refusal::budget("depth", limits.depth, 256)
            } else {
                Refusal::invalid("parse", e)
            }
        })?;
        match event {
            Event::DocumentStart(_) => {
                documents = add("documents", documents, 1, 1)?;
            }
            Event::Scalar(value, _, anchor, tag) => {
                if tag.is_some() {
                    return Err(Refusal::budget("tag", 0, 1));
                }
                let node = Count {
                    nodes: 1,
                    bytes: value.len() as u64,
                    height: 0,
                };
                if anchor != 0 {
                    anchors.insert(anchor, node);
                }
                place(node, &mut frames, &mut total, limits)?;
            }
            Event::SequenceStart(anchor, tag) | Event::MappingStart(anchor, tag) => {
                if tag.is_some() {
                    return Err(Refusal::budget("tag", 0, 1));
                }
                within("depth", frames.len() as u64 + 1, limits.depth)?;
                within("expanded_nodes", 1, limits.nodes)?;
                frames.push((
                    anchor,
                    Count {
                        nodes: 1,
                        ..Count::default()
                    },
                ));
            }
            Event::SequenceEnd | Event::MappingEnd => {
                let (anchor, mut node) = frames
                    .pop()
                    .ok_or_else(|| Refusal::invalid("parse", "unbalanced collection"))?;
                node.height = add("depth", node.height, 1, limits.depth)?;
                if anchor != 0 {
                    anchors.insert(anchor, node);
                }
                place(node, &mut frames, &mut total, limits)?;
            }
            Event::Alias(anchor) => {
                aliases = add("aliases", aliases, 1, limits.aliases)?;
                let node: Count = *anchors
                    .get(&anchor)
                    .ok_or_else(|| Refusal::budget("alias_cycle", 0, 1))?;
                add("depth", frames.len() as u64, node.height, limits.depth)?;
                place(node, &mut frames, &mut total, limits)?;
            }
            _ => {}
        }
    }
    if documents == 0 {
        // Zero documents is not proof that the stream scans: this parser emits only
        // stream events for a stream whose sole content is a tab at the start of a
        // line, and 1.0's scanner refuses it (C-V5). Only a stream that 1.0 also
        // scans is a stream of no document. `IgnoredAny` builds no tree and follows
        // no alias, so this scan costs one linear pass whatever the stream holds.
        serde_yaml_ng::from_str::<serde::de::IgnoredAny>(source)
            .map_err(|e| Refusal::invalid("parse", e))?;
    }
    if documents != 1 {
        return Err(Refusal {
            rule: "documents",
            limit: 1,
            observed: documents,
            detail: format!("expected one document, found {documents}"),
        });
    }
    Ok(())
}

/// Budget the bytes first, then use 1.0's real reader to preserve merge semantics.
#[cfg(test)]
pub(crate) async fn parse_yaml<T: DeserializeOwned>(
    reader: impl Read,
    limits: Limits,
) -> Result<T> {
    let bytes = read_bounded(reader, limits.bytes)?;
    decode_yaml(&bytes, limits).await
}

/// The same check and decode on bytes the caller already holds, so a caller that
/// acquires a file off the async executor can still decode the bytes it measured.
pub(crate) async fn decode_yaml<T: DeserializeOwned>(bytes: &[u8], limits: Limits) -> Result<T> {
    check_yaml(bytes, limits)?;
    let value = build_yaml(bytes, limits).await?;
    serde_yaml_ng::from_value(value).map_err(|e| Refusal::invalid("type", e))
}

/// The reader's value of `bytes` under the ceilings the check enforced, and no tag whatever the
/// shared defaults allow. Both read the same canonical text; this one's refusals are its own, so
/// the check is not the only place the importer's policy is enforced.
async fn build_yaml(bytes: &[u8], limits: Limits) -> Result<serde_yaml_ng::Value> {
    orch_core::definition_yaml::parse_yaml_bytes_with(
        Path::new("<source>"),
        bytes,
        &construction_limits(limits),
    )
    .await
    .map_err(|e| match &e {
        orch_core::error::Error::Serde { source, .. } => source
            .downcast_ref::<orch_core::definition_yaml::BudgetRefusal>()
            .map_or_else(
                || Refusal::invalid("parse", &e),
                |r| Refusal::budget(r.rule, r.limit, r.observed),
            ),
        _ => Refusal::invalid("parse", &e),
    })
}

/// The ceilings the YAML reader builds under for an import's `limits`: the importer's own, with
/// every tag refused, so what the check admits is what is constructed and no more.
fn construction_limits(limits: Limits) -> orch_core::definition_yaml::YamlLimits {
    orch_core::definition_yaml::YamlLimits {
        source_bytes: limits.bytes,
        nodes: limits.nodes,
        scalar_bytes: limits.expanded_bytes,
        tag_bytes: 0,
        depth: limits.depth,
        aliases: usize::try_from(limits.aliases).unwrap_or(usize::MAX),
    }
}

// serde_json exposes a recursive visitor but no iterative parse-event API.
// The binding import contract forbids input-controlled recursion. This small
// structural pass uses the compatibility exemption of AGENTS.md rule 4:
// serde_json still validates each scalar, including escapes and number syntax.
#[derive(Clone, Copy)]
enum Frame {
    ArrayValue(bool),
    ArrayEnd,
    ObjectKey(bool),
    ObjectColon,
    ObjectValue,
    ObjectEnd,
}

// Keep the structural budget below the recursive typed decoder's ceiling.
// Raising a caller's limit must not expose input-controlled stack growth.
const JSON_DEPTH_CLAMP: u64 = 64;

/// Iterative structural events; serde_json validates scalar tokens. Member
/// names do not count as nodes. No tree or recursive visitor is constructed.
pub(crate) fn check_json(bytes: &[u8], limits: Limits) -> Result<()> {
    use serde::de::IgnoredAny;
    within("bytes", bytes.len() as u64, limits.bytes as u64)?;
    let invalid = || Refusal::invalid("parse", "invalid JSON structure");
    let mut stack = Vec::new();
    let mut root = false;
    let mut nodes = 0;
    let mut pos = 0;
    while pos < bytes.len() {
        let byte = bytes[pos];
        if matches!(byte, b' ' | b'\n' | b'\r' | b'\t') {
            pos += 1;
            continue;
        }
        if matches!(byte, b']' | b'}') {
            let valid = matches!(
                (byte, stack.last()),
                (b']', Some(Frame::ArrayValue(true) | Frame::ArrayEnd))
                    | (b'}', Some(Frame::ObjectKey(true) | Frame::ObjectEnd))
            );
            if !valid {
                return Err(invalid());
            }
            stack.pop();
            pos += 1;
            continue;
        }
        if byte == b',' {
            match stack.last_mut() {
                Some(state @ Frame::ArrayEnd) => *state = Frame::ArrayValue(false),
                Some(state @ Frame::ObjectEnd) => *state = Frame::ObjectKey(false),
                _ => return Err(invalid()),
            }
            pos += 1;
            continue;
        }
        if byte == b':' {
            match stack.last_mut() {
                Some(state @ Frame::ObjectColon) => *state = Frame::ObjectValue,
                _ => return Err(invalid()),
            }
            pos += 1;
            continue;
        }
        let is_key = matches!(stack.last(), Some(Frame::ObjectKey(_)));
        if is_key && byte != b'"' {
            return Err(invalid());
        }
        match stack.last_mut() {
            Some(state @ Frame::ObjectKey(_)) => *state = Frame::ObjectColon,
            Some(state @ Frame::ObjectValue) => *state = Frame::ObjectEnd,
            Some(state @ Frame::ArrayValue(_)) => *state = Frame::ArrayEnd,
            None if !root => root = true,
            _ => return Err(invalid()),
        }
        if !is_key {
            nodes = add("nodes", nodes, 1, limits.nodes)?;
        }
        if matches!(byte, b'[' | b'{') {
            within(
                "depth",
                stack.len() as u64 + 1,
                limits.depth.min(JSON_DEPTH_CLAMP),
            )?;
            stack.push(if byte == b'[' {
                Frame::ArrayValue(true)
            } else {
                Frame::ObjectKey(true)
            });
            pos += 1;
            continue;
        }
        let start = pos;
        if byte == b'"' {
            pos += 1;
            let mut closed = false;
            while pos < bytes.len() {
                match bytes[pos] {
                    b'"' => {
                        pos += 1;
                        closed = true;
                        break;
                    }
                    b'\\' => pos = pos.saturating_add(2),
                    _ => pos += 1,
                }
            }
            if !closed {
                return Err(invalid());
            }
        } else {
            while pos < bytes.len()
                && !matches!(
                    bytes[pos],
                    b' ' | b'\n' | b'\r' | b'\t' | b',' | b']' | b'}' | b':' | b'[' | b'{'
                )
            {
                pos += 1;
            }
        }
        if pos == start {
            return Err(invalid());
        }
        if byte == b'"' {
            // IgnoredAny intentionally accepts unpaired surrogate escapes and
            // invalid UTF-8. The real string reader must validate source text.
            serde_json::from_slice::<String>(&bytes[start..pos])
                .map_err(|e| Refusal::invalid("parse", e))?;
        } else {
            serde_json::from_slice::<IgnoredAny>(&bytes[start..pos])
                .map_err(|e| Refusal::invalid("parse", e))?;
        }
    }
    if !root || !stack.is_empty() {
        return Err(invalid());
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn parse_json<T: DeserializeOwned>(reader: impl Read, limits: Limits) -> Result<T> {
    let bytes = read_bounded(reader, limits.bytes)?;
    decode_json(&bytes, limits)
}

/// The same check and decode on bytes the caller already holds.
pub(crate) fn decode_json<T: DeserializeOwned>(bytes: &[u8], limits: Limits) -> Result<T> {
    check_json(bytes, limits)?;
    T::deserialize(&mut serde_json::Deserializer::from_slice(bytes))
        .map_err(|e| Refusal::invalid("type", e))
}

#[cfg(test)]
#[path = "tests/arithmetic.rs"]
mod arithmetic_tests;

/// The importer reads the representation its limits are checked on (T21 #620 repair).
#[cfg(test)]
mod reader_tests {
    use super::*;
    use serde_yaml_ng::Value;

    const NEL: char = '\u{85}';
    const LS: char = '\u{2028}';
    const PS: char = '\u{2029}';

    async fn decode(text: &str, limits: Limits) -> std::result::Result<Value, Refusal> {
        decode_yaml::<Value>(text.as_bytes(), limits).await
    }

    fn rule(result: std::result::Result<impl fmt::Debug, Refusal>) -> (&'static str, u64, u64) {
        let refusal = result.unwrap_err();
        (refusal.rule, refusal.limit, refusal.observed)
    }

    #[tokio::test]
    async fn the_import_check_and_constructor_share_directive_and_marker_repairs() {
        for text in [
            "%YAML 1.2#c\n---\na: 1\n",
            "# before\u{85}%YAML 1.1#c\u{85}---\u{85}a: 1\n",
            "\u{feff}--- a",
            "\u{feff}--- a: 1",
        ] {
            let expected: Value = serde_yaml_ng::from_str(text).unwrap();
            let limits = Limits {
                bytes: text.len(),
                ..Limits::YAML
            };
            check_yaml(text.as_bytes(), limits).unwrap();
            assert_eq!(decode(text, limits).await.unwrap(), expected, "{text:?}");
            assert_eq!(
                rule(
                    decode(
                        text,
                        Limits {
                            bytes: text.len() - 1,
                            ..limits
                        }
                    )
                    .await
                ),
                ("bytes", text.len() as u64 - 1, text.len() as u64),
            );
        }
        for text in [
            "\u{feff}---\na: 1\n",
            "\u{feff}%YAML 1.2\n---\na: 1\n",
            "...\n",
        ] {
            assert!(serde_yaml_ng::from_str::<Value>(text).is_err());
            assert!(decode(text, Limits::YAML).await.is_err(), "{text:?}");
        }
    }

    #[tokio::test]
    async fn the_import_check_and_constructor_keep_the_first_line_mark_refusal() {
        for end in ["\n", "\r\n", "\r", "\u{85}"] {
            let text = format!("\u{feff}a: 1{end}b: 2\n");
            assert!(serde_yaml_ng::from_str::<Value>(&text).is_err());
            assert!(
                check_yaml(text.as_bytes(), Limits::YAML).is_err(),
                "{text:?}"
            );
            assert!(
                build_yaml(text.as_bytes(), Limits::YAML).await.is_err(),
                "{text:?}"
            );
            assert!(decode(&text, Limits::YAML).await.is_err(), "{text:?}");
            let control = text.replacen('\u{feff}', "\u{feff}\n", 1);
            let expected = serde_yaml_ng::from_str::<Value>(&control).unwrap();
            let limits = Limits {
                bytes: control.len(),
                ..Limits::YAML
            };
            assert_eq!(decode(&control, limits).await.unwrap(), expected);
            assert_eq!(
                rule(
                    decode(
                        &control,
                        Limits {
                            bytes: control.len() - 1,
                            ..limits
                        }
                    )
                    .await
                ),
                ("bytes", control.len() as u64 - 1, control.len() as u64),
            );
        }
    }

    #[tokio::test]
    async fn a_nel_after_a_comment_cannot_hide_a_tag_from_the_check() {
        // libyaml and the reader end the comment at the NEL; so must the check.
        let text = format!("a: 1 #{NEL}b: !t x\n");
        assert_eq!(
            rule(check_yaml(text.as_bytes(), Limits::YAML)),
            ("tag", 0, 1)
        );
        assert_eq!(rule(decode(&text, Limits::YAML).await), ("tag", 0, 1));
        // The same text with an LF is the control: both refuse it.
        let lf = text.replace(NEL, "\n");
        assert_eq!(rule(decode(&lf, Limits::YAML).await), ("tag", 0, 1));
    }

    #[tokio::test]
    async fn a_nel_after_a_comment_cannot_hide_depth_from_the_check() {
        let nest =
            |levels: usize| format!("# c{NEL}{}1{}\n", "[".repeat(levels), "]".repeat(levels));
        decode(&nest(64), Limits::YAML).await.unwrap();
        assert_eq!(rule(decode(&nest(65), Limits::YAML).await).0, "depth");
        let lf = nest(65).replace(NEL, "\n");
        assert_eq!(rule(decode(&lf, Limits::YAML).await).0, "depth");
    }

    #[tokio::test]
    async fn the_constructor_reads_with_the_limits_the_check_enforced() {
        // The constructor's ceilings are the importer's, none looser: every field maps over, and no
        // tag is admitted whatever the check did.
        let yaml = construction_limits(Limits::YAML);
        assert_eq!(yaml, orch_core::definition_yaml::YamlLimits::STRICT);
        let tight = Limits {
            bytes: 7,
            depth: 3,
            nodes: 5,
            aliases: 2,
            expanded_bytes: 11,
        };
        let limits = construction_limits(tight);
        assert_eq!(
            (
                limits.source_bytes,
                limits.depth,
                limits.nodes,
                limits.aliases
            ),
            (7, 3, 5, 2)
        );
        assert_eq!((limits.scalar_bytes, limits.tag_bytes), (11, 0));
    }

    #[tokio::test]
    async fn the_constructor_enforces_the_importer_policy_without_the_check() {
        // `build_yaml` alone, on text the check would refuse first: the reader itself refuses
        // a tag and a collection past the importer's depth, which the shared defaults allow.
        let tagged = "a: !t x\n";
        assert_eq!(
            build_yaml(tagged.as_bytes(), Limits::YAML)
                .await
                .unwrap_err()
                .rule,
            "tag"
        );
        let deep = format!("{}1{}\n", "[".repeat(65), "]".repeat(65));
        assert_eq!(
            build_yaml(deep.as_bytes(), Limits::YAML)
                .await
                .unwrap_err()
                .rule,
            "depth"
        );
        let nel_deep = format!("# c{NEL}{deep}");
        assert_eq!(
            build_yaml(nel_deep.as_bytes(), Limits::YAML)
                .await
                .unwrap_err()
                .rule,
            "depth"
        );
        // The shared defaults would have built all three.
        for text in [tagged.to_owned(), deep, nel_deep] {
            orch_core::definition_yaml::parse_yaml_bytes(Path::new("<source>"), text.as_bytes())
                .await
                .unwrap();
        }
    }

    #[tokio::test]
    async fn a_raw_ls_or_ps_is_refused_by_name_without_quoting_it() {
        for separator in [LS, PS] {
            for text in [
                format!("k: 'a{separator}b'\n"),
                format!("k: |\n  a{separator}b\n"),
                format!("k: 1 # {separator}\n"),
                format!("{separator}k: 1\n"),
            ] {
                let refusal = decode(&text, Limits::YAML).await.unwrap_err();
                assert_eq!(
                    (refusal.rule, refusal.limit, refusal.observed),
                    ("line_break", 0, 1),
                    "{text:?}"
                );
                assert_eq!(
                    refusal.to_string(),
                    "line_break: limit 0, observed at least 1",
                    "{text:?}"
                );
            }
        }
        let two = format!("k: 'a{LS}{PS}'\n");
        assert_eq!(
            rule(check_yaml(two.as_bytes(), Limits::YAML)),
            ("line_break", 0, 1)
        );
    }

    #[tokio::test]
    async fn a_nel_is_read_as_libyaml_reads_it() {
        let text = format!("a: x{NEL}b: y{NEL}");
        let value = decode(&text, Limits::YAML).await.unwrap();
        assert_eq!(value, serde_yaml_ng::from_str::<Value>(&text).unwrap());
        assert_eq!(value["b"], Value::from("y"));
    }

    #[tokio::test]
    async fn the_byte_limit_is_the_length_read_not_the_length_of_what_is_built() {
        // Each NEL is two bytes and one canonical byte: the limit is inclusive on the two.
        let text = format!("a: x{NEL}b: y{NEL}");
        let len = text.len();
        let at = Limits {
            bytes: len,
            ..Limits::YAML
        };
        decode(&text, at).await.unwrap();
        let under = Limits {
            bytes: len - 1,
            ..Limits::YAML
        };
        assert_eq!(
            rule(decode(&text, under).await),
            ("bytes", len as u64 - 1, len as u64)
        );
    }

    #[tokio::test]
    async fn nodes_and_expanded_bytes_are_inclusive_on_the_text_that_is_built() {
        let sequence = |scalars: usize| format!("[{}]\n", vec!["a"; scalars].join(","));
        // The collection and its scalars: 200,000 nodes in all.
        decode(&sequence(199_999), Limits::YAML).await.unwrap();
        assert_eq!(
            rule(decode(&sequence(200_000), Limits::YAML).await).0,
            "expanded_nodes"
        );

        // One scalar and seven aliases of it, and one more scalar: exactly 4 MiB of scalar text.
        let body = "b".repeat(524_287);
        let aliased = |tail: usize| {
            format!(
                "[&x {body}{}, \"{}\"]\n",
                ", *x".repeat(7),
                "t".repeat(tail)
            )
        };
        decode(&aliased(8), Limits::YAML).await.unwrap();
        assert_eq!(
            rule(decode(&aliased(9), Limits::YAML).await).0,
            "expanded_bytes"
        );
    }

    #[tokio::test]
    async fn a_leading_byte_order_mark_is_not_part_of_the_first_scalar() {
        // The mark counts toward the byte limit but not toward the scalar bytes it precedes.
        let text = "\u{feff}k: abcd\n";
        let exact = Limits {
            expanded_bytes: 5,
            ..Limits::YAML
        };
        decode(text, exact).await.unwrap();
        let over = Limits {
            expanded_bytes: 4,
            ..Limits::YAML
        };
        assert_eq!(rule(decode(text, over).await).0, "expanded_bytes");
        assert_eq!(
            rule(decode("\u{feff}\u{feff}k: 1\n", Limits::YAML).await).0,
            "parse"
        );
    }
}
