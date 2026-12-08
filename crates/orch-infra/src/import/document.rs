//! Budget checks run before deserialization on the same retained bytes.
use super::shape::Shapes;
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
        let compatibility = if matches!(
            rule,
            "depth"
                | "expanded_bytes"
                | "tag"
                | "anchor_repeat"
                | "anchor_alignment"
                | "anchor_name"
                | "directive"
                | "expanded_tag_bytes"
                | "line_break"
                | "block_scalar_blank"
                | "block_scalar_root"
                | "block_scalar_eof"
                | "implicit_key"
        ) {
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

/// Reads at most the ceiling plus one byte. The oversize probe never grows the
/// retained buffer. Reservations request at most the existing content ceiling;
/// allocator rounding and old/new realloc overlap are separate budget terms.
pub(crate) fn read_bounded(mut reader: impl Read, limit: usize) -> Result<Vec<u8>> {
    let observed = (limit as u64)
        .checked_add(1)
        .ok_or_else(|| Refusal::invalid("bytes", "invalid byte ceiling"))?;
    let mut bytes = Vec::new();
    let mut used = 0;
    loop {
        if used == limit {
            let mut probe = [0u8; 1];
            match reader.read(&mut probe) {
                Ok(0) => return Ok(bytes),
                Ok(_) => return Err(Refusal::budget("bytes", limit as u64, observed)),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(Refusal::invalid("io", e)),
            }
        }
        if used == bytes.len() {
            let next = used.saturating_mul(2).max(8192).min(limit);
            bytes
                .try_reserve_exact(next - used)
                .map_err(|_| Refusal::invalid("allocation", "source buffer allocation refused"))?;
            // Initialize the reserved region once per growth, even on short reads.
            bytes.resize(bytes.capacity().min(limit), 0);
        }
        // Read::read only sees initialized memory. No uninitialized spare
        // capacity or additional allocation is exposed to the source reader.
        let result = reader.read(&mut bytes[used..]);
        match result {
            Ok(0) => {
                bytes.truncate(used);
                return Ok(bytes);
            }
            Ok(n) => used += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Refusal::invalid("io", e)),
        }
    }
}

/// The capacity a `Vec` reaches when it is pushed to `len` items: the allocator-visible
/// block is empty for no items and otherwise a power of two of at least four slots (the
/// smallest non-zero capacity of an element of up to 1 KiB).
pub(crate) fn vec_capacity(len: u64) -> u64 {
    if len == 0 {
        0
    } else {
        len.next_power_of_two().max(4)
    }
}

/// The `(slots, buckets)` an insertion-ordered hash map reaches when it is filled with
/// `len` members one at a time: its table doubles from four buckets, holds seven eighths
/// of them (three of the first four), and its entry vector is kept at that capacity.
pub(crate) fn table_capacity(len: u64) -> (u64, u64) {
    if len == 0 {
        return (0, 0);
    }
    let mut buckets = 4u64;
    let mut slots = 3u64;
    while slots < len {
        buckets *= 2;
        slots = buckets / 8 * 7;
    }
    (slots, buckets)
}

/// What the tree decoded from a document will own, counted from its source before
/// anything is built (R109). Every member of a container is a value, so a count of
/// members and a count of capacities are all the cost model needs: the bytes a tree
/// type gives each of them are the caller's. Text is counted in source bytes, which
/// are never fewer than the decoded text. Empty containers and empty texts own no heap.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Shape {
    /// Every value, member names excluded: what `Limits::nodes` counts.
    pub(crate) nodes: u64,
    /// Member names and string values that own a block, and their bytes.
    pub(crate) texts: u64,
    pub(crate) text_bytes: u64,
    pub(crate) longest_text: u64,
    /// Non-empty arrays, the slots the vectors reach, and the largest of them.
    pub(crate) arrays: u64,
    pub(crate) array_slots: u64,
    pub(crate) array_largest: u64,
    /// Non-empty objects, the slots their entry vectors reach, the buckets of their
    /// tables, and the largest slot count.
    pub(crate) objects: u64,
    pub(crate) object_slots: u64,
    pub(crate) object_buckets: u64,
    pub(crate) object_largest: u64,
}
impl Shape {
    pub(crate) fn text(&mut self, bytes: u64) {
        if bytes > 0 {
            self.texts += 1;
            self.text_bytes += bytes;
            self.longest_text = self.longest_text.max(bytes);
        }
    }
    pub(crate) fn array(&mut self, len: u64) {
        let slots = vec_capacity(len);
        if slots > 0 {
            self.arrays += 1;
            self.array_slots += slots;
            self.array_largest = self.array_largest.max(slots);
        }
    }
    pub(crate) fn object(&mut self, len: u64) {
        let (slots, buckets) = table_capacity(len);
        if slots > 0 {
            self.objects += 1;
            self.object_slots += slots;
            self.object_buckets += buckets;
            self.object_largest = self.object_largest.max(slots);
        }
    }
}

/// Reads a source whose length the caller measured and admitted: the buffer is one
/// block of exactly that length, never grown, so what was admitted is all that is ever
/// live. A source that holds more than was admitted has changed since it was measured
/// and is refused at the admitted length, as an oversize one is at its ceiling.
pub(crate) fn read_admitted(mut reader: impl Read, admitted: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(admitted)
        .map_err(|_| Refusal::invalid("allocation", "source buffer allocation refused"))?;
    // Initialize the block once, so that `read` never sees uninitialized memory.
    bytes.resize(admitted, 0);
    let mut used = 0;
    while used < admitted {
        match reader.read(&mut bytes[used..]) {
            Ok(0) => {
                bytes.truncate(used);
                return Ok(bytes);
            }
            Ok(n) => used += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Refusal::invalid("io", e)),
        }
    }
    loop {
        let mut probe = [0u8; 1];
        match reader.read(&mut probe) {
            Ok(0) => return Ok(bytes),
            Ok(_) => {
                return Err(Refusal::budget(
                    "bytes",
                    admitted as u64,
                    admitted as u64 + 1,
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(Refusal::invalid("io", e)),
        }
    }
}

impl Shape {
    /// The shape of a tree that is already built, counted without recursion and without
    /// allocating more than one frame per level of nesting. Capacities are those a tree
    /// built by pushing would reach, which no built tree can exceed.
    pub(crate) fn of_value(root: &serde_json::Value) -> Shape {
        use serde_json::Value;
        enum Level<'a> {
            Array(std::slice::Iter<'a, Value>),
            Object(serde_json::map::Iter<'a>),
        }
        fn open<'a>(shape: &mut Shape, value: &'a Value, levels: &mut Vec<Level<'a>>) {
            shape.nodes += 1;
            match value {
                Value::String(text) => shape.text(text.len() as u64),
                Value::Array(items) => {
                    shape.array(items.len() as u64);
                    levels.push(Level::Array(items.iter()));
                }
                Value::Object(members) => {
                    shape.object(members.len() as u64);
                    levels.push(Level::Object(members.iter()));
                }
                _ => {}
            }
        }
        let mut shape = Shape::default();
        let mut levels = Vec::new();
        open(&mut shape, root, &mut levels);
        while let Some(level) = levels.last_mut() {
            let next = match level {
                Level::Array(items) => items.next(),
                Level::Object(members) => members.next().map(|(name, value)| {
                    shape.text(name.len() as u64);
                    value
                }),
            };
            match next {
                Some(value) => open(&mut shape, value, &mut levels),
                None => {
                    levels.pop();
                }
            }
        }
        shape
    }
}

#[derive(Clone, Copy, Default)]
struct Count {
    nodes: u64,
    bytes: u64,
    height: u64,
}

/// What [`expand_yaml`] keeps for each anchor definition it has seen: the parser's id and
/// the counts of the node, in a hash map that lives as long as the fold. The parser keeps
/// one entry of its own for each name, beside this one.
pub(crate) const ANCHOR_FOLD_ENTRY: u64 = size_of::<(usize, Count)>() as u64;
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
/// Uses the same maintained event parser as the guarded 1.0 reader. The importer calls
/// [`expand_yaml`], which is this and what the document expands to; this is the check
/// alone, for the tests that pin its refusals.
#[cfg(test)]
pub(crate) fn check_yaml(bytes: &[u8], limits: Limits) -> Result<()> {
    expand_yaml(bytes, limits).map(|_| ())
}

/// [`check_yaml`], and what the document expands to: the counts a decode is admitted from.
pub(crate) fn expand_yaml(bytes: &[u8], limits: Limits) -> Result<Expanded> {
    use orch_core::definition_yaml::{
        EventError, LINE_BREAK_RULE, SeparatorLedger, has_line_separator, walk_text,
    };
    use saphyr_parser::Event;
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
    // One lexer pass beside the event fold, so a repeated anchor name is refused
    // before the fold, or any decoder, relies on which definition an alias meant.
    // The refusal names no anchor: a source document's text stays out of a report.
    let mut shapes = Shapes::new(text);
    let mut anchors = HashMap::new();
    let mut frames: Vec<(usize, Count)> = Vec::new();
    let mut total = Count::default();
    let mut aliases = 0;
    let mut documents = 0;
    let mut definitions = 0u64;
    for event in prepared.checked_events() {
        let (event, span, _) = event.map_err(|error| match error {
            EventError::Policy(fault) => {
                let refusal = fault.refusal();
                Refusal::budget(refusal.rule, refusal.limit, refusal.observed)
            }
            // saphyr's scanner can look ahead before emitting the first event.
            // Its u8 flow-level counter refuses the 256th open collection.
            EventError::Parser(e) if e.info() == "recursion limit exceeded" => {
                Refusal::budget("depth", limits.depth, 256)
            }
            EventError::Parser(e) => Refusal::invalid("parse", e),
        })?;
        let mapping = matches!(event, Event::MappingStart(..));
        match event {
            Event::DocumentStart(_) => {
                documents = add("documents", documents, 1, 1)?;
            }
            Event::Scalar(value, style, anchor, tag) => {
                if tag.is_some() {
                    return Err(Refusal::budget("tag", 0, 1));
                }
                if let Some(rule) = shapes.scalar(&value, style, span) {
                    return Err(Refusal::budget(rule, 0, 1));
                }
                let node = Count {
                    nodes: 1,
                    bytes: value.len() as u64,
                    height: 0,
                };
                if anchor != 0 {
                    anchors.insert(anchor, node);
                    definitions += 1;
                }
                place(node, &mut frames, &mut total, limits)?;
            }
            Event::SequenceStart(anchor, tag) | Event::MappingStart(anchor, tag) => {
                if tag.is_some() {
                    return Err(Refusal::budget("tag", 0, 1));
                }
                if let Some(rule) = shapes.start(mapping, span) {
                    return Err(Refusal::budget(rule, 0, 1));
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
                if let Some(rule) = shapes.end(span) {
                    return Err(Refusal::budget(rule, 0, 1));
                }
                let (anchor, mut node) = frames
                    .pop()
                    .ok_or_else(|| Refusal::invalid("parse", "unbalanced collection"))?;
                node.height = add("depth", node.height, 1, limits.depth)?;
                if anchor != 0 {
                    anchors.insert(anchor, node);
                    definitions += 1;
                }
                place(node, &mut frames, &mut total, limits)?;
            }
            Event::Alias(anchor) => {
                if let Some(rule) = shapes.alias(span) {
                    return Err(Refusal::budget(rule, 0, 1));
                }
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
    if documents > 0
        && let Some(rule) = shapes.finish()
    {
        return Err(Refusal::budget(rule, 0, 1));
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
    Ok(Expanded {
        nodes: total.nodes,
        bytes: total.bytes,
        anchors: definitions,
        flow: flow_span(bytes),
    })
}

/// The nodes and scalar bytes of a YAML document once its aliases are expanded: the
/// two numbers its `Limits` bound and a decoded tree grows with; and what the parsers that
/// read the document keep while they scan it, which the source alone says: the anchors it
/// defines and the bytes from its first flow indicator ([`flow_span`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Expanded {
    pub(crate) nodes: u64,
    pub(crate) bytes: u64,
    /// The anchor definitions of the document, as many as its parser keeps names for.
    pub(crate) anchors: u64,
    /// See [`flow_span`].
    pub(crate) flow: u64,
}

/// The scanner's retention of a token, in bytes held per source byte of the document that
/// makes tokens: [`flow_span`] reckons a byte that makes none (blank space, a comment) in
/// these units, at [`FLOW_STRING_BYTE`] of them. `admission::yaml_scan` charges this rate for
/// every unit of the span, and a compile-time check there keeps the two equal.
pub(crate) const FLOW_TOKEN_BYTE: u64 = 718;

/// What a byte of the span that makes no token still costs: the text of the scalar it may be
/// part of, which a token holds. It is the word `FLOW_TOKEN_BYTE` already carries for strings.
pub(crate) const FLOW_STRING_BYTE: u64 = 16;

/// The bytes of a YAML document that its scanner can hold tokens for. The scanner of the
/// parser that counts the document (saphyr-parser) holds every token of a flow collection
/// until it has seen the end of it, because a flow collection that starts where a key may
/// start could still turn out to be one, and a simple key does not go stale inside a flow
/// level. A document with no flow indicator is scanned a line at a time.
///
/// The span is the bytes from the first `[` or `{` to the end, but a byte that makes no
/// token is not a token's worth. Blank space (space, tab, line breaks) never makes one. A
/// comment, from a `#` that follows blank space or begins a line to the end of its line,
/// makes none either, wherever the scanner is outside a quoted scalar; the scanner skips it
/// at a token boundary, and a comment ends only at `\n`, `\r` or a NUL, as it does here.
/// Where a quoted scalar could be open the `#` is not taken for a comment: that is between
/// the first quote of the document and its last (a `#` there can be text, and a scalar can
/// close on the same line and make tokens after it). Before the first quote none is open;
/// after the last, one that is open is unterminated, and what is left of the document is
/// its text. A byte left out is still the text of a scalar at worst, so it counts at
/// [`FLOW_STRING_BYTE`] of [`FLOW_TOKEN_BYTE`], rounded up. The result is in token bytes.
pub(crate) fn flow_span(bytes: &[u8]) -> u64 {
    let Some(start) = bytes.iter().position(|byte| matches!(byte, b'[' | b'{')) else {
        return 0;
    };
    let quote = |byte: &u8| matches!(byte, b'"' | b'\'');
    let first = bytes.iter().position(quote);
    let last = bytes.iter().rposition(quote);
    let outside =
        |at: usize| first.is_none_or(|first| at < first) || last.is_none_or(|last| at > last);
    let (mut tokens, mut spare) = (0u64, 0u64);
    let (mut comment, mut blank) = (false, false);
    for (at, &byte) in bytes.iter().enumerate().skip(start) {
        if comment && !matches!(byte, b'\n' | b'\r' | 0) {
            spare += 1;
            continue;
        }
        comment = false;
        if matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
            spare += 1;
            blank = true;
        } else if byte == b'#' && blank && outside(at) {
            spare += 1;
            comment = true;
        } else {
            tokens += 1;
            blank = false;
        }
    }
    // The text a byte left out may be is at most what it is as a byte of any span.
    tokens.saturating_add(
        spare
            .saturating_mul(FLOW_STRING_BYTE)
            .div_ceil(FLOW_TOKEN_BYTE),
    )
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
    expand_yaml(bytes, limits)?;
    let value = build_yaml(bytes, limits).await?;
    serde_yaml_ng::from_value(value).map_err(|e| Refusal::invalid("type", e))
}

/// The decode alone, for bytes admitted by the importer's YAML check and ledger.
/// Production callers admit `Limits::YAML` before constructing the retained value.
pub(crate) async fn decode_checked_yaml<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let value = build_yaml(bytes, Limits::YAML).await?;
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

/// What `check_json` holds besides frames and one scalar's text: the refusal it
/// returns (a detail string of at most a few hundred bytes and serde_json's boxed
/// error). Generous on purpose; the readback check's error value is charged 1,024.
const JSON_CHECK_ERROR_BYTES: u64 = 4_096;

/// What one open level of the frame stack is charged: the frame and one `u64`.
const LEVEL_BYTES: u64 = (std::mem::size_of::<Frame>() + std::mem::size_of::<u64>()) as u64;

/// The most `check_json` holds live at once on `len` bytes, so a caller can
/// reserve it on a budget before the call and hold it until the call returns.
/// `None` is a checked-arithmetic overflow.
///
/// An input over `limits.bytes` is refused by the check's first statement, before
/// anything is allocated: it needs nothing. Otherwise the check owns
/// - the frame stack, which grows by doubling to at most `JSON_DEPTH_CLAMP` frames;
///   twice the final capacity covers the old block that coexists with the new one.
///   Each level is charged its frame and one word (`LEVEL_BYTES`): the room for a
///   counter kept beside each frame, so the charge does not depend on whether the
///   pass keeps one;
/// - one scalar at a time: `serde_json::from_slice::<String>` of a string token of
///   at most `len` bytes builds that `String` (at most `len`) and, when the token
///   has escapes, a scratch `Vec` that grows by doubling to at most the same length,
///   so old plus new capacity is below `3 * len`: `4 * len` in all. Numbers and
///   literals are read as `IgnoredAny` and build nothing;
/// - the refusal it returns.
///
/// A source-derived envelope, not a measurement of RSS and not an allocator proof,
/// like the event stream's other charges.
pub(crate) fn check_json_working(len: usize, limits: Limits) -> Option<u64> {
    if len > limits.bytes {
        return Some(0);
    }
    let frames = limits.depth.clamp(4, JSON_DEPTH_CLAMP).next_power_of_two();
    let stack = frames.checked_mul(LEVEL_BYTES)?.checked_mul(2)?;
    let scalar = u64::try_from(len).ok()?.checked_mul(4)?;
    stack
        .checked_add(scalar)?
        .checked_add(JSON_CHECK_ERROR_BYTES)
}

/// Iterative structural events; serde_json validates scalar tokens. Member
/// names do not count as nodes. No tree or recursive visitor is constructed.
pub(crate) fn check_json(bytes: &[u8], limits: Limits) -> Result<()> {
    shape_json(bytes, limits).map(|_| ())
}

/// [`check_json`], and the [`Shape`] of the tree the document decodes to. The pass
/// itself owns two stacks of at most [`JSON_DEPTH_CLAMP`] frames and, for each string,
/// the text it validates, which is at most three times that string with its escapes.
pub(crate) fn shape_json(bytes: &[u8], limits: Limits) -> Result<Shape> {
    use serde::de::IgnoredAny;
    within("bytes", bytes.len() as u64, limits.bytes as u64)?;
    let invalid = || Refusal::invalid("parse", "invalid JSON structure");
    let mut stack = Vec::new();
    // Members of each open container, parallel to `stack`.
    let mut members: Vec<u64> = Vec::new();
    let mut shape = Shape::default();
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
            let count = members.pop().unwrap_or(0);
            if byte == b']' {
                shape.array(count);
            } else {
                shape.object(count);
            }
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
        // An array's element or an object's member begins here.
        if matches!(
            stack.last(),
            Some(Frame::ArrayValue(_) | Frame::ObjectKey(_))
        ) && let Some(count) = members.last_mut()
        {
            *count += 1;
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
            members.push(0);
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
            // The quotes are not text.
            shape.text((pos - start).saturating_sub(2) as u64);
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
    shape.nodes = nodes;
    Ok(shape)
}

#[cfg(test)]
pub(crate) fn parse_json<T: DeserializeOwned>(reader: impl Read, limits: Limits) -> Result<T> {
    let bytes = read_bounded(reader, limits.bytes)?;
    decode_json(&bytes, limits)
}

/// The same check and decode on bytes the caller already holds.
pub(crate) fn decode_json<T: DeserializeOwned>(bytes: &[u8], limits: Limits) -> Result<T> {
    check_json(bytes, limits)?;
    decode_checked_json(bytes)
}

/// The decode alone, for bytes [`check_json`] has accepted.
pub(crate) fn decode_checked_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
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
                    "line_break: limit 0, observed at least 1; \
                     this import rule is stricter than the 1.0 reader",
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

#[cfg(test)]
mod anchor_tests {
    use super::*;
    use crate::storage::{FileConfigStore, Paths, fs_utils::read_yaml_value, org_templates};

    const R2: &str = "a: &x 1\nb: &x 2\nc: &y 3\nd: *x\n";

    #[test]
    fn a_repeated_anchor_name_is_refused_by_the_import_check() {
        for text in [
            R2,
            "a: &x 1\nb: &x 2\n",
            "- &x [1]\n- &x [2]\n",
            "&x a: &x 1\n",
            "a: &x\nb: &x\n",
        ] {
            let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
            assert_eq!(refusal.rule, "anchor_repeat", "{text:?}");
            assert_eq!((refusal.limit, refusal.observed), (1, 2), "{text:?}");
            // Stricter than 1.0, and it says so; the source's text is not repeated.
            let detail = refusal.to_string();
            assert!(detail.contains("stricter than the 1.0 reader"), "{detail}");
            assert!(!detail.contains('"') && !detail.contains('é'), "{detail}");
        }
    }

    #[test]
    fn a_name_outside_ascii_letters_digits_underscore_and_dash_is_refused() {
        for text in [
            "a: &é 1\nb: &é 2\n",
            "a: &x.y 1\n",
            "a: &x:y 1\n",
            "a: &x&y 1\nb: *x&y\n",
            "a: [&x/y 1]\n",
            "a: &x 1\nb: [*x]\nc: &日本 2\n",
        ] {
            let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
            assert_eq!(refusal.rule, "anchor_name", "{text:?}");
            assert_eq!((refusal.limit, refusal.observed), (0, 1), "{text:?}");
            let detail = refusal.to_string();
            assert!(detail.contains("stricter than the 1.0 reader"), "{detail}");
            assert!(!detail.contains('é') && !detail.contains("x.y"), "{detail}");
        }
        for text in [
            "a: &Az_09-x 1\nb: *Az_09-x\n",
            "a: &_ 1\nb: *_\n",
            "a: &- 1\nb: *-\n",
        ] {
            check_yaml(text.as_bytes(), Limits::YAML).unwrap_or_else(|r| panic!("{text:?}: {r}"));
        }
    }

    #[test]
    fn a_line_initial_tag_directive_is_refused_whatever_ends_the_line() {
        let body = "---\n!e!x a\n";
        for (label, head) in [
            ("LF", "%TAG !e! tag:example.com,2000:\n"),
            ("BOM", "\u{feff}%TAG !e! tag:example.com,2000:\n"),
            ("comment first", "# c\n%TAG !e! tag:example.com,2000:\n"),
            ("tab", "%TAG\t!e!\ttag:example.com,2000:\n"),
        ] {
            let text = format!("{head}{body}");
            let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
            assert_eq!(refusal.rule, "directive", "{label}");
            assert_eq!((refusal.limit, refusal.observed), (0, 1), "{label}");
            assert!(
                refusal.to_string().contains("stricter than the 1.0 reader"),
                "{label}"
            );
        }
        for (label, text) in [
            (
                "CRLF",
                "%TAG !e! tag:example.com,2000:\r\n---\r\n!e!x a\r\n",
            ),
            ("CR", "%TAG !e! tag:example.com,2000:\r---\r!e!x a\r"),
            (
                "after a document",
                "a: 1\n...\n%TAG !e! tag:example.com,2000:\n---\n!e!x a\n",
            ),
        ] {
            let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
            assert!(
                matches!(refusal.rule, "directive" | "documents"),
                "{label}: {refusal}"
            );
        }
        // Another directive, and `%TAG` where it is only scalar text, are untouched.
        for text in [
            "%YAML 1.2\n---\na: 1\n",
            "a: |\n  %TAG !e! tag:x:\nb: 1\n",
            "a: \"x\\n%TAG y\"\n",
            "a: '%TAG !e! tag:x:'\n",
            "a: x%TAG\n",
        ] {
            check_yaml(text.as_bytes(), Limits::YAML).unwrap_or_else(|r| panic!("{text:?}: {r}"));
        }
    }

    #[test]
    fn one_leading_bom_is_accepted_and_counts_toward_the_byte_limit() {
        let text = "\u{feff}a: 1\n";
        check_yaml(text.as_bytes(), Limits::YAML).unwrap();
        let exact = Limits {
            bytes: text.len(),
            ..Limits::YAML
        };
        check_yaml(text.as_bytes(), exact).unwrap();
        let refusal = check_yaml(
            text.as_bytes(),
            Limits {
                bytes: text.len() - 1,
                ..Limits::YAML
            },
        )
        .unwrap_err();
        assert_eq!(refusal.rule, "bytes");
    }

    #[test]
    fn unique_anchors_aliases_and_merges_pass_the_import_check() {
        for text in [
            "a: &x 1\nb: *x\n",
            "a: &x 1\nb: &y 2\nc: [*x, *y]\n",
            "d: &d {a: 1}\nc: {<<: *d, b: 2}\n",
            "a: &x 1\nb: &X 2\n",
            "a: \"&x\"\nb: &x 2\nc: |\n  &x\n",
        ] {
            check_yaml(text.as_bytes(), Limits::YAML).unwrap_or_else(|r| panic!("{text:?}: {r}"));
        }
    }

    #[test]
    fn names_reset_at_a_document_and_the_second_document_is_still_refused() {
        // A second document is `documents`, as before: the reset must not turn it
        // into anything else, and must not make it pass.
        let refusal = check_yaml(b"a: &x 1\n---\nb: &x 2\n", Limits::YAML).unwrap_err();
        assert_eq!(refusal.rule, "documents");
        // One document with a leading marker and a trailing one is fine.
        check_yaml(b"---\na: &x 1\n...\n", Limits::YAML).unwrap();
    }

    #[tokio::test]
    async fn the_import_decode_refuses_a_repeat_before_it_builds_a_value() {
        let refusal = decode_yaml::<serde_yaml_ng::Value>(R2.as_bytes(), Limits::YAML)
            .await
            .unwrap_err();
        assert_eq!(refusal.rule, "anchor_repeat");
        let ok: serde_yaml_ng::Value = decode_yaml(b"a: &x 1\nb: *x\n", Limits::YAML)
            .await
            .unwrap();
        assert_eq!(ok["b"].as_u64(), Some(1));
    }

    #[test]
    fn the_importers_check_fires_before_the_budgets_after_it() {
        // 65 aliases would be `aliases`; the repeat comes first in the same loop.
        let text = format!("a: &x 1\nb: &x 2\nl: [{}]\n", vec!["*x"; 65].join(","));
        let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
        assert_eq!(refusal.rule, "anchor_repeat");
    }

    #[test]
    fn the_import_check_scans_scalars_once_and_adds_no_cap_of_its_own() {
        // Tens of thousands of distinct anchors inside the node budget pass.
        let mut text = String::new();
        for n in 0..60_000 {
            text.push_str(&format!("- &a{n} v\n"));
        }
        check_yaml(text.as_bytes(), Limits::YAML).unwrap();
        // Prose of `&x` in a block scalar defines nothing.
        let prose = format!("k: |\n{}", "  &x &y text\n".repeat(60_000));
        check_yaml(prose.as_bytes(), Limits::YAML).unwrap();
    }

    /// The 1.0 readers that the importer shares `parse_yaml_bytes` with. Each is the
    /// real consumer, run on a real file or buffer: none may build a value from a
    /// document that repeats a name, and each must still read a unique-anchor one.
    #[tokio::test]
    async fn the_shared_1_0_readers_refuse_a_repeat_and_keep_unique_anchors() {
        let temp = tempfile::tempdir().unwrap();
        let paths = Paths::new(temp.path());
        std::fs::create_dir_all(paths.root()).unwrap();
        let unique = "defaults: &d {a: 1}\nchild: {<<: *d, b: 2}\n";

        // Storage `read_yaml_value`, which entity, state and config reads go through.
        let file = temp.path().join("entity.yml");
        std::fs::write(&file, R2).unwrap();
        let err = read_yaml_value(&file).await.unwrap_err();
        assert!(err.to_string().contains("defined more than once"), "{err}");
        std::fs::write(&file, unique).unwrap();
        let value = read_yaml_value(&file).await.unwrap().unwrap();
        assert_eq!(value["child"]["a"].as_u64(), Some(1));

        // The project configuration, merged (`orch status`, the daemon's load) and raw.
        let store = FileConfigStore::new(paths.clone());
        std::fs::write(paths.config_path(), R2).unwrap();
        assert!(store.read_merged().await.is_err());
        assert!(store.read_raw().await.is_err());
        std::fs::write(paths.config_path(), "agents: {}\nx: &d {a: 1}\ny: *d\n").unwrap();
        store.read_merged().await.unwrap();
        store.read_raw().await.unwrap();

        // The authored-definition reader (CLI `--file`/stdin and the daemon's request
        // bodies call this function), and the org-template reader.
        let path = std::path::Path::new("<request>");
        let err = orch_core::definition_yaml::parse_definition_yaml_bytes(path, R2.as_bytes())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("defined more than once"), "{err}");
        orch_core::definition_yaml::parse_definition_yaml_bytes(path, b"a: &x 1\nb: *x\n")
            .await
            .unwrap();
        let err = org_templates::parse_document(path, R2.as_bytes())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("defined more than once"), "{err}");
        org_templates::parse_document(path, b"name: &n t\nrole: *n\n")
            .await
            .unwrap();
    }
}

/// E47 at the importer's boundary: a raw NEL, LS or PS against the 1.0 reader (libyaml).
/// Synthetic documents only; the full matrix across all four readers is
/// `tests/e47_line_breaks.rs`.
#[cfg(test)]
mod line_break_tests {
    use super::*;
    use serde_yaml_ng::Value;

    fn legacy(text: &str) -> Option<Value> {
        let mut value: Value = serde_yaml_ng::from_str(text).ok()?;
        value.apply_merge().ok()?;
        Some(value)
    }

    /// One document per scalar style, as a key and as a value, with `{B}` at the start of a
    /// line, in the middle of the text and at the end of a line.
    fn documents() -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (open, close, style) in [
            ("'", "'", "single"),
            ("\"", "\"", "double"),
            ("", "", "plain"),
        ] {
            for (place, body) in [
                ("start", "{B}ab"),
                ("middle", "a{B}b"),
                ("end", "ab{B}"),
                ("line_start", "a\n  {B}b"),
                ("line_end", "a{B}\n  b"),
            ] {
                let scalar = format!("{open}{body}{close}");
                out.push((format!("{style} value {place}"), format!("k: {scalar}\n")));
                out.push((format!("{style} key {place}"), format!("{scalar}: v\n")));
                out.push((
                    format!("{style} explicit key {place}"),
                    format!("? {scalar}\n: v\n"),
                ));
            }
        }
        for (header, style) in [("|", "literal"), (">", "folded")] {
            for (place, body) in [
                ("start", "{B}ab"),
                ("middle", "a{B}b"),
                ("end", "ab{B}"),
                ("own_line", "a\n  {B}\n  b"),
            ] {
                out.push((
                    format!("{style} value {place}"),
                    format!("k: {header}\n  {body}\n"),
                ));
                out.push((
                    format!("{style} explicit key {place}"),
                    format!("? {header}\n  {body}\n: v\n"),
                ));
            }
        }
        out
    }

    #[tokio::test]
    async fn a_raw_nel_is_read_back_as_1_0_reads_it_or_refused() {
        let (mut same, mut refused) = (0, 0);
        for (name, template) in documents() {
            let text = template.replace("{B}", "\u{85}");
            let old = legacy(&text);
            // Equal to the 1.0 value, or refused. Never another value, never a value where
            // 1.0 refused (none of these shapes is a flow key, the one place the safe
            // parser accepts what libyaml refuses).
            match decode_yaml::<Value>(text.as_bytes(), Limits::YAML).await {
                Ok(value) => {
                    assert_eq!(Some(&value), old.as_ref(), "{name}: {text:?}");
                    same += 1;
                }
                Err(_) => refused += 1,
            }
            // The check treats the NEL as the LF twin does.
            let twin = text.replace('\u{85}', "\n");
            assert_eq!(
                check_yaml(text.as_bytes(), Limits::YAML).is_ok(),
                check_yaml(twin.as_bytes(), Limits::YAML).is_ok(),
                "{name}"
            );
        }
        // Enough of them read that the equalities above are not vacuous; the rest are shapes
        // 1.0 and the safe parser both refuse (a multi-line implicit key, a stray line).
        assert!(same >= 20, "{same} read, {refused} refused");
    }

    #[tokio::test]
    async fn a_raw_nel_folds_in_a_quoted_scalar_as_the_line_break_it_is() {
        // The case that failed on the delivered source: libyaml folds a NEL in a quoted
        // scalar to one space, where the safe parser kept the NEL.
        for text in ["'a\u{85}b'\n", "\"a\u{85}b\"\n"] {
            let value: Value = decode_yaml(text.as_bytes(), Limits::YAML).await.unwrap();
            assert_eq!(value.as_str(), Some("a b"), "{text:?}");
            assert_eq!(Some(value), legacy(text));
        }
    }

    #[tokio::test]
    async fn a_raw_nel_that_starts_a_continuation_line_reads_as_1_0_reads_it() {
        // `k: 'a` NEL `  b'` is a two-line quoted scalar to libyaml: folded to one space.
        let text = "k: 'a\u{85}  b'\n";
        let value: Value = decode_yaml(text.as_bytes(), Limits::YAML).await.unwrap();
        assert_eq!(value["k"].as_str(), Some("a b"));
        assert_eq!(Some(value), legacy(text));
    }

    #[test]
    fn a_raw_ls_or_ps_is_refused_with_its_own_rule_wherever_it_stands() {
        for (name, template) in documents() {
            for b in ["\u{2028}", "\u{2029}"] {
                let text = template.replace("{B}", b);
                let refusal = check_yaml(text.as_bytes(), Limits::YAML).unwrap_err();
                assert_eq!(refusal.rule, "line_break", "{name}");
                assert_eq!((refusal.limit, refusal.observed), (0, 1), "{name}");
                assert!(
                    refusal.detail.contains("stricter than the 1.0 reader"),
                    "{}",
                    refusal.detail
                );
                // The refusal quotes none of the document.
                assert!(!refusal.detail.contains('a'.to_string().repeat(3).as_str()));
            }
        }
        // Also where no scalar is: a comment, a directive, between tokens.
        for text in [
            "# c\u{2028}d\na: 1\n",
            "a: 1 # c\u{2029}\n",
            "%YAML 1.1\u{2028}---\na: 1\n",
            "a: [1,\u{2028}2]\n",
        ] {
            assert_eq!(
                check_yaml(text.as_bytes(), Limits::YAML).unwrap_err().rule,
                "line_break"
            );
        }
    }

    #[test]
    fn an_escape_is_not_a_raw_break_and_is_still_imported() {
        for (escape, raw) in [("\\N", "\u{85}"), ("\\L", "\u{2028}"), ("\\P", "\u{2029}")] {
            let text = format!("k: \"a{escape}b\"\n");
            check_yaml(text.as_bytes(), Limits::YAML).unwrap();
            let want = format!("a{raw}b");
            assert_eq!(legacy(&text).unwrap()["k"].as_str(), Some(want.as_str()));
        }
    }

    #[test]
    fn the_byte_limit_counts_a_nel_as_the_two_bytes_it_is() {
        // The original bytes are measured, not the text the parsers read.
        let limits = Limits {
            bytes: 10,
            ..Limits::YAML
        };
        let fits = "k: a\u{85}  b\n"; // 9 characters, 10 bytes
        assert_eq!((fits.chars().count(), fits.len()), (9, 10));
        check_yaml(fits.as_bytes(), limits).unwrap();
        let over = "k: a\u{85}  bc\n"; // 10 characters, 11 bytes
        assert_eq!(
            check_yaml(over.as_bytes(), limits).unwrap_err().rule,
            "bytes"
        );
    }
}

#[cfg(test)]
mod retained_buffer_tests {
    use super::*;

    #[test]
    fn exact_limit_does_not_grow_to_hold_the_probe() {
        for limit in [0, 1, 8192, 65_536, 1_048_576, 16_777_216, 67_108_864] {
            let bytes = read_bounded(std::io::repeat(42).take(limit as u64), limit).unwrap();
            assert_eq!(bytes.len(), limit);
            assert!(
                bytes.capacity() <= limit,
                "limit {limit}, capacity {}",
                bytes.capacity()
            );
            assert!(bytes.iter().all(|b| *b == 42));
        }
    }

    #[test]
    fn probe_stops_after_one_extra_byte() {
        let mut source = std::io::Cursor::new(vec![7; 8194]);
        let refusal = read_bounded(&mut source, 8192).unwrap_err();
        assert_eq!(
            (refusal.rule, refusal.limit, refusal.observed),
            ("bytes", 8192, 8193)
        );
        assert_eq!(source.position(), 8193);
        assert_eq!(read_bounded(&b""[..], 0).unwrap(), b"");
    }

    #[test]
    fn interrupted_short_reads_and_io_errors_keep_their_meaning() {
        struct Chunks {
            calls: usize,
            left: usize,
            fail: bool,
        }
        impl Read for Chunks {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                self.calls += 1;
                if self.calls % 2 == 1 {
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                if self.left == 0 {
                    return if self.fail {
                        Err(std::io::ErrorKind::PermissionDenied.into())
                    } else {
                        Ok(0)
                    };
                }
                let n = buffer.len().min(3).min(self.left);
                buffer[..n].fill(9);
                self.left -= n;
                Ok(n)
            }
        }
        assert_eq!(
            read_bounded(
                Chunks {
                    calls: 0,
                    left: 19,
                    fail: false
                },
                20
            )
            .unwrap(),
            vec![9; 19]
        );
        assert_eq!(
            read_bounded(
                Chunks {
                    calls: 0,
                    left: 19,
                    fail: true
                },
                20
            )
            .unwrap_err()
            .rule,
            "io"
        );
    }
}

#[cfg(test)]
mod working_tests {
    use super::*;

    #[test]
    fn an_oversize_input_needs_nothing_because_the_check_refuses_it_first() {
        let limits = Limits {
            bytes: 8,
            ..Limits::EVENT
        };
        assert_eq!(check_json_working(9, limits), Some(0));
        assert_eq!(check_json_working(usize::MAX, limits), Some(0));
        assert_eq!(check_json(&[b'0'; 9], limits).unwrap_err().rule, "bytes");
        assert!(check_json_working(8, limits).unwrap() > 0);
    }

    #[test]
    fn the_need_is_four_scalar_copies_plus_the_frame_stack_and_one_error() {
        let frames = |depth: u64| {
            check_json_working(
                0,
                Limits {
                    depth,
                    ..Limits::EVENT
                },
            )
            .unwrap()
                - JSON_CHECK_ERROR_BYTES
        };
        // A frame and one 8-byte counter per level.
        let frame = std::mem::size_of::<Frame>() as u64 + 8;
        // `Vec` starts at four slots and doubles; twice the final capacity is charged.
        assert_eq!(frames(0), 2 * 4 * frame);
        assert_eq!(frames(4), 2 * 4 * frame);
        assert_eq!(frames(5), 2 * 8 * frame);
        assert_eq!(frames(64), 2 * 64 * frame);
        // A caller's ceiling above the clamp is not honoured by the check, nor charged.
        assert_eq!(frames(u64::MAX), frames(64));
        for len in [0usize, 1, 52, 65_536] {
            assert_eq!(
                check_json_working(len, Limits::EVENT).unwrap(),
                frames(64) + 4 * len as u64 + JSON_CHECK_ERROR_BYTES,
                "{len}"
            );
        }
    }

    #[test]
    fn a_need_that_cannot_be_computed_is_none() {
        let limits = Limits {
            bytes: usize::MAX,
            ..Limits::EVENT
        };
        assert_eq!(check_json_working(usize::MAX, limits), None);
    }

    #[test]
    fn the_frame_stack_the_check_builds_stays_inside_the_charged_capacity() {
        // The deepest nesting the check admits builds the largest stack; one more is
        // refused. Both inputs are what the charge assumes: at most the clamp.
        let nest = |levels: usize| format!("{}0{}", "[".repeat(levels), "]".repeat(levels));
        let at = nest(64);
        assert!(check_json(at.as_bytes(), Limits::EVENT).is_ok());
        let over = nest(65);
        assert_eq!(
            check_json(over.as_bytes(), Limits::EVENT).unwrap_err().rule,
            "depth"
        );
        let raised = Limits {
            depth: 10_000,
            ..Limits::EVENT
        };
        assert_eq!(
            check_json(over.as_bytes(), raised).unwrap_err().rule,
            "depth"
        );
        assert_eq!(
            check_json_working(over.len(), raised),
            check_json_working(over.len(), Limits::EVENT)
        );
    }
}
