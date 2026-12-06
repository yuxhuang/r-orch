//! Source shapes the safe parser reads differently from the 1.0 reader (libyaml), and that
//! the importer therefore refuses rather than import as another value, or as a value where
//! 1.0 had none.
//!
//! The comparison is differential: `tests/line_break.rs` builds each shape both ways. A
//! refusal here is an import-only rule; the shared, strict and organization readers read
//! these shapes as they always did. Each rule names no text of the document.
//!
//! * `block_scalar_blank`: a literal or folded scalar with nothing in it but blanks and
//!   breaks. With the default (clip) chomping 1.0 reads `""` and the safe parser `"\n"`.
//! * `block_scalar_root`: a literal or folded scalar that is the whole document.
//! * `block_scalar_eof`: a literal or folded scalar whose last line ends the file with no
//!   line break after it. The safe parser supplies the break (`"a\n"` where 1.0 reads `"a"`).
//! * `implicit_key`: an implicit key (not after `?`) that stands across lines, whose colon
//!   is on a later line, or whose colon is more than 1,024 UTF-8 bytes from its start.
//!   libyaml requires a simple key to be on one line with its colon, within that byte length;
//!   the safe parser enforces it in a block mapping but accepts a quoted or plain key in a
//!   flow mapping or a flow single pair that breaks it.

use saphyr_parser::{ScalarStyle, Span};

/// One open collection: whether it is a mapping, and how many nodes it has held so far
/// (a mapping's even-numbered nodes are keys).
struct Slot {
    mapping: bool,
    children: u64,
    flow: bool,
    indent: usize,
    explicit_empty: bool,
    empty_key_seen: bool,
    key: Option<(Span, usize, bool, bool)>,
}

pub(super) struct Shapes<'t> {
    text: &'t str,
    /// The text ends with no line break.
    no_final_break: bool,
    /// Characters up to and including the last that is not whitespace, or `None` before the
    /// first block scalar asks (a document with none never counts).
    content_chars: Option<usize>,
    slots: Vec<Slot>,
    /// Bytes and characters before the last key looked at: spans arrive in source order, so
    /// the offset of a character index is found by moving this forward, never by a scan from
    /// the start and never through a table the size of the document.
    byte: usize,
    chars: usize,
    #[cfg(test)]
    source_visits: usize,
    /// End of the preceding node token; gaps contain properties and explicit-key syntax,
    /// never scalar data. Each gap is inspected once.
    node_end: usize,
    // Compatibility-only layout state. Event spans exclude scalar data from this
    // forward walk; no second parser, source copy, or source-sized table is kept.
    layout_end: usize,
    column: usize,
    flow_depth: usize,
    simple_allowed: bool,
    comment: bool,
    property: bool,
    tail: Option<usize>,
    tail_line: bool,
    empty_explicit: bool,
}

impl<'t> Shapes<'t> {
    pub(super) fn new(text: &'t str) -> Self {
        Self {
            text,
            no_final_break: !text.ends_with(['\n', '\r']),
            content_chars: None,
            slots: Vec::new(),
            byte: 0,
            chars: 0,
            #[cfg(test)]
            source_visits: 0,
            node_end: 0,
            layout_end: 0,
            column: 0,
            flow_depth: 0,
            simple_allowed: true,
            comment: false,
            property: false,
            tail: None,
            tail_line: false,
            empty_explicit: false,
        }
    }

    /// A collection opens: it is a node of its parent.
    pub(super) fn start(&mut self, mapping: bool, span: Span) -> Option<&'static str> {
        let begin = self.byte_of(span.start.index());
        let (start, explicit, multiline) = self.prefix(span);
        let layout = self.layout(self.node_end);
        let key = self.is_key().then_some((span, start, explicit, multiline));
        let flow = self.slots.last().is_some_and(|slot| slot.flow)
            || self.text[begin..].starts_with(['[', '{']);
        self.slots.push(Slot {
            mapping,
            children: 0,
            flow,
            indent: span.start.col(),
            // A flow-sequence explicit pair's MappingStart consumes '?'.
            explicit_empty: mapping && self.text[begin..self.node_end].starts_with('?'),
            empty_key_seen: false,
            key,
        });
        layout.then_some("parse")
    }

    /// A collection closes: it is one node of its parent.
    pub(super) fn end(&mut self, span: Span) -> Option<&'static str> {
        // An explicit pair in a flow sequence ends at a synthetic mark saved
        // before its value was parsed. Its children have already advanced the
        // source cursor past that mark. Closing needs only the furthest token
        // end, not the (unused) key prefix at this older location.
        let end = self.byte_of(span.end.index().max(self.chars));
        self.node_end = self.node_end.max(end);
        let layout = self.layout(self.node_end);
        let slot = self.slots.pop()?;
        let refusal = slot.key.and_then(|(open, start, explicit, multiline)| {
            self.implicit_key(Span::new(open.start, span.end), start, explicit, multiline)
        });
        self.count();
        if layout { Some("parse") } else { refusal }
    }

    pub(super) fn alias(&mut self, span: Span) -> Option<&'static str> {
        let begin = self.byte_of(span.start.index());
        let layout = self.layout(begin);
        let (start, explicit, multiline) = self.prefix(span);
        self.skip_layout(span);
        let refusal = self.implicit_key(span, start, explicit, multiline);
        self.count();
        if layout { Some("parse") } else { refusal }
    }

    /// A scalar: the rule it breaks, if it breaks one.
    pub(super) fn scalar(
        &mut self,
        value: &str,
        style: ScalarStyle,
        span: Span,
    ) -> Option<&'static str> {
        let from = self.node_end;
        let begin = self.byte_of(span.start.index());
        let block = matches!(style, ScalarStyle::Literal | ScalarStyle::Folded);
        // Block event spans start at the body, not the header. Locate the header
        // in this node's gap without treating comment text as a header.
        let header = block
            .then(|| {
                let mut comment = false;
                self.text[from.min(begin)..begin]
                    .char_indices()
                    .find_map(|(i, c)| {
                        if matches!(c, '\n' | '\r') {
                            comment = false;
                        } else if !comment {
                            if c == '#' {
                                comment = true;
                            } else if matches!(c, '|' | '>') {
                                return Some(from + i);
                            }
                        }
                        None
                    })
            })
            .flatten();
        let layout = self.layout(header.unwrap_or(begin));
        let (start, explicit, multiline) = self.prefix(span);
        // A synthetic empty value can span the next explicit-key marker. Keep
        // that evidence for the empty-key check without changing the existing
        // full-token key boundaries or their source cursor.
        self.empty_explicit = style == ScalarStyle::Plain
            && value.is_empty()
            && !self.is_key()
            && self.text[begin..self.node_end].starts_with('?');
        let end = self.node_end;
        let block_tab =
            header.is_some_and(|header| self.block_tabs(header, begin, end, span.start.col()));
        let plain_tab = style == ScalarStyle::Plain && self.plain_tabs(begin, end);
        if !value.is_empty() || style != ScalarStyle::Plain {
            self.skip_layout(span);
            if style == ScalarStyle::Plain {
                self.tail = Some(self.plain_indent());
            } else if block {
                self.tail = Some(span.start.col().max(self.plain_indent()).max(1));
                self.tail_line = span.end.line() > span.start.line();
            }
        }
        let empty_key = style == ScalarStyle::Plain
            && value.is_empty()
            && self.is_key()
            && !explicit
            && !self
                .slots
                .last()
                .is_some_and(|slot| slot.children == 0 && slot.explicit_empty)
            && start == self.node_end;
        // A synthetic empty scalar is a null key. The event check must refuse a
        // second one just as construction does, without retaining key values.
        let duplicate_empty = if style == ScalarStyle::Plain && value.is_empty() && self.is_key() {
            let slot = self.slots.last_mut()?;
            std::mem::replace(&mut slot.empty_key_seen, true)
        } else {
            false
        };
        let flow_colon = style == ScalarStyle::Plain
            && !value.is_empty()
            && self.flow_plain(begin, self.node_end);
        let refusal = if layout || block_tab || plain_tab {
            Some("parse")
        } else if empty_key {
            Some("implicit_key")
        } else if flow_colon || duplicate_empty {
            Some("parse")
        } else {
            match style {
                ScalarStyle::Literal | ScalarStyle::Folded => self.block(value, span, from),
                _ => self.implicit_key(span, start, explicit, multiline),
            }
        };
        self.count();
        refusal
    }

    /// Only syntax between event tokens is examined here. A still-binding
    /// 1.0 compatibility requirement needs these checks: the maintained safe
    /// parser admits these layouts, while construction in libyaml is forbidden.
    fn layout(&mut self, to: usize) -> bool {
        let mut bad = false;
        let to = to.max(self.layout_end);
        for (offset, c) in self.text[self.layout_end..to].char_indices() {
            let at = self.layout_end + offset;
            if matches!(c, '\n' | '\r') {
                self.column = 0;
                self.comment = false;
                self.property = false;
                self.tail_line = true;
                if self.flow_depth == 0 {
                    self.simple_allowed = true;
                }
                continue;
            }
            if !self.comment {
                if self.property && !matches!(c, ' ' | '\t') {
                    self.column += 1;
                    continue;
                }
                self.property = false;
                if self.tail.is_some() && !matches!(c, ' ' | '\t') {
                    self.tail = None;
                }
                match c {
                    '#' => self.comment = true,
                    '&' => {
                        self.property = true;
                        self.simple_allowed = false;
                    }
                    '\t' => {
                        bad |= if let Some(indent) = self.tail {
                            self.tail_line && self.column < indent
                        } else {
                            self.flow_depth == 0 && self.simple_allowed
                        };
                    }
                    '[' | '{' => {
                        self.flow_depth += 1;
                        self.simple_allowed = true;
                    }
                    ']' | '}' => {
                        self.flow_depth = self.flow_depth.saturating_sub(1);
                        self.simple_allowed = false;
                    }
                    ':' => {}
                    '-' | '.'
                        if self.column == 2
                            && at >= 2
                            && (self.text[..at].ends_with("--")
                                || self.text[..at].ends_with(".."))
                            && self.text[at + 1..].starts_with([' ', '\t', '\n', '\r']) =>
                    {
                        self.simple_allowed = false
                    }
                    '-' | '?' => self.simple_allowed = true,
                    _ => {}
                }
            }
            self.column += 1;
        }
        self.layout_end = to;
        bad
    }

    fn skip_layout(&mut self, span: Span) {
        self.layout_end = self.node_end;
        self.column = span.end.col();
        self.simple_allowed = false;
        self.tail = None;
        self.tail_line = false;
    }

    fn plain_indent(&self) -> usize {
        self.slots
            .iter()
            .rev()
            .find(|slot| !slot.flow)
            .map_or(0, |slot| slot.indent + 1)
    }

    fn plain_tabs(&self, begin: usize, end: usize) -> bool {
        let indent = self.plain_indent();
        let mut column = 0;
        let mut leading = false;
        for c in self.text[begin..end].chars() {
            if matches!(c, '\n' | '\r') {
                column = 0;
                leading = true;
            } else {
                if leading && c == '\t' && column < indent {
                    return true;
                }
                if c != ' ' && c != '\t' {
                    leading = false;
                }
                column += 1;
            }
        }
        false
    }

    fn block_tabs(&self, header: usize, begin: usize, end: usize, content_column: usize) -> bool {
        let source = &self.text[header..end];
        let header_end = source.find(['\n', '\r']).unwrap_or(source.len());
        let explicit = source[..header_end]
            .split('#')
            .next()
            .unwrap_or("")
            .bytes()
            .any(|b| matches!(b, b'1'..=b'9'));
        // Before the first nonblank body line, automatic indentation cannot
        // consume a tab. With explicit indentation, a tab may start content.
        if !explicit
            && self.text[header + header_end..]
                .trim_start_matches([' ', '\n', '\r'])
                .starts_with('\t')
        {
            return true;
        }
        // Body spans begin at the content column. Later lines may contain tabs
        // as content, but may not use them to reach that indentation.
        let mut column = content_column;
        let mut leading = true;
        for c in self.text[begin..end].chars() {
            if matches!(c, '\n' | '\r') {
                column = 0;
                leading = true;
            } else {
                if leading && c == '\t' && column < content_column {
                    return true;
                }
                if c != ' ' && c != '\t' {
                    leading = false;
                }
                column += 1;
            }
        }
        false
    }

    pub(super) fn finish(&mut self) -> Option<&'static str> {
        self.layout(self.text.len()).then_some("parse")
    }

    fn flow_plain(&self, begin: usize, end: usize) -> bool {
        if !self.slots.last().is_some_and(|slot| slot.flow) {
            return false;
        }
        let source = &self.text[begin..end];
        source.starts_with(['|', '>', ':'])
            || source
                .as_bytes()
                .windows(2)
                .any(|p| p[0] == b':' && b",?[]{}".contains(&p[1]))
            || self.text.as_bytes()[end..]
                .get(..2)
                .is_some_and(|p| p[0] == b':' && b",?[]{}".contains(&p[1]))
    }

    fn count(&mut self) {
        if let Some(slot) = self.slots.last_mut() {
            slot.children += 1;
        }
    }

    fn is_key(&self) -> bool {
        self.slots
            .last()
            .is_some_and(|slot| slot.mapping && slot.children % 2 == 0)
    }

    fn block(&mut self, value: &str, span: Span, from: usize) -> Option<&'static str> {
        // A block scalar that is the whole document: the two readers disagree about the
        // least indentation its text may have (`|-` then `#` at column 0 is text to the
        // safe parser and a comment to libyaml). No entity is a bare scalar, so nothing
        // that imports is lost.
        if self.slots.is_empty() {
            return Some("block_scalar_root");
        }
        if !value.is_empty() && value.chars().all(|c| matches!(c, ' ' | '\t' | '\n' | '\r')) {
            // A blank scalar can have an empty event span at the next key. Inspect
            // its source since the preceding node, not just the decoded text/span.
            // The 1.0 writer uses explicit indentation and keep chomping (`|2+`).
            let source = &self.text[from..self.node_end];
            let mut comment = false;
            let mut header_at = None;
            for (at, c) in source.char_indices() {
                if matches!(c, '\n' | '\r') {
                    comment = false;
                } else if !comment {
                    match c {
                        '#' => comment = true,
                        '|' | '>' => {
                            header_at = Some(at);
                            break;
                        }
                        _ => {}
                    }
                }
            }
            let keep_indented = header_at.is_some_and(|at| {
                let scalar = &source[at..];
                let line_end = scalar.find(['\n', '\r']).unwrap_or(scalar.len());
                let header = scalar[..line_end].split('#').next().unwrap_or("");
                let body = scalar[line_end..]
                    .strip_prefix("\r\n")
                    .or_else(|| scalar[line_end..].strip_prefix(['\n', '\r']))
                    .unwrap_or("");
                !body.is_empty()
                    && header.contains('+')
                    && header.bytes().any(|b| matches!(b, b'1'..=b'9'))
            });
            if !keep_indented {
                return Some("block_scalar_blank");
            }
        }
        // Strip chomping drops the break the safe parser would add, so only a value that ends
        // in one is at issue.
        if self.no_final_break && value.ends_with('\n') {
            let text = self.text;
            let content = *self
                .content_chars
                .get_or_insert_with(|| text.trim_end().chars().count());
            if span.end.index() >= content {
                return Some("block_scalar_eof");
            }
        }
        None
    }

    /// Inspect only the gap since the last node. Anchors precede scalar spans;
    /// their spelling and the intervening whitespace belong to the simple key.
    /// AnchorNames already validated properties before this method sees an event.
    fn prefix(&mut self, span: Span) -> (usize, bool, bool) {
        let start_byte = self.byte_of(span.start.index());
        let mut key_start = start_byte;
        // A synthetic empty value may consume the next key's '?' in its span.
        // Carry that marker to the next node, including a collection-valued key.
        let mut explicit = self.empty_explicit && self.is_key();
        self.empty_explicit = false;
        let mut comment = false;
        let mut anchor_byte = start_byte;
        if self.node_end <= start_byte {
            let gap = &self.text[self.node_end..start_byte];
            for (offset, c) in gap.char_indices() {
                if matches!(c, '\n' | '\r') {
                    comment = false;
                } else if !comment {
                    match c {
                        '#' => comment = true,
                        '?' => explicit = true,
                        '&' => {
                            key_start = self.node_end + offset;
                            anchor_byte = self.node_end + offset;
                        }
                        _ => {}
                    }
                }
            }
        }
        let multiline = self.text[anchor_byte..start_byte].contains(['\n', '\r']);
        self.node_end = self.node_end.max(self.byte_of(span.end.index()));
        (key_start, explicit, multiline)
    }

    fn implicit_key(
        &mut self,
        span: Span,
        start: usize,
        explicit: bool,
        multiline: bool,
    ) -> Option<&'static str> {
        if !self.is_key() || explicit {
            return None;
        }
        if multiline || span.start.line() != span.end.line() {
            return Some("implicit_key");
        }
        // The pinned 1.0 reader counts UTF-8 bytes (not Unicode scalar values) for
        // this boundary. Include the anchor/alias prefix and separation before ':'.
        let end = self.byte_of(span.end.index());
        let rest = &self.text[end..];
        let after = rest.trim_start_matches([' ', '\t']);
        // Blanks are one byte each: no scan of the rest of the text, which would make a
        // document of many keys quadratic.
        let blanks = rest.len() - after.len();
        // A comment can separate the token from an illegal later-line colon.
        // Inspect this gap only, stopping at the next token; never scan a prefix.
        let mut comment = false;
        let mut later = false;
        let colon_on_a_later_line = rest
            .chars()
            .find_map(|c| {
                if matches!(c, '\n' | '\r') {
                    later = true;
                    comment = false;
                } else if !comment {
                    match c {
                        ' ' | '\t' => {}
                        '#' => comment = true,
                        _ => return Some(later && c == ':'),
                    }
                }
                None
            })
            .unwrap_or(false);
        let long = after.starts_with(':') && end - start + blanks > 1024;
        (colon_on_a_later_line || long).then_some("implicit_key")
    }

    /// The byte offset of character `index`.
    fn byte_of(&mut self, index: usize) -> usize {
        if index < self.chars {
            (self.byte, self.chars) = (0, 0);
        }
        for c in self.text[self.byte..].chars().take(index - self.chars) {
            #[cfg(test)]
            {
                self.source_visits += 1;
            }
            self.byte += c.len_utf8();
            self.chars += 1;
        }
        self.byte
    }
}

#[cfg(test)]
mod tests {
    use super::Shapes;
    use saphyr_parser::Event;

    #[tokio::test]
    async fn synthetic_collection_ends_visit_source_linearly() {
        // Single-pair mappings in sequences have synthetic end marks before
        // their collection-valued children. Rewinding byte_of at those marks
        // revisits a growing prefix even though every value stays correct.
        for (key, value) in [
            ("? k", "[é]"),
            ("? k", "{é: [b]}"),
            ("? k", "[[é]]"),
            ("k", "[é]"),
            ("? [k]", "[é]"),
        ] {
            let mut previous = None;
            for pairs in [128, 256, 512] {
                let text = format!("[{}]", format!("{key}: {value},").repeat(pairs));
                let mut ledger =
                    orch_core::definition_yaml::SeparatorLedger::for_source(text.len());
                let prepared =
                    orch_core::definition_yaml::walk_text(text.len(), &text, &mut ledger).unwrap();
                let mut shapes = Shapes::new(prepared.canonical());
                for event in prepared.checked_events() {
                    let (event, span, _) = event.unwrap();
                    let refusal = match event {
                        Event::MappingStart(..) => shapes.start(true, span),
                        Event::SequenceStart(..) => shapes.start(false, span),
                        Event::MappingEnd | Event::SequenceEnd => shapes.end(span),
                        Event::Scalar(value, style, ..) => shapes.scalar(&value, style, span),
                        Event::Alias(_) => shapes.alias(span),
                        _ => None,
                    };
                    assert_eq!(refusal, None);
                }
                assert_eq!(shapes.finish(), None);
                let legacy = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&text).unwrap();
                let decoded = super::super::document::decode_yaml::<serde_yaml_ng::Value>(
                    text.as_bytes(),
                    super::super::document::Limits::YAML,
                )
                .await
                .unwrap();
                assert_eq!(decoded, legacy);
                let visits = shapes.source_visits;
                println!(
                    "key={key} value={value} pairs={pairs} bytes={} visits={visits}",
                    text.len()
                );
                assert!(
                    visits <= text.chars().count(),
                    "source cursor revisited characters"
                );
                if let Some(before) = previous {
                    assert!(visits <= 2 * before);
                }
                previous = Some(visits);
            }
        }
    }
}
