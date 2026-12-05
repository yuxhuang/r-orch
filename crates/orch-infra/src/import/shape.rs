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
//!   is on a later line, or whose colon is more than 1,024 characters from its start.
//!   libyaml requires a simple key to be on one line with its colon, within that length;
//!   the safe parser enforces it in a block mapping but accepts a quoted or plain key in a
//!   flow mapping or a flow single pair that breaks it.

use saphyr_parser::{ScalarStyle, Span};

/// One open collection: whether it is a mapping, and how many nodes it has held so far
/// (a mapping's even-numbered nodes are keys).
struct Slot {
    mapping: bool,
    children: u64,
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
        }
    }

    /// A collection opens: it is a node of its parent.
    pub(super) fn start(&mut self, mapping: bool) {
        self.slots.push(Slot {
            mapping,
            children: 0,
        });
    }

    /// A collection closes: it is one node of its parent.
    pub(super) fn end(&mut self) {
        self.slots.pop();
        self.count();
    }

    pub(super) fn alias(&mut self) {
        self.count();
    }

    /// A scalar: the rule it breaks, if it breaks one.
    pub(super) fn scalar(
        &mut self,
        value: &str,
        style: ScalarStyle,
        span: Span,
    ) -> Option<&'static str> {
        let refusal = match style {
            ScalarStyle::Literal | ScalarStyle::Folded => self.block(value, span),
            _ => self.implicit_key(span),
        };
        self.count();
        refusal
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

    fn block(&mut self, value: &str, span: Span) -> Option<&'static str> {
        // A block scalar that is the whole document: the two readers disagree about the
        // least indentation its text may have (`|-` then `#` at column 0 is text to the
        // safe parser and a comment to libyaml). No entity is a bare scalar, so nothing
        // that imports is lost.
        if self.slots.is_empty() {
            return Some("block_scalar_root");
        }
        if !value.is_empty() && value.chars().all(|c| matches!(c, ' ' | '\t' | '\n' | '\r')) {
            return Some("block_scalar_blank");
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

    fn implicit_key(&mut self, span: Span) -> Option<&'static str> {
        if !self.is_key() {
            return None;
        }
        let start = self.byte_of(span.start.index());
        // After `?` a key is explicit, and may be any shape.
        if self.text[..start]
            .trim_end_matches([' ', '\t'])
            .ends_with('?')
        {
            return None;
        }
        if span.start.line() != span.end.line() {
            return Some("implicit_key");
        }
        // libyaml wants the colon on the key's line, within 1,024 characters of its start.
        let end = self.byte_of(span.end.index());
        let rest = &self.text[end..];
        let after = rest.trim_start_matches([' ', '\t']);
        // Blanks are one byte each: no scan of the rest of the text, which would make a
        // document of many keys quadratic.
        let blanks = rest.len() - after.len();
        let colon_on_a_later_line =
            after.starts_with(['\n', '\r']) && after.trim_start().starts_with(':');
        let long = after.starts_with(':') && span.end.index() - span.start.index() + blanks > 1024;
        (colon_on_a_later_line || long).then_some("implicit_key")
    }

    /// The byte offset of character `index`.
    fn byte_of(&mut self, index: usize) -> usize {
        if index < self.chars {
            (self.byte, self.chars) = (0, 0);
        }
        for c in self.text[self.byte..].chars().take(index - self.chars) {
            self.byte += c.len_utf8();
            self.chars += 1;
        }
        self.byte
    }
}
