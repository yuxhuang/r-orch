//! Raw NEL in YAML source, against the 1.0 reader (libyaml).
//!
//! libyaml ends a line at LF, CR and NEL (U+0085), among others. `saphyr-parser` ends
//! it at LF and CR only and reads a raw NEL as an ordinary character, so the two
//! parsers build different values from, or accept and refuse, the same source. They
//! agree on a source that holds no raw NEL.
//!
//! NEL is exactly an LF to libyaml. It is read as `\n` in every place a break may
//! stand: it folds in a quoted or plain scalar, ends a comment, a directive and an
//! implicit key, and separates the lines of a block scalar. Rewriting each raw NEL as
//! LF before either parser sees the text therefore gives the new reader the 1.0
//! value, or the same refusal. The rewrite is one character for one character, so
//! character positions are unchanged; the caller keeps the original bytes for the
//! size limit. An escaped `\N` is two ASCII characters and is not touched, so scalar
//! data that was written as an escape is not a break.
//!
//! The rewrite copies only a text that holds a NEL; any other text is borrowed. A
//! reader makes one owned copy of the text it parses either way (the copy the guard
//! and the decoder read), so a NEL adds none.

use std::borrow::Cow;

const NEL: char = '\u{85}';

/// `text` with each raw NEL read as the LF libyaml reads it as, unchanged (and not copied)
/// if it holds none.
///
/// A CR that is not the first half of a CRLF pair is rewritten as LF too, but only in a
/// text that holds a NEL: `CR NEL` is two breaks to libyaml, and as `CR LF` it would
/// join into one. A genuine CRLF keeps its pair. Both rewrites keep the break count and
/// replace one character with one character. Callers parse this text and size and hash
/// the bytes they read; the result is never longer than `text`.
pub fn canonical_line_breaks(text: &str) -> Cow<'_, str> {
    if !text.contains(NEL) {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(match c {
            NEL => '\n',
            '\r' if chars.peek() != Some(&'\n') => '\n',
            c => c,
        });
    }
    Cow::Owned(out)
}
