//! R65 and R97: the text fields that the store keeps as blobs, found in a decoded
//! value. The value is serialized into a sink, so no text is copied or kept.

use serde::Serialize;
use serde_json::ser::{CharEscape, Formatter};
use std::io;

/// A text value over this many UTF-8 bytes is stored as a blob (R97).
pub(super) const INLINE_BYTES: u64 = 65_536;
/// A map key longer than this, or with an unusual character, is shown as `*`.
const KEY_CHARS: usize = 64;

/// One long text: where it is and how long it is, never what it says.
pub(super) struct LongText {
    /// A `/`-separated field path.
    pub(super) field: String,
    pub(super) bytes: u64,
}

pub(super) fn long_texts<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<Vec<LongText>> {
    let mut found = Vec::new();
    let mut serializer = serde_json::Serializer::with_formatter(
        io::sink(),
        Scan {
            path: Vec::new(),
            key: None,
            bytes: 0,
            found: &mut found,
        },
    );
    value.serialize(&mut serializer)?;
    Ok(found)
}

enum Segment {
    Member(String),
    Element(u64),
}

struct Scan<'a> {
    path: Vec<Segment>,
    /// The start of the member name being written; `None` outside a name.
    key: Option<String>,
    /// Length of the string being written.
    bytes: u64,
    found: &'a mut Vec<LongText>,
}

impl Scan<'_> {
    fn text(&mut self, part: &str) {
        self.bytes += part.len() as u64;
        if let Some(key) = &mut self.key
            && key.len() <= KEY_CHARS
        {
            key.extend(part.chars().take(KEY_CHARS + 1));
        }
    }

    fn field(&self) -> String {
        let mut field = String::new();
        for segment in &self.path {
            field.push('/');
            match segment {
                Segment::Member(name) => field.push_str(name),
                Segment::Element(index) => field.push_str(&index.to_string()),
            }
        }
        field
    }
}

impl Formatter for Scan<'_> {
    fn begin_string<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        self.bytes = 0;
        Ok(())
    }

    fn write_string_fragment<W: ?Sized + io::Write>(
        &mut self,
        _: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        self.text(fragment);
        Ok(())
    }

    // The serializer escapes only `"`, `\` and control characters: one byte each.
    fn write_char_escape<W: ?Sized + io::Write>(
        &mut self,
        _: &mut W,
        _: CharEscape,
    ) -> io::Result<()> {
        // A name with such a character is not shown.
        self.text("\0");
        Ok(())
    }

    fn end_string<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        if self.bytes > INLINE_BYTES {
            let field = self.field();
            self.found.push(LongText {
                field,
                bytes: self.bytes,
            });
        }
        Ok(())
    }

    fn begin_object<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        self.path.push(Segment::Member(String::new()));
        Ok(())
    }

    fn end_object<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        self.path.pop();
        Ok(())
    }

    fn begin_object_key<W: ?Sized + io::Write>(&mut self, _: &mut W, _: bool) -> io::Result<()> {
        // A long name is itself a long text of the enclosing object.
        if let Some(Segment::Member(name)) = self.path.last_mut() {
            name.clear();
            name.push('*');
        }
        self.key = Some(String::new());
        Ok(())
    }

    fn end_object_key<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        let key = self.key.take().unwrap_or_default();
        let plain = !key.is_empty()
            && key.len() <= KEY_CHARS
            && key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if plain && let Some(Segment::Member(name)) = self.path.last_mut() {
            *name = key;
        }
        Ok(())
    }

    fn begin_array<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        self.path.push(Segment::Element(0));
        Ok(())
    }

    fn end_array<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        self.path.pop();
        Ok(())
    }

    fn end_array_value<W: ?Sized + io::Write>(&mut self, _: &mut W) -> io::Result<()> {
        if let Some(Segment::Element(index)) = self.path.last_mut() {
            *index += 1;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn found<T: Serialize>(value: &T) -> Vec<(String, u64)> {
        long_texts(value)
            .unwrap()
            .into_iter()
            .map(|text| (text.field, text.bytes))
            .collect()
    }

    #[test]
    fn a_text_over_the_inline_limit_is_found_by_its_utf8_length() {
        let at = "x".repeat(65_536);
        let over = "x".repeat(65_537);
        // 32,769 characters and 65,538 bytes.
        let wide = "é".repeat(32_769);
        // 65,537 bytes, each one escaped in JSON.
        let escaped = "\n".repeat(65_537);
        let value = json!({
            "at": at,
            "list": ["short", {"over": over}],
            "wide": wide,
            "z": escaped,
        });
        assert_eq!(
            found(&value),
            [
                ("/list/1/over".to_owned(), 65_537),
                ("/wide".to_owned(), 65_538),
                ("/z".to_owned(), 65_537),
            ]
        );
    }

    #[test]
    fn a_member_name_with_content_is_not_shown() {
        let long = "x".repeat(65_537);
        let value = json!({
            "env": {"NAME_1": long, "a secret sentence": long},
            "map": {long.as_str(): 1},
        });
        assert_eq!(
            found(&value),
            [
                ("/env/NAME_1".to_owned(), 65_537),
                ("/env/*".to_owned(), 65_537),
                ("/map/*".to_owned(), 65_537),
            ]
        );
    }
}
