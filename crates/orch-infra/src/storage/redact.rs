//! Secret values are taken out of a run event before it is stored: the file run
//! store calls [`redact_event`] where it appends. The name stays and the value
//! becomes `[redacted]`, so the log still says what was there. It recognises
//! what is written like a secret and nothing else, so it is a safety net and no
//! guarantee.
//!
//! What is recognised: a value after a secret name (`NAME=value`, `NAME: value`,
//! `"NAME": "value"`, `--name value`, also inside JSON-escaped text), an
//! `Authorization` header value, a token with a well-known prefix and a PEM
//! private key block. The names are [`SECRET_NAMES`] and no other. A quoted
//! value goes up to its closing quote, which a doubled or escaped one is not. A
//! value without quotes goes up to real white space or either quote character.
//! Backslashes count toward the eight-character minimum and belong to the
//! value, except that the run immediately before a quote can be left in place.
//! Numbers, `true`, `false`, `null`, `$NAME` and program text stay.
//!
//! Hand-rolled (AGENTS.md, rule 4): no maintained crate fits these rules, and
//! the `regex` crate cannot find the quote that closes a value at the escape
//! depth of the quote that opened it.
//!
//! The work is linear in the length of the text: a scan that ends in a
//! replacement is not walked again, and one that finds program text is
//! remembered for the names that stand before the mark that made it so.

use std::borrow::Cow;
use std::ops::Range;

use orch_domain::RunEvent;
use serde_json::{Map, Value};

const REDACTED: &str = "[redacted]";

/// The fewest characters of a secret written without quotes.
const LEAST_UNQUOTED: usize = 8;

/// A name that is one of these, or ends in one of these, holds a secret. Case
/// does not count, and `_` stands for `_`, `-` or nothing. See [`ends_in_name`].
const SECRET_NAMES: [&str; 12] = [
    "API_KEY",
    "ACCESS_KEY",
    "SECRET_KEY",
    "PRIVATE_KEY",
    "AUTH_TOKEN",
    "ACCESS_TOKEN",
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "CREDENTIAL",
    "CREDENTIALS",
];

const HEADER: &str = "AUTHORIZATION";

/// The words that may stand before the credential of an `Authorization` header.
/// After any other name they are a value like another.
const HEADER_SCHEMES: [&str; 4] = ["bearer", "basic", "token", "apikey"];

/// Each prefix and how many characters must follow it.
const PREFIXES: [(&str, usize); 8] = [
    ("sk-", 20),
    ("ghp_", 16),
    ("gho_", 16),
    ("ghs_", 16),
    ("github_pat_", 20),
    ("xoxb-", 16),
    ("xoxp-", 16),
    ("AKIA", 16),
];

const PEM_BEGIN: &str = "-----BEGIN";

/// The event as it is stored. It is borrowed when nothing in it is a secret.
pub(crate) fn redact_event(event: &RunEvent) -> Cow<'_, RunEvent> {
    match redact_value(&event.data) {
        None => Cow::Borrowed(event),
        Some(data) => Cow::Owned(RunEvent {
            timestamp: event.timestamp.clone(),
            event_type: event.event_type,
            data,
        }),
    }
}

/// `None` when nothing changes. Keys, their order and every value that is not a
/// string stay as they are. A changed container is built once, beside the value
/// it replaces, so that nothing is copied for each level above it.
fn redact_value(value: &Value) -> Option<Value> {
    match value {
        Value::String(text) => owned(redact_text(text)),
        Value::Array(items) => {
            let mut out: Option<Vec<Value>> = None;
            for (index, item) in items.iter().enumerate() {
                match (redact_value(item), &mut out) {
                    (Some(new), Some(out)) => out.push(new),
                    (Some(new), None) => {
                        let mut copy = Vec::with_capacity(items.len());
                        copy.extend_from_slice(&items[..index]);
                        copy.push(new);
                        out = Some(copy);
                    }
                    (None, Some(out)) => out.push(item.clone()),
                    (None, None) => {}
                }
            }
            out.map(Value::Array)
        }
        Value::Object(fields) => {
            let mut out: Option<Map<String, Value>> = None;
            for (index, (name, field)) in fields.iter().enumerate() {
                let new = match field {
                    Value::String(text) => redact_field(name, text),
                    other => redact_value(other),
                };
                if new.is_some() && out.is_none() {
                    let before = fields.iter().take(index);
                    out = Some(before.map(|(k, v)| (k.clone(), v.clone())).collect());
                }
                if let Some(out) = &mut out {
                    out.insert(name.clone(), new.unwrap_or_else(|| field.clone()));
                }
            }
            out.map(Value::Object)
        }
        _ => None,
    }
}

fn owned(text: Cow<'_, str>) -> Option<Value> {
    match text {
        Cow::Borrowed(_) => None,
        Cow::Owned(text) => Some(Value::String(text)),
    }
}

/// A string under an object key, which is its name. It counts as quoted.
fn redact_field(name: &str, text: &str) -> Option<Value> {
    let header = ends_in_name(name, HEADER);
    if header || is_secret_name(name) {
        let start = header.then(|| after_scheme(text)).flatten().unwrap_or(0);
        let value = &text[start..];
        if !value.is_empty() && !is_kept(value) {
            return Some(Value::String(format!("{}{REDACTED}", &text[..start])));
        }
    }
    owned(redact_text(text))
}

fn redact_text(text: &str) -> Cow<'_, str> {
    let bytes = text.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut at = 0;
    let mut unquoted = UnquotedText::default();
    while at < bytes.len() {
        if !is_name_byte(bytes[at]) {
            at += 1;
            continue;
        }
        let end = run_end(bytes, at, is_name_byte);
        let found = private_key_body(text, at, end)
            .or_else(|| prefixed_token(bytes, at, end))
            .map(|value| Found {
                resume: value.end,
                value,
            })
            .or_else(|| named_value(text, at, end, &mut unquoted));
        match found {
            Some(Found { value, resume }) if value.start >= copied => {
                out.push_str(&text[copied..value.start]);
                out.push_str(REDACTED);
                copied = value.end;
                at = resume;
            }
            _ => at = end,
        }
    }
    if copied == 0 {
        return Cow::Borrowed(text);
    }
    out.push_str(&text[copied..]);
    Cow::Owned(out)
}

/// A value to replace, and where the search for names goes on.
struct Found {
    value: Range<usize>,
    resume: usize,
}

fn is_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-')
}

fn is_blank(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t')
}

fn run_end(bytes: &[u8], from: usize, holds: impl Fn(u8) -> bool) -> usize {
    bytes[from..]
        .iter()
        .position(|&byte| !holds(byte))
        .map_or(bytes.len(), |length| from + length)
}

/// Whether `name` is `word`, or ends in it as a name of its own: after `_`, `-`
/// or `.`, or as the end of a camel case name. So `dbPassword` and `db_password`
/// count and `mytoken` does not.
fn ends_in_name(name: &str, word: &str) -> bool {
    let bytes = name.as_bytes();
    let mut at = bytes.len();
    for &wanted in word.as_bytes().iter().rev() {
        if wanted == b'_' {
            if at > 0 && matches!(bytes[at - 1], b'_' | b'-') {
                at -= 1;
            }
            continue;
        }
        if at == 0 || !bytes[at - 1].eq_ignore_ascii_case(&wanted) {
            return false;
        }
        at -= 1;
    }
    // A capital starts a word after a small letter or a digit, and in `APIToken`
    // before a small letter.
    at == 0
        || matches!(bytes[at - 1], b'_' | b'-' | b'.')
        || bytes[at].is_ascii_uppercase()
            && (!bytes[at - 1].is_ascii_uppercase()
                || bytes.get(at + 1).is_some_and(u8::is_ascii_lowercase))
}

fn is_secret_name(name: &str) -> bool {
    SECRET_NAMES.iter().any(|word| ends_in_name(name, word))
}

fn private_key_header_end(text: &str, begin_end: usize) -> Option<usize> {
    const DASHES: &str = "-----";
    let label_end = run_end(text.as_bytes(), begin_end, |byte| {
        byte == b' ' || byte.is_ascii_uppercase() || byte.is_ascii_digit()
    });
    (text[begin_end..label_end].contains("PRIVATE KEY") && text[label_end..].starts_with(DASHES))
        .then_some(label_end + DASHES.len())
}

/// The body of a PEM private key block whose `-----BEGIN` ends the run. With no
/// end line, everything after the header goes.
fn private_key_body(text: &str, at: usize, end: usize) -> Option<Range<usize>> {
    if !text[at..end].ends_with(PEM_BEGIN) {
        return None;
    }
    let start = private_key_header_end(text, end)?;
    let rest = &text[start..];
    // A header that is only mentioned is followed by punctuation or by words.
    // In escaped text a newline is backslashes and then `n` or `r`.
    let unescaped = rest.trim_start_matches('\\');
    let broken = rest.starts_with(['\n', '\r'])
        || (unescaped.len() < rest.len() && unescaped.starts_with(['n', 'r']));
    if rest.starts_with(REDACTED) {
        return None;
    }
    const END: &str = "-----END ";
    if broken {
        // A block that is cut off before its end line loses all that follows.
        let length = rest.find(END).unwrap_or(rest.len());
        return Some(start..start + length);
    }
    // A block joined into one line holds base64 and blanks up to its end line,
    // and the scan stops at the first other byte.
    let length = run_end(rest.as_bytes(), 0, |byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'=' | b' ' | b'\t')
    });
    (length > 0 && rest[length..].starts_with(END)).then_some(start..start + length)
}

/// In escaped text the letter of `\n`, `\t` or `\r` joins the run after it.
fn after_escape_letter(bytes: &[u8], at: usize) -> usize {
    let escaped = at > 0 && bytes[at - 1] == b'\\' && matches!(bytes[at], b'n' | b't' | b'r');
    at + usize::from(escaped)
}

/// The characters after a well-known prefix.
fn prefixed_token(bytes: &[u8], at: usize, end: usize) -> Option<Range<usize>> {
    let from = after_escape_letter(bytes, at);
    let (prefix, least) = PREFIXES
        .iter()
        .find(|(prefix, _)| bytes[from..end].starts_with(prefix.as_bytes()))?;
    let start = from + prefix.len();
    let access_key = *prefix == "AKIA";
    let body_end = run_end(bytes, start, |byte| {
        if access_key {
            byte.is_ascii_uppercase() || byte.is_ascii_digit()
        } else {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
        }
    });
    (body_end - start >= *least).then_some(start..body_end)
}

/// A quote and the number of backslashes before it.
#[derive(Clone, Copy)]
struct Quote {
    byte: u8,
    depth: usize,
}

fn quote_at(bytes: &[u8], at: usize) -> Option<(Quote, usize)> {
    let quote = run_end(bytes, at, |byte| byte == b'\\');
    let byte = *bytes.get(quote).filter(|&&b| matches!(b, b'"' | b'\''))?;
    let depth = quote - at;
    Some((Quote { byte, depth }, quote + 1))
}

/// Where the value opened by `quote` ends: before its closing quote and that
/// quote's backslashes, however many lines on. A value that is never closed was
/// cut off, and all that follows belongs to it.
fn quoted_end(bytes: &[u8], start: usize, quote: Quote) -> usize {
    let mut backslashes = 0;
    let mut at = start;
    while let Some(&byte) = bytes.get(at) {
        // Fewer backslashes close an outer string. The same number, or that
        // plus whole escaped backslashes, closes this one.
        if byte == quote.byte
            && (backslashes < quote.depth || backslashes % (2 * quote.depth + 2) == quote.depth)
        {
            // A doubled quote stands for itself in SQL, CSV and YAML, in
            // escaped text with its backslashes each time.
            let twin = at + 1 + quote.depth;
            let doubled = backslashes >= quote.depth
                && bytes.get(twin) == Some(&byte)
                && bytes[at + 1..twin].iter().all(|&next| next == b'\\');
            if !doubled {
                return at - backslashes.min(quote.depth);
            }
            backslashes = 0;
            at = twin + 1;
            continue;
        }
        backslashes = if byte == b'\\' { backslashes + 1 } else { 0 };
        at += 1;
    }
    bytes.len()
}

/// Where the credential after a scheme word starts in `value`.
fn after_scheme(value: &str) -> Option<usize> {
    let bytes = value.as_bytes();
    HEADER_SCHEMES.iter().find_map(|scheme| {
        let head = bytes.get(..scheme.len())?;
        let start = run_end(bytes, scheme.len(), is_blank);
        (head.eq_ignore_ascii_case(scheme.as_bytes())
            && start > scheme.len()
            && start < bytes.len())
        .then_some(start)
    })
}

/// Whether a value after the name `run` is to be looked at, and if so whether it
/// is a header value. In escaped text the run may start with an escape's letter.
fn introduces(text: &str, at: usize, end: usize) -> Option<bool> {
    let name = |from: usize| text[from..end].trim_start_matches('-');
    let names = [name(at), name(after_escape_letter(text.as_bytes(), at))];
    if names.iter().any(|name| ends_in_name(name, HEADER)) {
        return Some(true);
    }
    names
        .iter()
        .any(|name| is_secret_name(name))
        .then_some(false)
}

/// The value that the name `text[at..end]` introduces, if it is a secret.
///
/// A quote behind `name=` or `name:` opens a value, unless what follows the
/// quote shows that it closes a string around the name, as in
/// `print("password: ", end="")`. After a quoted name, as in JSON, a quoted
/// value can start with any character. Literal and reference exceptions apply
/// to quoted values too.
///
/// Accepted limit: in plain text a quoted value that starts with white space, a
/// comma, a semicolon, a closing bracket or either quote is not recognised.
/// A second value may be missed when the masked value, the next name and its
/// scheme word have no white space between them, as in
/// `token=...;Authorization:Bearer"..."`.
fn named_value(text: &str, at: usize, end: usize, unquoted: &mut UnquotedText) -> Option<Found> {
    let header = introduces(text, at, end)?;
    let bytes = text.as_bytes();
    let flag = text[after_escape_letter(bytes, at)..end].starts_with("--");
    let mut start = value_start(bytes, end, flag)?;
    // `b"..."`, `f'...'`, `$'...'`: the letter belongs to the quoted value.
    if matches!(bytes.get(start), Some(b'b' | b'f' | b'r' | b'u' | b'$'))
        && matches!(bytes.get(start + 1), Some(b'"' | b'\''))
    {
        start += 1;
    }
    let mut after_header_scheme = false;
    if quote_at(bytes, start).is_none()
        && let Some(skip) = header.then(|| after_scheme(&text[start..])).flatten()
    {
        start += skip;
        after_header_scheme = true;
    }

    let value = if let Some((quote, inside)) = quote_at(bytes, start) {
        if quote_at(bytes, end).is_none() && closes_a_string(&text[inside..]) {
            return None;
        }
        let skip = header
            .then(|| after_scheme(&text[inside..]))
            .flatten()
            .unwrap_or(0);
        let secret = inside + skip;
        let close = quoted_end(bytes, secret, quote);
        let value = &text[secret..close];
        if value.is_empty() || is_kept(value) {
            return None;
        }
        secret..close
    } else {
        unquoted.secret(text, start, after_header_scheme)?
    };
    let resume = trailing_name(text, value.clone()).unwrap_or(value.end);
    Some(Found { value, resume })
}

/// Whether the quote before `rest` closes a string: nothing follows it, or
/// white space, a comma, a semicolon, a closing bracket or a quote does.
fn closes_a_string(rest: &str) -> bool {
    rest.chars()
        .next()
        .is_none_or(|next| next.is_whitespace() || ",;)]}>\"'".contains(next))
}

/// Delimiters used when classifying literal and program-text exceptions.
fn is_trailing(mark: char) -> bool {
    matches!(mark, ',' | ';' | '.' | '`' | ')' | ']' | '}' | '>')
}

/// Where the mark stands that makes the value from `start` program text, once
/// the byte at `at` shows that the mark stays a part of it: `::`, an opening
/// bracket, or a closing one with more of the value behind it.
fn program_mark(
    bytes: &[u8],
    start: usize,
    at: usize,
    closing: &mut Option<usize>,
) -> Option<usize> {
    match bytes[at] {
        b'(' | b'[' | b'{' | b'<' => Some(at),
        b':' if at > start && bytes[at - 1] == b':' => Some(at - 1),
        byte if is_trailing(char::from(byte)) => {
            if matches!(byte, b')' | b']' | b'}' | b'>') {
                *closing = Some(at);
            }
            None
        }
        _ => *closing,
    }
}

fn is_word(text: &str) -> bool {
    !text.is_empty() && text.chars().all(|c| c.is_alphabetic() || c == '_')
}

/// Reuse literal boundaries when another name occurs inside the same value.
#[derive(Default)]
struct UnquotedText {
    end: usize,
    last_backslash: Option<usize>,
    program_mark: Option<usize>,
}

impl UnquotedText {
    fn secret(
        &mut self,
        text: &str,
        start: usize,
        after_header_scheme: bool,
    ) -> Option<Range<usize>> {
        let bytes = text.as_bytes();
        if start >= self.end {
            let rest = &text[start..];
            let word = rest
                .split_once(|c: char| c.is_whitespace() || matches!(c, '"' | '\''))
                .map_or(rest, |(word, _)| word);
            let boundary = start + word.len();
            // Let the PEM rule consume an adjacent block from its header.
            let end = word
                .strip_suffix(PEM_BEGIN)
                .filter(|_| private_key_header_end(text, boundary).is_some())
                .map_or(boundary, |prefix| start + prefix.len());
            let value = &text[start..end];
            *self = Self {
                end,
                last_backslash: value.rfind('\\').map(|at| start + at),
                program_mark: None,
            };
        }

        let value = &text[start..self.end];
        let masked = match bytes.get(self.end) {
            Some(b'"' | b'\'') => value.trim_end_matches('\\'),
            _ => value,
        };
        // A variable-shaped `${...}` is a value even when its name is not a
        // reference. Keep its closing brace when checking the whole value.
        let braced_end = masked.strip_prefix("${").and_then(|rest| {
            let (name, tail) = rest.split_once('}')?;
            (!name.is_empty()
                && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                && tail.trim_end_matches(is_trailing).is_empty())
            .then_some(masked.len() - tail.len())
        });
        if braced_end.is_none() && self.last_backslash.is_none_or(|at| at < start) {
            if self.program_mark.is_some_and(|mark| start <= mark) {
                return None;
            }
            let mut closing = None;
            self.program_mark =
                (start..self.end).find_map(|at| program_mark(bytes, start, at, &mut closing));
            if self.program_mark.is_some()
                || (!after_header_scheme && is_word(value.trim_end_matches(is_trailing)))
            {
                return None;
            }
        }

        // The exceptions are about the whole value without its trailing marks.
        let literal = braced_end.map_or_else(
            || masked.trim_end_matches(is_trailing),
            |end| &masked[..end],
        );
        if masked.is_empty()
            || is_number(literal)
            || is_kept(literal)
            || (!after_header_scheme && value.chars().count() < LEAST_UNQUOTED)
        {
            return None;
        }
        Some(start..start + masked.len())
    }
}

/// Where a name stands at the end of a replaced value, when its own value may
/// follow, as in `token=x;password: y`, or in a quoted value that was opened by
/// what was the closing quote of an earlier string.
fn trailing_name(text: &str, value: Range<usize>) -> Option<usize> {
    let marks = ['=', ':', '"', '\'', '\\', ' ', '\t'];
    let mut head = text[value.clone()].trim_end_matches(marks);
    // In `name=f"`, the letter belongs to the value behind it.
    if let Some(before) = head.strip_suffix(['b', 'f', 'r', 'u', '$'])
        && before.ends_with(marks)
    {
        head = before.trim_end_matches(marks);
    }
    let name_start = |head: &str| {
        value.start
            + head
                .bytes()
                .rposition(|byte| !is_name_byte(byte))
                .map_or(0, |before| before + 1)
    };
    let at = name_start(head);
    let end = value.start + head.len();
    // The last word can be the scheme of a later Authorization header.
    let bytes = text.as_bytes();
    if let Some(credential) = after_scheme(&text[at..]).map(|skip| at + skip)
        && credential <= value.end
        && bytes[credential..value.end].iter().all(|&b| b == b'\\')
        && quote_at(bytes, credential).is_some()
    {
        let before = text[value.start..at].trim_end_matches(marks);
        let header_at = name_start(before);
        let header_end = value.start + before.len();
        if header_at < header_end && introduces(text, header_at, header_end) == Some(true) {
            let flag = text[after_escape_letter(bytes, header_at)..header_end].starts_with("--");
            if value_start(bytes, header_end, flag) == Some(at) {
                return Some(header_at);
            }
        }
    }
    (at < end && introduces(text, at, end).is_some()).then_some(at)
}

/// Where the value of a name that ends at `end` starts: after its closing quote
/// and `=`, `:` or `:=`, or after the blanks that follow a `--name`.
fn value_start(bytes: &[u8], end: usize, flag: bool) -> Option<usize> {
    let quoted = quote_at(bytes, end);
    let after_name = quoted.map_or(end, |(_, next)| next);
    // A quoted name is JSON or the like, which may break its lines here.
    let space = |from| match quoted {
        Some(_) => json_space_end(bytes, from),
        None => run_end(bytes, from, is_blank),
    };
    let mark = space(after_name);
    let start = match (bytes.get(mark)?, bytes.get(mark + 1)) {
        (b'=', Some(b'=' | b'>')) | (b':', Some(b':')) => return None,
        (b':', Some(b'=')) => mark + 2,
        (b'=' | b':', _) => mark + 1,
        (byte, _) if flag && quoted.is_none() && mark > end && *byte != b'-' => mark,
        _ => return None,
    };
    let value = space(start);
    if quoted.is_some() && quote_at(bytes, value).is_none() {
        return Some(run_end(bytes, start, is_blank));
    }
    Some(value)
}

/// The end of the white space at `from`, as itself or as the `\n`, `\r` and
/// `\t` of escaped text.
fn json_space_end(bytes: &[u8], from: usize) -> usize {
    let mut at = from;
    loop {
        at = run_end(bytes, at, |byte| byte.is_ascii_whitespace());
        let letter = run_end(bytes, at, |byte| byte == b'\\');
        if letter == at || !matches!(bytes.get(letter), Some(b'n' | b'r' | b't')) {
            return at;
        }
        at = letter + 1;
    }
}

fn is_number(value: &str) -> bool {
    value.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '-' | '+' | '.'))
        && value.parse::<f64>().is_ok()
}

/// A value that is no secret whatever its name, quoted or not: `true`, `false`,
/// `null`, a `$NAME` reference or what is already redacted.
fn is_kept(value: &str) -> bool {
    let literal = ["true", "false", "null"]
        .iter()
        .any(|word| value.eq_ignore_ascii_case(word));
    literal || value == REDACTED || is_reference(value)
}

/// `$NAME` or `${NAME}`, using ASCII capitals, digits and underscores, with a
/// capital or underscore first.
fn is_reference(value: &str) -> bool {
    let Some(name) = value.strip_prefix('$') else {
        return false;
    };
    let name = name
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'))
        .unwrap_or(name);
    name.starts_with(|c: char| c.is_ascii_uppercase() || c == '_')
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

#[cfg(test)]
mod tests;
