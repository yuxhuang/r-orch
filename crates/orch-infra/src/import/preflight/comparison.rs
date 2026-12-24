//! Compare bounded content without imposing Value's numeric range on ignored fields.
use crate::import::memory::ByteRadix;
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::{Value, value::RawValue};
use std::{borrow::Cow, fmt};

/// A YAML-only ignored key cannot be represented in any JSON index entry.
///
/// Beside the view and its hash it carries the nodes the document was counted at, which
/// bound what comparing it with an index entry allocates, and the guard that keeps the
/// view on the selected ledger for as long as it lives.
#[allow(dead_code, reason = "the last field is held for its Drop")]
pub(super) struct DocumentContent(
    pub(super) Option<Box<RawValue>>,
    pub(super) String,
    pub(super) u64,
    pub(super) Option<crate::import::memory::Reservation>,
);

impl DocumentContent {
    pub(super) fn matches(&self, index: &RawValue) -> bool {
        self.0.as_deref().is_some_and(|file| same_json(file, index))
    }
}

type Member<'a> = (Cow<'a, str>, &'a RawValue);

// RawValue already checks JSON token syntax. Decode only the escapes with
// serde_json so its growable scratch never holds a second copy of a long name
// or scalar. The destination has room for the raw body and never grows.
fn string_value(raw: &str) -> Option<Cow<'_, str>> {
    let body = raw.strip_prefix('"')?.strip_suffix('"')?;
    if !body.contains('\\') {
        return Some(Cow::Borrowed(body));
    }

    let mut decoded = String::with_capacity(body.len());
    let mut rest = body;
    while let Some((plain, escape)) = rest.split_once('\\') {
        decoded.push_str(plain);
        let len = match escape.as_bytes() {
            [
                b'u',
                b'd' | b'D',
                b'8'..=b'9' | b'a'..=b'b' | b'A'..=b'B',
                ..,
            ] => 11,
            [b'u', ..] => 5,
            _ => 1,
        };
        let mut quoted = [b'"'; 14];
        quoted[1] = b'\\';
        quoted[2..2 + len].copy_from_slice(escape.as_bytes().get(..len)?);
        decoded.push(serde_json::from_slice::<char>(&quoted[..3 + len]).ok()?);
        rest = escape.get(len..)?;
    }
    decoded.push_str(rest);
    Some(Cow::Owned(decoded))
}

fn object_members(json: &str) -> Option<Vec<Member<'_>>> {
    struct Object;

    impl<'de> Visitor<'de> for Object {
        type Value = Option<Vec<Member<'de>>>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut members = Vec::new();
            while let Some((name, value)) = map.next_entry::<&RawValue, &RawValue>()? {
                let Some(name) = string_value(name.get()) else {
                    return Ok(None);
                };
                // Grow from one slot so nested singletons don't retain a
                // four-slot minimum at each level.
                if members.len() == members.capacity() {
                    members.reserve_exact(members.len().max(1));
                }
                members.push((name, value));
            }
            Ok(Some(members))
        }
    }

    let mut parser = serde_json::Deserializer::from_str(json);
    let mut members = parser.deserialize_map(Object).ok()??;
    parser.end().ok()?;
    drop(parser);
    if members.len() < 2 {
        return Some(members);
    }

    // The map kept the last value for each decoded name. Reverse before the
    // stable radix pass so the first member of each equal-key group is that value.
    members.reverse();
    ByteRadix::sort(&mut members, |(name, _)| name.as_bytes());
    members.dedup_by(|a, b| a.0 == b.0);
    Some(members)
}

// Both documents passed the depth/node budgets before this comparison. All JSON
// parsing stays with serde_json. Collections compare structurally; scalar Value
// equality is unchanged, except opaque ignored numbers compare by their lexemes.
fn same_json(a: &RawValue, b: &RawValue) -> bool {
    let (a, b) = (a.get().trim(), b.get().trim());
    if a.starts_with('{') || b.starts_with('{') {
        if !(a.starts_with('{') && b.starts_with('{')) {
            return false;
        }
        let (Some(a), Some(b)) = (object_members(a), object_members(b)) else {
            return false;
        };
        return a.len() == b.len()
            && a.iter().zip(&b).all(|((key, value), (other_key, other))| {
                key == other_key && same_json(value, other)
            });
    }
    if a.starts_with('[') || b.starts_with('[') {
        if !(a.starts_with('[') && b.starts_with('[')) {
            return false;
        }
        let (Ok(a), Ok(b)) = (
            serde_json::from_str::<Vec<&RawValue>>(a),
            serde_json::from_str::<Vec<&RawValue>>(b),
        ) else {
            return false;
        };
        return a.len() == b.len() && a.iter().zip(&b).all(|(a, b)| same_json(a, b));
    }
    if a.starts_with('"') || b.starts_with('"') {
        return match (string_value(a), string_value(b)) {
            (Some(a), Some(b)) => a == b,
            _ => a == b,
        };
    }
    match (
        serde_json::from_str::<Value>(a),
        serde_json::from_str::<Value>(b),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_equivalent(a: &str, b: &str, expected: bool) {
        let a: &RawValue = serde_json::from_str(a).unwrap();
        let b: &RawValue = serde_json::from_str(b).unwrap();
        assert_eq!(same_json(a, b), expected, "{a} vs {b}");
        assert_eq!(same_json(b, a), expected, "{b} vs {a}");
    }

    #[test]
    fn object_names_compare_by_decoded_bytes_and_last_member_wins() {
        assert_equivalent(
            r#"{"x":0,"":{"b":2,"a":1},"\u0078":1,"é":2,"x":3,"\u0000":4,"xy":5}"#,
            r#"{"xy":5,"x":3,"\u0000":4,"\u00e9":2,"":{"a":1,"b":2}}"#,
            true,
        );
        assert_equivalent(r#"{"x":0,"\u0078":1,"x":2}"#, r#"{"x":1}"#, false);
        assert_equivalent(r#"{"x":0,"\u0078":1}"#, r#"{"x":1,"y":0}"#, false);
        assert_equivalent(r#"{"x":0}"#, r#"{"xy":0}"#, false);
        assert_equivalent(r#"{"\uD83D\uDE00":0,"😀":1}"#, r#"{"😀":1}"#, true);
    }

    #[test]
    fn collections_preserve_raw_numbers_and_array_order() {
        assert_equivalent(
            r#"{"a":[0,{"n":1e999,"s":"\u0061"}],"b":1.0}"#,
            r#"{"b":1e0,"a":[0,{"s":"a","n":1e999}]}"#,
            true,
        );
        assert_equivalent(r#"{"a":[{"n":1e999}]}"#, r#"{"a":[{"n":1E999}]}"#, false);
        assert_equivalent(r#"{"a":[0,{}]}"#, r#"{"a":[{},0]}"#, false);
        assert_equivalent(r#"{"a":{}}"#, r#"{"a":[]}"#, false);
        assert_equivalent(r#"{"a":1}"#, r#"{"a":"1"}"#, false);
    }

    #[test]
    fn long_escaped_strings_share_the_raw_body_budget() {
        let prefix = "x".repeat(65_537);
        let suffix = "y".repeat(65_537);
        let escaped = format!(r#""{prefix}\uD83D\uDE00\n\t\/\\\"{suffix}""#);
        let decoded = format!("{prefix}😀\n\t/\\\"{suffix}");
        let plain = serde_json::to_string(&decoded).unwrap();
        let raw: &RawValue = serde_json::from_str(&escaped).unwrap();
        let Some(Cow::Owned(owned)) = string_value(raw.get()) else {
            panic!("escaped string did not decode");
        };
        assert_eq!(owned, decoded);
        assert_eq!(owned.capacity(), escaped.len() - 2);
        assert_equivalent(&escaped, &plain, true);
        assert_equivalent(
            &format!("{{{escaped}:0,{plain}:[1]}}"),
            &format!("{{{plain}:[1]}}"),
            true,
        );
    }

    #[test]
    fn object_slots_follow_occurrences_including_retained_duplicate_capacity() {
        assert_eq!(object_members("{}").unwrap().capacity(), 0);
        let mut left = "0".to_owned();
        let mut right = "0".to_owned();
        for _ in 0..32 {
            left = format!(r#"{{"x":{left}}}"#);
            right = format!(r#"{{"\u0078":{right}}}"#);
            assert_eq!(object_members(&left).unwrap().capacity(), 1);
            assert_eq!(object_members(&right).unwrap().capacity(), 1);
        }
        assert_equivalent(&left, &right, true);
        let repeated = format!("{{{}\"x\":1}}", r#""x":0,"#.repeat(8));
        let members = object_members(&repeated).unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members.capacity(), 16);
        assert_eq!(members[0].1.get(), "1");
    }

    #[test]
    fn objects_with_a_name_that_does_not_decode_do_not_match() {
        assert_equivalent(r#"{"\uD800":0}"#, r#"{"\uD800":0}"#, false);
        assert_equivalent(r#"{"x":{"\uD800":0},"x":1}"#, r#"{"x":1}"#, true);
    }
}
