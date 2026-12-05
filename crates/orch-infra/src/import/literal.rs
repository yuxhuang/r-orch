//! Literal JSON values for the import boundaries.
//!
//! With serde_json's `raw_value` feature, `Value`'s own `Deserialize` treats an
//! object whose first key is the crate's private raw-value token as a request to
//! re-parse its string member as a new document, with fresh depth and size
//! accounting. The structural check in `document` counts only the syntax in front
//! of it, so imported documents must not reach that branch. This visitor builds
//! the same `Value`s from the same visits, but reads every object key as an
//! ordinary string: the token is data like any other member name, and its value
//! follows the rules of any other member value.
//!
//! Recursion into children is bounded exactly as before: `check_json` caps the
//! nesting depth at 64 before any decode, and the reader's own limit is 128.
use serde::Deserialize;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Number, Value};
use std::fmt;

/// A `Value` decoded without the raw-token dispatch. Use for untrusted JSON.
pub(crate) struct Literal(pub(crate) Value);

impl<'de> Deserialize<'de> for Literal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(LiteralVisitor).map(Literal)
    }
}

struct LiteralVisitor;

impl<'de> Visitor<'de> for LiteralVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_i128<E: de::Error>(self, value: i128) -> Result<Value, E> {
        Number::deserialize(de::value::I128Deserializer::new(value)).map(Value::Number)
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::Number(value.into()))
    }

    fn visit_u128<E: de::Error>(self, value: u128) -> Result<Value, E> {
        Number::deserialize(de::value::U128Deserializer::new(value)).map(Value::Number)
    }

    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(Number::from_f64(value).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_none<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        Literal::deserialize(deserializer).map(|literal| literal.0)
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut items = Vec::new();
        while let Some(Literal(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(Value::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        // Keys are read as plain strings, never classified. A repeated key keeps
        // the last value, as in `Value`.
        let mut object = Map::new();
        while let Some((key, Literal(value))) = map.next_entry::<String, Literal>()? {
            object.insert(key, value);
        }
        Ok(Value::Object(object))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TOKEN: &str = "$serde_json::private::RawValue";

    fn literal(text: &str) -> Result<Value, serde_json::Error> {
        serde_json::from_str::<Literal>(text).map(|literal| literal.0)
    }

    #[test]
    fn the_reserved_key_is_an_ordinary_member_whose_string_stays_a_string() {
        // Text that looks like JSON is not decoded a second time.
        for text in ["[1]", "{\"a\":2}", "0", "hello", ""] {
            let input = json!({ TOKEN: text }).to_string();
            assert_eq!(literal(&input).unwrap(), json!({ TOKEN: text }), "{input}");
        }
    }

    #[test]
    fn the_reserved_key_takes_any_value_and_any_position() {
        for value in [json!(5), json!(null), json!([1, 2]), json!({"a": "b"})] {
            let input = json!({ TOKEN: value }).to_string();
            assert_eq!(literal(&input).unwrap(), json!({ TOKEN: value }), "{input}");
        }
        let input = format!("{{\"first\":1,\"{TOKEN}\":\"[1]\",\"last\":2}}");
        assert_eq!(
            literal(&input).unwrap(),
            json!({"first": 1, TOKEN: "[1]", "last": 2})
        );
        // Siblings are kept rather than failing the containing document.
        let input = format!("{{\"{TOKEN}\":\"[1]\",\"b\":2}}");
        assert_eq!(literal(&input).unwrap(), json!({TOKEN: "[1]", "b": 2}));
    }

    #[test]
    fn an_escaped_spelling_of_the_reserved_key_is_the_same_ordinary_key() {
        let escaped = TOKEN.replace('$', "\\u0024");
        let input = format!("{{\"{escaped}\":\"[1]\"}}");
        assert_eq!(literal(&input).unwrap(), json!({TOKEN: "[1]"}));
    }

    #[test]
    fn nested_reserved_keys_stay_literal_at_every_depth() {
        let input = format!("{{\"a\":[{{\"{TOKEN}\":\"x\"}}],\"b\":{{\"{TOKEN}\":\"y\"}}}}");
        assert_eq!(
            literal(&input).unwrap(),
            json!({"a": [{TOKEN: "x"}], "b": {TOKEN: "y"}})
        );
    }

    #[test]
    fn ordinary_documents_decode_as_value_does() {
        for input in [
            "null",
            "true",
            "false",
            "0",
            "-1",
            "18446744073709551615",
            "1.5",
            "1e400",
            "\"text\"",
            "[]",
            "{}",
            "[1,[2,{\"a\":null}],\"x\"]",
            "{\"b\":1,\"a\":2,\"b\":3}",
            "{\"k\":{\"k\":{\"k\":[]}}}",
        ] {
            let expected = serde_json::from_str::<Value>(input).map_err(|e| e.to_string());
            let actual = literal(input).map_err(|e| e.to_string());
            assert_eq!(actual, expected, "{input}");
        }
    }

    #[test]
    fn syntax_errors_are_still_errors() {
        for input in ["", "{", "[1,]", "{\"a\"}", "{\"a\":1,}", "tru", "[1] 2"] {
            assert!(literal(input).is_err(), "{input}");
        }
    }
}
