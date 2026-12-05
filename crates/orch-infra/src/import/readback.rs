//! Refusal of an event that storage would not read back as the source value (E37).
//!
//! Import decodes `data` literally (`literal`), but the stored-event readers in
//! `sqlite::events` decode it as `serde_json::Value`. With `raw_value`, `Value`
//! treats an object whose first key is the crate's reserved token as a request to
//! re-parse its string member as a new document. A row holding such an object
//! therefore reads back as another value, or does not read back at all. The owner
//! chose to refuse these events at import rather than store them.
//!
//! The decision is a pure function of the decoded event, made where the line is
//! decoded, so the check run by a dry run, an import and a resume (all of which
//! open the same `EventStream` over the same authenticated bytes) is the same
//! one and is made before any batch is formed or written.
//!
//! It follows the stored form. The event is encoded as the writer encodes it
//! (`EncodedEvent::encode`, with the writer's byte bound), and that text is parsed
//! once by the readers' own `serde_json` parser, in lockstep with the event:
//! every token the parser produces is compared with the node the event holds at
//! that place. The text is exactly what each reader parses:
//! - inline (at most `INLINE_TEXT_MAX_BYTES`): `load_payload` parses the whole
//!   payload as `Value` and requires an object, and `decode_all` parses it as
//!   `RunEvent`;
//! - blob (larger): `load_payload` parses only the constant reference and returns
//!   the blob bytes unparsed, and `decode_all` parses them as `RunEvent`.
//!
//! No second tree is built and no map is searched, so the check adds no hash-table
//! work (literal linear work, escalation 38): it makes four passes over the event
//! (guard, count, write, compare) and one parse of its encoding. Numbers are
//! compared as the readers build them: the parser's own `visit_i64`, `visit_u64`
//! and `visit_f64` calls become the same `Number` a `Value` holds and are compared
//! with `Number` equality, so a float whose shortest text parses back to another
//! `f64` is refused, not argued.
//!
//! Why one comparison stands for both readers. Both read the encoded text, and
//! the comparison reads it with the same parser, grammar and recursion limit.
//! The encoding is the serializer's output for an event that `Literal` has already
//! decoded: `data` has unique keys in one retained order, and the serializer
//! writes each object's members in that order (`preserve_order`), while a reader
//! inserts them in text order. So the n-th member of every object in the text is
//! the n-th member of the event's object, and positional comparison gives the same
//! verdict as comparing the two objects as maps. That is a statement about this
//! serializer's output, not a general object-equality test. The root is the three
//! fields of `RunEvent` in the serializer's order (destructured without `..` so a
//! new field cannot be skipped). When the comparison accepts, the text is one
//! well-formed JSON document that starts with `{` and whose first key is
//! `timestamp`; the reserved-key walk has excluded every nested first key, so the
//! inline reader's whole-payload `Value` parse reads the same tokens, builds
//! nothing different and succeeds with an object. The walk is the only way the
//! readers reach the re-parse branch, so the comparison never runs it; an object
//! that has the token first cannot read back unchanged: it either fails (value not
//! a string, invalid document, further members) or is replaced by the parsed text,
//! and a document cannot contain its own escaped text, so the result is never
//! equal to the source value.
//!
//! Hand-rolled comparison: no maintained crate compares a parse with an in-memory
//! tree without building the tree, and a built tree needs the map insertions the
//! literal-work rule forbids here (R116, escalation 38). The old whole-tree
//! comparison is kept under `cfg(test)` as the oracle the tests compare against.
//!
//! Heap per call, besides the event the caller owns (escalation 38): one buffer of
//! exactly the encoded length (a counting pass fixes it, so nothing grows or is
//! copied), `serde_json`'s string scratch while it parses (see `transient_bound`),
//! and one error value on refusal. The comparison itself allocates nothing.
use super::document::Refusal;
use orch_domain::RunEvent;
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Number, Value};
use std::convert::Infallible;
use std::fmt;
use std::io::{self, Write};

/// The key `serde_json` reserves for `raw_value` (`serde_json::raw::TOKEN`).
const RESERVED_KEY: &str = "$serde_json::private::RawValue";

/// The writer's bound on one encoded event (`import_batch`, `EncodedEvent::encode`).
const ENCODED_LIMIT: usize = 1_048_576;

/// Heap charged for the one error value a refusal can create (a boxed error and
/// its short message).
const ERROR_BYTES: usize = 1_024;

/// The rule name of the refusal; it is not a gap and ends the import check.
pub(crate) const RULE: &str = "event_readback";

/// The refusal for the event on physical line `line`. It names the line, which is
/// a position in the file, and nothing from the event.
pub(super) fn refusal(line: u64) -> Refusal {
    Refusal {
        rule: RULE,
        limit: 0,
        observed: line,
        detail: "an event line would not read back from storage as the source value".into(),
    }
}

/// Upper bound on the heap `reads_back` holds at once for an event read from a
/// line of `line_bytes` bytes, not counting the event itself, allocator rounding
/// or stack: the exact encoded buffer (at most the writer's bound), the parser's
/// escape scratch and one error value.
///
/// The scratch holds one decoded string at a time, and no decoded string is
/// longer than the line it came from or the encoded text. `Vec` growth takes the
/// larger of doubling and the need, so the old and new blocks together stay below
/// three times the longest string (inference from the documented amortized growth
/// of `Vec`; the standard library source is not read here).
pub(super) const fn transient_bound(line_bytes: usize) -> usize {
    let longest = if line_bytes < ENCODED_LIMIT {
        line_bytes
    } else {
        ENCODED_LIMIT
    };
    ENCODED_LIMIT + 3 * longest + ERROR_BYTES
}

/// Operation counters, so tests can assert the work of one call.
#[cfg(test)]
mod probe {
    use std::cell::Cell;
    #[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
    pub(super) struct Counts {
        pub(super) guard_visits: u64,
        pub(super) guard_key_compares: u64,
        pub(super) seed_visits: u64,
        pub(super) seed_key_compares: u64,
        pub(super) seed_container_ends: u64,
    }
    thread_local! {
        pub(super) static COUNTS: Cell<Counts> = const { Cell::new(Counts {
            guard_visits: 0, guard_key_compares: 0, seed_visits: 0,
            seed_key_compares: 0, seed_container_ends: 0,
        }) };
    }
}
#[cfg(test)]
macro_rules! tick {
    ($field:ident) => {
        probe::COUNTS.with(|cell| {
            let mut counts = cell.get();
            counts.$field += 1;
            cell.set(counts);
        })
    };
}
#[cfg(not(test))]
macro_rules! tick {
    ($field:ident) => {};
}

/// True when storage would return exactly `event` for the row the importer writes.
///
/// Work is linear in the event and adds no hash-table operation: a walk of
/// `data`, two serializations of it into at most `ENCODED_LIMIT` bytes (the first
/// only counts), and one parse of the result compared token by token. `event`
/// comes from a line that passed `check_json` (nesting at most 64), which bounds
/// every recursion here.
pub(super) fn reads_back(event: &RunEvent) -> bool {
    if has_reserved_first_key(&event.data) {
        return false;
    }
    let Some(stored) = encode(event) else {
        return false;
    };
    lockstep(&stored, event)
}

/// Whether any object under `value` begins, in iteration (and so encoding) order,
/// with the reserved key.
fn has_reserved_first_key(value: &Value) -> bool {
    tick!(guard_visits);
    match value {
        Value::Object(map) => {
            map.keys().next().is_some_and(|key| {
                tick!(guard_key_compares);
                key.as_str() == RESERVED_KEY
            }) || map.values().any(has_reserved_first_key)
        }
        Value::Array(items) => items.iter().any(has_reserved_first_key),
        _ => false,
    }
}

/// The text the writer stores for the event, or `None` past its bound. The same
/// `to_writer` call as `EncodedEvent::encode`, with no fresh parse. A first pass
/// only counts, so the buffer is allocated once at its final size and the second
/// pass cannot grow it.
fn encode(event: &RunEvent) -> Option<String> {
    struct Counting(usize);
    impl Write for Counting {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .filter(|total| *total <= ENCODED_LIMIT)
                .ok_or(io::ErrorKind::WriteZero)?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    /// Writes into capacity reserved up front and never reallocates.
    struct Fixed(Vec<u8>);
    impl Write for Fixed {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            if bytes.len() > self.0.capacity() - self.0.len() {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut counted = Counting(0);
    serde_json::to_writer(&mut counted, event).ok()?;
    let mut out = Fixed(Vec::new());
    out.0.try_reserve_exact(counted.0).ok()?;
    serde_json::to_writer(&mut out, event).ok()?;
    if out.0.len() != counted.0 {
        return None;
    }
    String::from_utf8(out.0).ok()
}

/// Parses `stored` once and checks every token against `event`, then that nothing
/// follows. A mismatch is an error that ends the parse; nothing is accepted on a
/// prefix.
fn lockstep(stored: &str, event: &RunEvent) -> bool {
    let mut parser = serde_json::Deserializer::from_str(stored);
    Root(event).deserialize(&mut parser).is_ok() && parser.end().is_ok()
}

fn mismatch<E: de::Error>() -> E {
    E::custom("the stored text differs from the event")
}

/// The event's own three fields in the serializer's order. Destructured without
/// `..`, so a field added to `RunEvent` fails to compile here until it is read.
struct Root<'a>(&'a RunEvent);

impl<'de> DeserializeSeed<'de> for Root<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for Root<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("the stored event")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let RunEvent {
            timestamp,
            event_type,
            data,
        } = self.0;
        tick!(seed_visits);
        field(&mut map, "timestamp", Text(timestamp))?;
        field(&mut map, "type", Text(event_type.as_str()))?;
        field(&mut map, "data", Expect(data))?;
        end_of_map(map)
    }
}

/// The next member must be `name` with a value that `value` accepts.
fn field<'de, A: MapAccess<'de>>(
    map: &mut A,
    name: &str,
    value: impl DeserializeSeed<'de, Value = ()>,
) -> Result<(), A::Error> {
    if map.next_key_seed(Key(name))?.is_none() {
        return Err(mismatch());
    }
    map.next_value_seed(value)
}

/// No member may remain.
fn end_of_map<'de, A: MapAccess<'de>>(mut map: A) -> Result<(), A::Error> {
    tick!(seed_container_ends);
    match map.next_key_seed(Nothing)? {
        None => Ok(()),
        Some(never) => match never {},
    }
}

/// A seed that accepts no further element or member; it fails without reading.
struct Nothing;

impl<'de> DeserializeSeed<'de> for Nothing {
    type Value = Infallible;
    fn deserialize<D: de::Deserializer<'de>>(self, _: D) -> Result<Infallible, D::Error> {
        Err(mismatch())
    }
}

/// A string value equal to the expected text, however the input spells it.
struct Text<'a>(&'a str);

impl<'de> DeserializeSeed<'de> for Text<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Text<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("the stored string")
    }
    // The parser calls this for text that needed unescaping and, through the
    // default `visit_borrowed_str`, for text it can borrow.
    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        tick!(seed_visits);
        if value == self.0 {
            Ok(())
        } else {
            Err(mismatch())
        }
    }
}

/// An object key equal to the expected key.
struct Key<'a>(&'a str);

impl<'de> DeserializeSeed<'de> for Key<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for Key<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("the stored key")
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        tick!(seed_key_compares);
        if value == self.0 {
            Ok(())
        } else {
            Err(mismatch())
        }
    }
}

/// The node of the event that the next token must be.
#[derive(Clone, Copy)]
struct Expect<'a>(&'a Value);

impl<'de> DeserializeSeed<'de> for Expect<'_> {
    type Value = ();
    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl Expect<'_> {
    /// A scalar the parser produced, as the `Value` the readers would build for
    /// it, against the expected scalar. A container never equals a scalar.
    fn scalar<E: de::Error>(self, found: Value) -> Result<(), E> {
        tick!(seed_visits);
        let equal = match (self.0, &found) {
            (Value::Null, Value::Null) => true,
            (Value::Bool(expected), Value::Bool(found)) => expected == found,
            (Value::Number(expected), Value::Number(found)) => expected == found,
            _ => false,
        };
        if equal { Ok(()) } else { Err(mismatch()) }
    }
}

// The callbacks are those `Value`'s own visitor implements for what the parser
// produces from text (`serde_json` `value/de.rs`); an integer wider than 64 bits
// arrives as an `f64`, as in the readers. Anything else is refused.
impl<'de> Visitor<'de> for Expect<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("the stored value")
    }
    fn visit_bool<E: de::Error>(self, value: bool) -> Result<(), E> {
        self.scalar(Value::Bool(value))
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<(), E> {
        self.scalar(Value::Number(value.into()))
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<(), E> {
        self.scalar(Value::Number(value.into()))
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> Result<(), E> {
        self.scalar(Number::from_f64(value).map_or(Value::Null, Value::Number))
    }
    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        self.scalar(Value::Null)
    }
    fn visit_none<E: de::Error>(self) -> Result<(), E> {
        self.scalar(Value::Null)
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<(), E> {
        tick!(seed_visits);
        match self.0 {
            Value::String(expected) if expected == value => Ok(()),
            _ => Err(mismatch()),
        }
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        tick!(seed_visits);
        let Value::Array(items) = self.0 else {
            return Err(mismatch());
        };
        for item in items {
            if seq.next_element_seed(Expect(item))?.is_none() {
                return Err(mismatch());
            }
        }
        tick!(seed_container_ends);
        match seq.next_element_seed(Nothing)? {
            None => Ok(()),
            Some(never) => match never {},
        }
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        tick!(seed_visits);
        let Value::Object(members) = self.0 else {
            return Err(mismatch());
        };
        // One forward pass over the retained order: the serializer wrote the
        // members in it, so the n-th member of the text is the n-th of the map.
        for (key, value) in members {
            field(&mut map, key, Expect(value))?;
        }
        end_of_map(map)
    }
}

// ==== tests ====
#[cfg(test)]
mod tests {
    use super::probe::{COUNTS, Counts};
    use super::*;
    use crate::import::event::Decode;
    use orch_domain::RunEventType;
    use serde_json::{Map, json};

    fn event(data: Value) -> RunEvent {
        RunEvent {
            timestamp: "t".into(),
            event_type: RunEventType::Done,
            data,
        }
    }

    /// The event the importer would hold for a source line whose `data` is the
    /// given JSON text: decoded by the real `Decode`, so duplicate keys, escapes
    /// and numbers arrive exactly as they do in an import.
    fn decoded(data: &str) -> RunEvent {
        let line = format!(r#"{{"timestamp":"t","type":"done","data":{data}}}"#);
        <RunEvent as Decode>::decode(line.as_bytes()).expect("the line decodes")
    }

    // The frozen E37 decision, kept as the oracle: two readers' own calls on the
    // writer's text, with a whole second tree and a whole-tree comparison.
    fn oracle_encode(event: &RunEvent) -> Option<String> {
        struct Bounded(Vec<u8>);
        impl Write for Bounded {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                if self.0.len() + bytes.len() > ENCODED_LIMIT {
                    return Err(io::Error::other("event exceeds the encoded bound"));
                }
                self.0.try_reserve(bytes.len()).map_err(io::Error::other)?;
                self.0.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut out = Bounded(Vec::new());
        serde_json::to_writer(&mut out, event).ok()?;
        String::from_utf8(out.0).ok()
    }

    fn reads_back_oracle(event: &RunEvent) -> bool {
        if has_reserved_first_key(&event.data) {
            return false;
        }
        let Some(stored) = oracle_encode(event) else {
            return false;
        };
        if stored.len() <= crate::blob::INLINE_TEXT_MAX_BYTES
            && !matches!(serde_json::from_str::<Value>(&stored), Ok(Value::Object(_)))
        {
            return false;
        }
        serde_json::from_str::<RunEvent>(&stored).is_ok_and(|back| back == *event)
    }

    /// The decision, which must equal the oracle's.
    fn agree(event: &RunEvent) -> bool {
        let decision = reads_back(event);
        assert_eq!(
            decision,
            reads_back_oracle(event),
            "decision differs from the oracle for {:.200}",
            format!("{event:?}")
        );
        decision
    }

    fn counted(event: &RunEvent) -> (bool, Counts) {
        COUNTS.with(|cell| cell.set(Counts::default()));
        let decision = reads_back(event);
        (decision, COUNTS.with(|cell| cell.get()))
    }

    /// `(n, M, O, A)`: nodes of `data` (containers included), object members,
    /// objects and arrays.
    fn shape(value: &Value) -> (u64, u64, u64, u64) {
        match value {
            Value::Array(items) => items.iter().map(shape).fold((1, 0, 0, 1), |a, s| {
                (a.0 + s.0, a.1 + s.1, a.2 + s.2, a.3 + s.3)
            }),
            Value::Object(map) => map
                .values()
                .map(shape)
                .fold((1, map.len() as u64, 1, 0), |a, s| {
                    (a.0 + s.0, a.1 + s.1, a.2 + s.2, a.3 + s.3)
                }),
            _ => (1, 0, 0, 0),
        }
    }

    #[test]
    fn ordinary_data_of_every_shape_reads_back() {
        for data in [
            json!(null),
            json!("a string"),
            json!(7),
            json!([1, "two", [3.5, {"k": null}]]),
            json!({"a": {"b": [true, false]}, "c": "d"}),
            // The token as a member that is not first is an ordinary key.
            json!({"k": "v", RESERVED_KEY: "[1]"}),
            json!([{"k": 1, RESERVED_KEY: 7}]),
            // As a string, and as text inside one, it is only text.
            json!(RESERVED_KEY),
            json!({"k": format!("{{\"{RESERVED_KEY}\":\"[1]\"}}")}),
            // Empty and single-member containers.
            json!({}),
            json!([]),
            json!({"": {}}),
            json!({"only": 1}),
            json!([[], {}, [[]], [{}]]),
        ] {
            assert!(agree(&event(data.clone())), "{data}");
        }
    }

    #[test]
    fn an_object_that_begins_with_the_reserved_key_is_refused_wherever_it_is() {
        for data in [
            json!({ RESERVED_KEY: "[1]" }),
            json!({ RESERVED_KEY: 7, "k": "v" }),
            json!({ RESERVED_KEY: {"k": 1} }),
            json!([1, { RESERVED_KEY: "null" }]),
            json!({"k": [{"j": {RESERVED_KEY: "\"x\""}}]}),
        ] {
            assert!(!agree(&event(data.clone())), "{data}");
        }
        // Spelled with an escape in the source, the decoded key is still the token.
        let token_escaped = r"$serde_json::private::RawValue";
        for source in [
            format!(r#"{{"{token_escaped}":"[1]"}}"#),
            format!(r#"[0,{{"{token_escaped}":"not json"}}]"#),
            format!(r#"{{"a":{{"b":[{{"{token_escaped}":7,"c":1}}]}}}}"#),
            // A repeated first key keeps its first position, so the token stays first.
            format!(r#"{{"{token_escaped}":"[1]","k":1,"{token_escaped}":"[2]"}}"#),
        ] {
            assert!(!agree(&decoded(&source)), "{source}");
        }
    }

    #[test]
    fn a_token_that_is_not_first_or_not_a_key_is_data() {
        let token = r"$serde_json::private::RawValue";
        for source in [
            format!(r#"{{"k":1,"{token}":"[1]"}}"#),
            // Repeating an earlier key updates it in place; the token never moves first.
            format!(r#"{{"k":1,"{token}":"[1]","k":2}}"#),
            format!(r#"["{token}"]"#),
            format!(r#"{{"k":"{{\"{token}\":\"[1]\"}}"}}"#),
            // The other private token is an ordinary key without arbitrary_precision.
            r#"{"$serde_json::private::Number":"1"}"#.to_string(),
        ] {
            assert!(agree(&decoded(&source)), "{source}");
        }
    }

    #[test]
    fn duplicate_keys_keep_their_first_position_and_last_value() {
        let event = decoded(r#"{"a":1,"b":2,"a":3}"#);
        assert_eq!(event.data, json!({"a": 3, "b": 2}));
        assert!(
            encode(&event)
                .unwrap()
                .ends_with(r#""data":{"a":3,"b":2}}"#)
        );
        assert!(agree(&event));
        let nested = decoded(r#"{"b":{"y":1,"x":2,"y":3},"a":[{"k":null,"k":0}],"b":9}"#);
        assert!(agree(&nested));
        assert!(agree(&decoded(r#"{"b":{"y":1,"x":2},"a":[{"k":null}]}"#)));
    }

    #[test]
    fn keys_and_strings_are_compared_decoded_whatever_the_escapes() {
        let mut members = Map::new();
        for key in [
            "plain",
            "q\"uote",
            "back\\slash",
            "new\nline",
            "nul\u{0}byte",
            "é",
            "😀",
            "\u{7f}",
            "",
        ] {
            members.insert(key.to_string(), json!(key));
        }
        assert!(agree(&event(Value::Object(members))));
        // Sources that spell one text two ways decode to one event.
        assert!(agree(&decoded(r#"{"a\n":"😀é\u0000"}"#)));
        let mut odd = event(json!("s\"\\\n\u{0}é😀"));
        odd.timestamp = "t\"\\\n\u{0}é😀".into();
        assert!(agree(&odd));
    }

    #[test]
    fn every_event_type_reads_back_under_its_stored_name() {
        for event_type in RunEventType::ALL {
            let event = RunEvent {
                timestamp: "2026-01-01T00:00:00Z".into(),
                event_type,
                data: json!({"k": [1]}),
            };
            assert_eq!(
                serde_json::to_string(&event_type).unwrap(),
                format!("\"{}\"", event_type.as_str())
            );
            assert!(agree(&event), "{}", event_type.as_str());
        }
    }

    #[test]
    fn a_float_that_does_not_read_back_to_itself_is_refused() {
        // Without `float_roundtrip` the readers parse the writer's shortest text
        // to another `f64`; the comparison must see that through the parser's own
        // number callbacks. This is the maintained form of the private probe that
        // distinguished a comparison from a bare parse.
        let drifting = decoded("1.0715660391465826e-75");
        assert!(!agree(&drifting));
        assert!(!agree(&decoded("[1,{\"k\":1.0715660391465826e-75}]")));
        // The same digits as text are only text.
        assert!(agree(&decoded("\"1.0715660391465826e-75\"")));
    }

    #[test]
    fn numbers_are_compared_as_the_readers_build_them() {
        for source in [
            "0",
            "-0",
            "-0.0",
            "1",
            "-1",
            "0.1",
            "0.30000000000000004",
            "1e15",
            "1E15",
            "123456789.12345678",
            "9223372036854775807",
            "-9223372036854775808",
            "18446744073709551615",
            // Wider than 64 bits: the parser hands over an `f64`.
            "18446744073709551616",
            "9007199254740991",
            "9007199254740992",
            "9007199254740993",
            "-9007199254740993",
            "1e308",
            "5e-324",
            "[0.1,1e15,-0,18446744073709551616]",
        ] {
            agree(&decoded(source));
        }
        for source in [
            "1e15",
            "0.1",
            "-0.0",
            "18446744073709551615",
            "9007199254740993",
        ] {
            assert!(agree(&decoded(source)), "{source}");
        }
    }

    #[test]
    fn an_integer_is_not_a_float_with_the_same_value() {
        let one = event(json!(1));
        // Off the serializer's image: the same value spelled as a float is another `Number`.
        assert!(lockstep(
            r#"{"timestamp":"t","type":"done","data":1}"#,
            &one
        ));
        assert!(!lockstep(
            r#"{"timestamp":"t","type":"done","data":1.0}"#,
            &one
        ));
        let float = event(json!(1.0));
        assert!(lockstep(
            r#"{"timestamp":"t","type":"done","data":1.0}"#,
            &float
        ));
        assert!(!lockstep(
            r#"{"timestamp":"t","type":"done","data":1}"#,
            &float
        ));
        // A negative integer and an unsigned one of equal magnitude differ, as in `Number`.
        let minus = event(json!(-1));
        assert!(!lockstep(
            r#"{"timestamp":"t","type":"done","data":1}"#,
            &minus
        ));
    }

    #[test]
    fn text_that_is_not_exactly_the_event_is_refused() {
        let ordered = event(json!({"a": 1, "b": [1, 2]}));
        let head = r#"{"timestamp":"t","type":"done","data":"#;
        let ok = |data: &str| lockstep(&format!("{head}{data}}}"), &ordered);
        assert!(ok(r#"{"a":1,"b":[1,2]}"#));
        // Same text spelled differently decodes to the same keys and values.
        assert!(ok(r#"{"a":1,"b":[ 1 , 2 ]}"#));
        for wrong in [
            r#"{"b":[1,2],"a":1}"#,       // reordered
            r#"{"a":1,"b":[1]}"#,         // shortened array
            r#"{"a":1,"b":[1,2,3]}"#,     // extra element
            r#"{"a":1}"#,                 // missing member
            r#"{"a":1,"b":[1,2],"c":0}"#, // extra member
            r#"{"a":2,"b":[1,2]}"#,       // wrong leaf
            r#"{"a":1,"b":[1,"2"]}"#,     // wrong kind
            r#"[1,2]"#,                   // wrong container
            r#"{"a":1,"b":[1,2],}"#,      // trailing comma
            r#"{"a":1,"a":1}"#,           // repeated key
            "null",
        ] {
            assert!(!ok(wrong), "{wrong}");
        }
        for text in [
            // Trailing text, a second document, other root shapes.
            r#"{"timestamp":"t","type":"done","data":1} x"#,
            r#"{"timestamp":"t","type":"done","data":1}{}"#,
            r#"{"timestamp":"t","type":"done","data":1},"#,
            r#"{"type":"done","timestamp":"t","data":1}"#,
            r#"{"timestamp":"t","type":"error","data":1}"#,
            r#"{"timestamp":"u","type":"done","data":1}"#,
            r#"{"timestamp":"t","type":"done"}"#,
            r#"{"timestamp":"t","type":"done","data":1,"extra":0}"#,
            r#"{"timestamp":"t","type":"done","data":1,"data":1}"#,
            r#"["t","done",1]"#,
            r#"{"timestamp":"t","type":"done","data":"#,
            "",
        ] {
            assert!(!lockstep(text, &event(json!(1))), "{text}");
        }
        assert!(lockstep(
            "  {\"timestamp\":\"t\",\"type\":\"done\",\"data\":1}\n ",
            &event(json!(1))
        ));
    }

    #[test]
    fn only_the_same_node_matches_the_text_of_a_node() {
        // Every pair of nodes of different kind or value: the text of one is
        // refused against the other, and accepted against itself.
        let nodes = [
            json!(null),
            json!(true),
            json!(false),
            json!(1),
            json!(1.5),
            json!("s"),
            json!("sx"),
            json!(""),
            json!([]),
            json!([1]),
            json!([[]]),
            json!({}),
            json!({"a": 1}),
            json!({"b": 1}),
            json!({"a": 1, "b": 1}),
            json!({"b": 1, "a": 1}),
            json!({"a": {"b": 1}}),
            json!({"a": [1]}),
        ];
        for (i, expected) in nodes.iter().enumerate() {
            for (j, found) in nodes.iter().enumerate() {
                let text = encode(&event(found.clone())).unwrap();
                assert_eq!(
                    lockstep(&text, &event(expected.clone())),
                    i == j,
                    "expected {expected}, text of {found}"
                );
            }
        }
    }

    #[test]
    fn blob_and_inline_sized_events_decide_alike_at_the_boundary() {
        for target in [
            crate::blob::INLINE_TEXT_MAX_BYTES - 1,
            crate::blob::INLINE_TEXT_MAX_BYTES,
            crate::blob::INLINE_TEXT_MAX_BYTES + 1,
        ] {
            let base = encode(&event(json!(""))).unwrap().len();
            let mut e = event(Value::String("a".repeat(target - base)));
            assert_eq!(encode(&e).unwrap().len(), target);
            assert!(agree(&e));
            // The same sizes with an escape-heavy text and with a drifting float.
            e.data = Value::String("\n".repeat((target - base) / 2));
            assert!(agree(&e));
        }
        // Encoding lengthens `1e15`, so a source line within the line limit can
        // be stored as a blob.
        let large = |tail: Value| {
            let mut items = vec![json!(1_000_000_000_000_000u64); 5_000];
            items.push(tail);
            event(Value::Array(items))
        };
        let ordinary = large(json!({"k": 1}));
        assert!(encode(&ordinary).unwrap().len() > crate::blob::INLINE_TEXT_MAX_BYTES);
        assert!(agree(&ordinary));
        assert!(!agree(&large(json!({ RESERVED_KEY: "[1]" }))));
        assert!(!agree(&large(json!(1.0715660391465826e-75))));
        // An object that is first in a blob-sized array is still refused, after it.
        assert!(!agree(&event(Value::Array(vec![
            json!("x".repeat(70_000)),
            json!({ RESERVED_KEY: "[1]" }),
        ]))));
    }

    #[test]
    fn an_event_past_the_writers_bound_is_refused() {
        let too_large = event(Value::Array(vec![
            json!(1_000_000_000_000_000u64);
            ENCODED_LIMIT / 17 + 1
        ]));
        assert!(encode(&too_large).is_none());
        assert!(!reads_back(&too_large));
        assert!(!reads_back_oracle(&too_large));
        // Exactly at the bound is accepted.
        let base = encode(&event(json!(""))).unwrap().len();
        let at = event(Value::String("a".repeat(ENCODED_LIMIT - base)));
        assert_eq!(encode(&at).unwrap().len(), ENCODED_LIMIT);
        assert!(agree(&at));
        let over = event(Value::String("a".repeat(ENCODED_LIMIT - base + 1)));
        assert!(encode(&over).is_none());
        assert!(!agree(&over));
    }

    #[test]
    fn the_encoding_is_the_writers_text_in_one_exact_allocation() {
        for e in [
            event(json!(null)),
            event(json!({"a": [1, 2.5, "x\n"], "b": {"c": null}})),
            event(Value::String("é".repeat(30_000))),
        ] {
            let stored = encode(&e).unwrap();
            assert_eq!(stored, oracle_encode(&e).unwrap());
            assert_eq!(stored.capacity(), stored.len(), "grown or over-reserved");
        }
    }

    #[test]
    fn the_refusal_names_a_line_and_no_content() {
        let made = refusal(41);
        assert_eq!((made.rule, made.observed), (RULE, 41));
        assert!(!made.detail.contains("serde_json"));
    }

    #[test]
    fn the_memory_bound_names_every_heap_term() {
        assert_eq!(transient_bound(0), ENCODED_LIMIT + ERROR_BYTES);
        assert_eq!(transient_bound(65_536), 1_246_208);
        assert_eq!(transient_bound(usize::MAX), ENCODED_LIMIT * 4 + ERROR_BYTES);
    }

    #[test]
    fn the_work_is_counted_and_linear_on_a_wide_object() {
        // 4,096 distinct keys in one object: a hash-based comparison would search
        // a table per member; the lockstep makes one key comparison per member.
        let mut members = Map::new();
        for i in 0..4_096u32 {
            members.insert(format!("{i:03x}"), json!(0));
        }
        let wide = event(Value::Object(members));
        let (n, m, o, a) = shape(&wide.data);
        assert_eq!((n, m, o, a), (4_097, 4_096, 1, 0));
        let (decision, counts) = counted(&wide);
        assert!(decision);
        assert_eq!(counts.guard_visits, n);
        assert_eq!(counts.guard_key_compares, o);
        assert_eq!(counts.seed_visits, n + 3);
        assert_eq!(counts.seed_key_compares, m + 3);
        assert_eq!(counts.seed_container_ends, a + o + 1);
        // 4n + 9 value visits over the whole call: guard n, counting n + 3,
        // writing n + 3, comparing n + 3.
        assert_eq!(counts.guard_visits + 3 * (n + 3), 4 * n + 9);
        assert_eq!(4 * n + 9, 16_397);
    }

    #[test]
    fn the_work_formulas_hold_on_every_generated_shape() {
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..400 {
            let e = event(rng.value(5));
            let (n, m, o, a) = shape(&e.data);
            let (decision, counts) = counted(&e);
            if has_reserved_first_key(&e.data) {
                assert!(!decision);
                continue;
            }
            assert_eq!(counts.guard_visits, n, "{:.100}", format!("{e:?}"));
            if decision {
                assert_eq!(counts.seed_visits, n + 3);
                assert_eq!(counts.seed_key_compares, m + 3);
                assert_eq!(counts.seed_container_ends, a + o + 1);
            } else {
                // A refusal stops inside the parse: never more than the full count.
                assert!(counts.seed_visits <= n + 3);
                assert!(counts.seed_key_compares <= m + 3);
            }
        }
    }

    #[test]
    fn a_refusal_ends_the_parse_where_it_differs() {
        let mut items = vec![json!(1); 1_000];
        items[3] = json!(2);
        let e = event(Value::Array(items.clone()));
        let text = encode(&e).unwrap();
        // The same text against an event that differs at element 3 stops there.
        items[3] = json!(1);
        COUNTS.with(|cell| cell.set(Counts::default()));
        assert!(!lockstep(&text, &event(Value::Array(items))));
        let counts = COUNTS.with(|cell| cell.get());
        // Root, timestamp, type, the array and elements 0..=3.
        assert_eq!(counts.seed_visits, 3 + 1 + 4);
    }

    #[test]
    fn deep_and_wide_events_decide_like_the_oracle() {
        let mut deep = json!(7);
        for _ in 0..62 {
            deep = json!([deep]);
        }
        assert!(agree(&event(deep)));
        let mut deep_objects = json!(null);
        for _ in 0..62 {
            deep_objects = json!({"k": deep_objects, "j": 1});
        }
        assert!(agree(&event(deep_objects.clone())));
        let wide = event(Value::Array((0..10_000).map(|i| json!(i)).collect()));
        assert!(agree(&wide));
        // Past serde_json's own recursion limit the readers fail; so must the check.
        let mut too_deep = json!(0);
        for _ in 0..140 {
            too_deep = json!([too_deep]);
        }
        assert!(!agree(&event(too_deep)));
    }

    /// xorshift64*, so the generated set is fixed and needs no dependency.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }
        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }
        fn text(&mut self) -> String {
            const POOL: [&str; 14] = [
                "a",
                "b",
                "k",
                "",
                "é",
                "😀",
                "\"",
                "\\",
                "\n",
                "\u{0}",
                "t",
                "[1]",
                "x y",
                RESERVED_KEY,
            ];
            let mut out = String::new();
            for _ in 0..self.below(3) {
                out.push_str(POOL[self.below(POOL.len() as u64) as usize]);
            }
            out
        }
        fn number(&mut self) -> Value {
            match self.below(6) {
                0 => json!(self.next() as i64),
                1 => json!(self.next()),
                2 => json!([0u64, 1, 9_007_199_254_740_993, u64::MAX][self.below(4) as usize]),
                3 => {
                    // Parser-made floats over the whole exponent range, as an import makes them.
                    let text = format!(
                        "{}.{}e{}",
                        self.below(10),
                        self.next(),
                        self.below(600) as i64 - 300
                    );
                    serde_json::from_str(&text).unwrap()
                }
                4 => {
                    Number::from_f64(f64::from_bits(self.next())).map_or(Value::Null, Value::Number)
                }
                _ => json!(-(self.below(1_000) as i64)),
            }
        }
        fn value(&mut self, depth: u32) -> Value {
            match self.below(if depth == 0 { 4 } else { 8 }) {
                0 => Value::Null,
                1 => Value::Bool(self.below(2) == 0),
                2 => self.number(),
                3 => Value::String(self.text()),
                4 | 5 => Value::Array((0..self.below(5)).map(|_| self.value(depth - 1)).collect()),
                _ => {
                    let mut members = Map::new();
                    for _ in 0..self.below(5) {
                        let key = self.text();
                        members.insert(key, self.value(depth - 1));
                    }
                    Value::Object(members)
                }
            }
        }
    }

    #[test]
    fn a_fixed_generated_set_decides_like_the_oracle() {
        let mut rng = Rng(0x2545_f491_4f6c_dd1d);
        let (mut accepted, mut reserved, mut drifted) = (0u32, 0u32, 0u32);
        for _ in 0..6_000 {
            let e = event(rng.value(5));
            let decision = agree(&e);
            if decision {
                accepted += 1;
            } else if has_reserved_first_key(&e.data) {
                reserved += 1;
            } else {
                drifted += 1;
            }
        }
        // The set exercises all three outcomes, so parity is not vacuous.
        assert!(accepted > 1_000, "accepted {accepted}");
        assert!(reserved > 0, "reserved {reserved}");
        assert!(drifted > 0, "drifted {drifted}");
    }

    #[test]
    fn the_comparison_builds_and_searches_no_map() {
        // Work vector W2: the code that runs in production holds no map
        // construction, lookup, second typed parse or whole-value equality.
        let source = include_str!("readback.rs");
        let production = source.split("// ==== tests ====").next().unwrap();
        let code: String = production
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
            // The test counters read a `Cell`, which takes no key.
            .replace(".get()", "");
        for forbidden in [
            "from_str::<",
            "::from_slice(",
            "::from_value(",
            "to_value",
            "Map::new",
            ".insert(",
            ".get(",
            ".entry(",
            "contains_key",
            ".nth(",
            "HashMap",
            "HashSet",
            "IndexMap",
            "BTree",
            "== *event",
            "back ==",
        ] {
            assert!(
                !code.contains(forbidden),
                "production code holds {forbidden}"
            );
        }
    }
}
