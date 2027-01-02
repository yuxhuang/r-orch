//! Inactive `db.query` request and result (R74, R130, E576 Q11–Q12).
//!
//! Only [`DbQueryFrame::decode`] reads the request and only
//! [`DbQueryResult::decode`] the result. The query runner owns authorization,
//! SQLite limits, and interruption. It supplies the same absolute deadline used
//! to run the statement, and calls `finish` only after the source has ended
//! successfully.

use super::{decode_standalone, deserialize_object, request::RequestError};
use crate::bounded::{BoundedString, BoundedVec};
use crate::frame::RequestId;
use serde::de::{self, Deserializer};
use serde::{Deserialize, Serialize, Serializer};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::io::{self, Write};
use std::time::Instant;

pub const OP: &str = "db.query";
/// R130: the bytes of one statement.
pub const MAX_STATEMENT_BYTES: usize = 16 * 1024;

/// The statement, held to its bytes. The codec does not read the text: what it
/// may do is for the runner's authorizer to decide (R74).
pub type Statement = BoundedString<MAX_STATEMENT_BYTES>;

/// `--limit`: 1 to [`MAX_ROWS`] rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "u32")]
pub struct RowLimit(u32);

impl TryFrom<u32> for RowLimit {
    type Error = &'static str;

    fn try_from(rows: u32) -> Result<Self, Self::Error> {
        if (1..=MAX_ROWS).contains(&(rows as usize)) {
            Ok(Self(rows))
        } else {
            Err("invalid query row limit")
        }
    }
}

impl RowLimit {
    pub fn get(self) -> u32 {
        self.0
    }
}

/// The project is the session's, so the statement is all a request must say.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbQueryArgs {
    pub statement: Statement,
    /// `null` or absent leaves the runner its default of 1,000 rows.
    pub limit: Option<RowLimit>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "op", content = "args")]
pub enum DbQueryRequest {
    #[serde(rename = "db.query")]
    Query(DbQueryArgs),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DbQueryFrame {
    pub id: RequestId,
    pub req: DbQueryRequest,
}

impl DbQueryFrame {
    /// Decode one line without its LF. Errors describe the rule, not the input.
    pub fn decode(line: &[u8]) -> Result<Self, RequestError> {
        let (id, args) = decode_standalone(line, OP)?;
        Ok(Self {
            id,
            req: DbQueryRequest::Query(args),
        })
    }
}

pub const MAX_ROWS: usize = 100_000;
pub const MAX_RESULT_BYTES: usize = 16 * 1024 * 1024;
const RESULT_END: &[u8] = b"]}";

/// Values as supplied by the caller. Text is validated by the codec.
#[derive(Clone, Copy)]
pub enum QueryValue<'a> {
    Integer(i64),
    Real(f64),
    Text(&'a [u8]),
    Null,
    Blob,
}

/// Fixed refusal names. No source bytes or native error text are reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum QueryRefusal {
    #[error("row_limit")]
    RowLimit,
    #[error("byte_limit")]
    ByteLimit,
    #[error("timeout")]
    Timeout,
    #[error("unsupported_blob")]
    UnsupportedBlob,
    #[error("non_finite_real")]
    NonFiniteReal,
    #[error("invalid_utf8")]
    InvalidUtf8,
    #[error("row_width_mismatch")]
    RowWidthMismatch,
    #[error("encoding_failed")]
    EncodingFailed,
}

/// One value of a result, as the encoder writes it and a client reads it. An
/// integer travels as a string, so that no reader rounds it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum Cell<T = String> {
    Integer(#[serde(serialize_with = "serialize_integer")] i64),
    Real(f64),
    Text(T),
    Null,
}

impl<'de> Deserialize<'de> for Cell {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire<'a> {
            #[serde(borrow, rename = "type")]
            kind: Cow<'a, str>,
            #[serde(borrow, default, deserialize_with = "present")]
            value: Option<&'a RawValue>,
        }

        // A `null` member is there, and is not an absent one.
        fn present<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<&'de RawValue>, D::Error> {
            <&RawValue>::deserialize(deserializer).map(Some)
        }

        fn string(value: &RawValue) -> Option<String> {
            serde_json::from_str(value.get()).ok()
        }

        let Wire { kind, value } = deserialize_object(deserializer)?;
        let cell = match (kind.as_ref(), value) {
            ("integer", Some(value)) => string(value).and_then(|text| {
                let integer: i64 = text.parse().ok()?;
                (integer.to_string() == text).then_some(Self::Integer(integer))
            }),
            // From the number's own text: serde_json's parser can give a
            // neighbouring `f64`.
            ("real", Some(value)) => value
                .get()
                .parse()
                .ok()
                .filter(|real: &f64| real.is_finite())
                .map(Self::Real),
            ("text", Some(value)) => string(value).map(Self::Text),
            ("null", None) => Some(Self::Null),
            _ => None,
        };
        cell.ok_or_else(|| de::Error::custom("invalid query value"))
    }
}

fn serialize_integer<S: Serializer>(integer: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(integer)
}

/// A result that is not one the daemon writes. It says nothing of the content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid result")]
pub struct InvalidResult;

/// A whole result, inline or reassembled from its parts. Every row has one value
/// for each column.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct DbQueryResult {
    columns: Vec<String>,
    rows: Vec<Vec<Cell>>,
}

impl DbQueryResult {
    /// Read the result member of an `ok` frame, held to R130's rows and bytes.
    pub fn decode(result: &RawValue) -> Result<Self, InvalidResult> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            columns: Vec<String>,
            rows: BoundedVec<Vec<Cell>, MAX_ROWS>,
        }

        // Before anything is read: this also bounds the columns and the values.
        if result.get().len() > MAX_RESULT_BYTES {
            return Err(InvalidResult);
        }
        let mut decoder = serde_json::Deserializer::from_str(result.get());
        let Wire { columns, rows } = deserialize_object(&mut decoder).map_err(|_| InvalidResult)?;
        if rows.iter().any(|row| row.len() != columns.len()) {
            return Err(InvalidResult);
        }
        Ok(Self {
            columns,
            rows: rows.into_inner(),
        })
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn rows(&self) -> &[Vec<Cell>] {
        &self.rows
    }
}

/// Accumulates one compact object with ordered `columns` and positional
/// `rows`. The first refusal discards the accumulated bytes and is terminal.
/// Only a successful `finish` exposes the result, before any frame wrapping.
pub struct QueryResultEncoder {
    output: BoundedJson,
    columns: usize,
    rows: usize,
    deadline: Instant,
    refusal: Option<QueryRefusal>,
    /// Takes the deadline's place once the finished result has been validated.
    #[cfg(test)]
    deadline_after_validation: Option<Instant>,
}

impl QueryResultEncoder {
    pub fn new(columns: &[&[u8]], deadline: Instant) -> Result<Self, QueryRefusal> {
        let mut encoder = Self {
            output: BoundedJson {
                bytes: Vec::new(),
                limit: MAX_RESULT_BYTES - RESULT_END.len(),
            },
            columns: columns.len(),
            rows: 0,
            deadline,
            refusal: None,
            #[cfg(test)]
            deadline_after_validation: None,
        };
        encoder.check_deadline()?;
        encoder.output.append(b"{\"columns\":[")?;
        for (index, name) in columns.iter().enumerate() {
            encoder.check_deadline()?;
            encoder.output.separator(index)?;
            let name = encoder.output.text(name)?;
            encoder.output.encode(&name)?;
        }
        encoder.output.append(b"],\"rows\":[")?;
        encoder.check_deadline()?;
        Ok(encoder)
    }

    pub fn push_row(&mut self, values: &[QueryValue<'_>]) -> Result<(), QueryRefusal> {
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        if let Err(refusal) = self.encode_row(values) {
            self.refusal = Some(refusal);
            self.output.bytes = Vec::new();
            return Err(refusal);
        }
        self.rows += 1;
        Ok(())
    }

    fn encode_row(&mut self, values: &[QueryValue<'_>]) -> Result<(), QueryRefusal> {
        self.check_deadline()?;
        if self.rows == MAX_ROWS {
            return Err(QueryRefusal::RowLimit);
        }
        if values.len() != self.columns {
            return Err(QueryRefusal::RowWidthMismatch);
        }
        self.output.separator(self.rows)?;
        self.output.append(b"[")?;
        for (index, value) in values.iter().enumerate() {
            self.check_deadline()?;
            self.output.separator(index)?;
            let cell = match *value {
                QueryValue::Integer(value) => Cell::Integer(value),
                QueryValue::Real(value) if value.is_finite() => Cell::Real(value),
                QueryValue::Real(_) => return Err(QueryRefusal::NonFiniteReal),
                QueryValue::Text(value) => Cell::Text(self.output.text(value)?),
                QueryValue::Null => Cell::<&str>::Null,
                QueryValue::Blob => return Err(QueryRefusal::UnsupportedBlob),
            };
            self.output.encode(&cell)?;
        }
        self.output.append(b"]")?;
        self.check_deadline()
    }

    pub fn finish(mut self) -> Result<Box<RawValue>, QueryRefusal> {
        if let Some(refusal) = self.refusal {
            return Err(refusal);
        }
        self.check_deadline()?;
        self.output.limit = MAX_RESULT_BYTES;
        self.output.append(RESULT_END)?;
        let bytes = std::mem::take(&mut self.output.bytes);
        let json = String::from_utf8(bytes).map_err(|_| QueryRefusal::EncodingFailed)?;
        let result = RawValue::from_string(json).map_err(|_| QueryRefusal::EncodingFailed)?;
        #[cfg(test)]
        if let Some(deadline) = self.deadline_after_validation {
            self.deadline = deadline;
        }
        self.check_deadline()?;
        Ok(result)
    }

    fn check_deadline(&self) -> Result<(), QueryRefusal> {
        if Instant::now() >= self.deadline {
            return Err(QueryRefusal::Timeout);
        }
        Ok(())
    }
}

/// serde_json writes escaped strings directly into this sink. Cap both writes
/// and growth before reserving, including when one input expands sixfold.
struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
}

impl BoundedJson {
    fn append(&mut self, bytes: &[u8]) -> Result<(), QueryRefusal> {
        self.write_all(bytes).map_err(|_| QueryRefusal::ByteLimit)
    }

    fn separator(&mut self, index: usize) -> Result<(), QueryRefusal> {
        if index != 0 {
            self.append(b",")?;
        }
        Ok(())
    }

    fn encode(&mut self, value: &impl Serialize) -> Result<(), QueryRefusal> {
        serde_json::to_writer(self, value).map_err(|error| match error.io_error_kind() {
            Some(io::ErrorKind::FileTooLarge) => QueryRefusal::ByteLimit,
            _ => QueryRefusal::EncodingFailed,
        })
    }

    fn text<'a>(&self, bytes: &'a [u8]) -> Result<&'a str, QueryRefusal> {
        // Every input byte costs at least one output byte. Bound the UTF-8
        // validation pass even when the caller lends an oversized slice.
        if bytes.len() > self.limit - self.bytes.len() {
            return Err(QueryRefusal::ByteLimit);
        }
        std::str::from_utf8(bytes).map_err(|_| QueryRefusal::InvalidUtf8)
    }
}

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let needed = self.bytes.len() + bytes.len();
        if needed > self.bytes.capacity() {
            let capacity = needed.max(self.bytes.capacity() * 2).min(self.limit);
            self.bytes.reserve_exact(capacity - self.bytes.len());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::RequestFrame;
    use crate::ops::{CATALOGUE, OpClass};
    use crate::v3::class_of;
    use crate::v3::key::{KeyRule, key_rule};
    use crate::v3::request::RequestFrame3;
    use std::time::Duration;

    const FRAME: &str = r#"{"id":7,"req":{"op":"db.query","args":{"statement":"SELECT id FROM diag_tasks","limit":5}}}"#;

    fn decode_args(args: &str) -> Result<DbQueryFrame, RequestError> {
        let line = format!(r#"{{"id":7,"req":{{"op":"db.query","args":{args}}}}}"#);
        DbQueryFrame::decode(line.as_bytes())
    }

    #[test]
    fn request_round_trips_and_stays_dormant() {
        let frame = DbQueryFrame::decode(FRAME.as_bytes()).unwrap();
        let DbQueryRequest::Query(args) = &frame.req;
        assert_eq!(args.statement.as_str(), "SELECT id FROM diag_tasks");
        assert_eq!(args.limit.map(RowLimit::get), Some(5));
        assert_eq!(serde_json::to_string(&frame).unwrap(), FRAME);

        // An omitted limit and a null one are the same request.
        let omitted = decode_args(r#"{"statement":"SELECT 1"}"#).unwrap();
        let DbQueryRequest::Query(args) = &omitted.req;
        assert_eq!(args.limit, None);
        let line = serde_json::to_string(&omitted).unwrap();
        assert_eq!(DbQueryFrame::decode(line.as_bytes()), Ok(omitted));

        assert_eq!(crate::LOCAL_PROTOCOL, 2);
        assert_eq!(class_of(OP), Some(OpClass::Read));
        assert_eq!(key_rule(OP, OpClass::Read), KeyRule::Ignored);
        assert!(!CATALOGUE.iter().any(|(op, _)| *op == OP));
        assert!(serde_json::from_str::<RequestFrame>(FRAME).is_err());
        assert!(RequestFrame3::decode(FRAME.as_bytes()).is_err());
    }

    #[test]
    fn request_holds_the_statement_to_its_bytes_and_the_limit_to_its_rows() {
        // Bytes, not characters: each é is two.
        let exact = "é".repeat(8 * 1024);
        assert!(decode_args(&format!(r#"{{"statement":"{exact}"}}"#)).is_ok());
        assert_eq!(
            decode_args(&format!(r#"{{"statement":"{exact}a"}}"#)),
            Err(RequestError::Arguments)
        );
        for limit in [1, 100_000] {
            assert!(decode_args(&format!(r#"{{"statement":"x","limit":{limit}}}"#)).is_ok());
        }
        for limit in ["0", "100001", "4294967296", "-1", "1.5", r#""5""#] {
            assert_eq!(
                decode_args(&format!(r#"{{"statement":"x","limit":{limit}}}"#)),
                Err(RequestError::Arguments),
                "{limit}"
            );
        }
    }

    #[test]
    fn request_binds_its_operation_and_refuses_every_other_shape() {
        for args in [
            "{}",
            "null",
            r#"["SELECT 1",5]"#,
            r#"{"limit":5}"#,
            r#"{"statement":null}"#,
            r#"{"statement":1}"#,
            r#"{"statement":"x","statement":"x"}"#,
            r#"{"statement":"x","limit":1,"limit":1}"#,
            r#"{"statement":"x","project":"other"}"#,
        ] {
            assert_eq!(decode_args(args), Err(RequestError::Arguments), "{args}");
        }
        for op in ["db.prune", "db.verify", "DB.QUERY", ""] {
            let line = FRAME.replace("db.query", op);
            assert_eq!(
                DbQueryFrame::decode(line.as_bytes()),
                Err(RequestError::Arguments),
                "{op}"
            );
        }
        for line in [
            r#"[7,{"op":"db.query","args":{"statement":"x"}}]"#,
            r#"{"id":7,"key":"0123456789abcdef","req":{"op":"db.query","args":{"statement":"x"}}}"#,
            r#"{"id":7,"req":{"op":"db.query","args":{"statement":"x"}}}{}"#,
        ] {
            assert_eq!(
                DbQueryFrame::decode(line.as_bytes()),
                Err(RequestError::Shape),
                "{line}"
            );
        }
    }

    fn decode_result(json: &str) -> Result<DbQueryResult, InvalidResult> {
        DbQueryResult::decode(&RawValue::from_string(json.to_owned()).unwrap())
    }

    #[test]
    fn result_reads_back_exactly_what_the_encoder_writes() {
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut encoder =
            QueryResultEncoder::new(&[b"i", b"r", b"t", b"n", b"i"], deadline).unwrap();
        // A real that serde_json's own number parser reads as its neighbour.
        let real = "1.0715660391465826e-75".parse::<f64>().unwrap();
        for integer in [i64::MIN, i64::MAX] {
            encoder
                .push_row(&[
                    QueryValue::Integer(integer),
                    QueryValue::Real(real),
                    QueryValue::Text("\u{1b}[2J\n\"é".as_bytes()),
                    QueryValue::Null,
                    QueryValue::Integer(0),
                ])
                .unwrap();
        }
        let sent = encoder.finish().unwrap();
        let result = DbQueryResult::decode(&sent).unwrap();
        assert_eq!(result.columns(), ["i", "r", "t", "n", "i"]);
        assert_eq!(result.rows().len(), 2);
        for (row, integer) in result.rows().iter().zip([i64::MIN, i64::MAX]) {
            assert_eq!(
                row.as_slice(),
                [
                    Cell::Integer(integer),
                    Cell::Real(real),
                    Cell::Text("\u{1b}[2J\n\"é".to_owned()),
                    Cell::Null,
                    Cell::Integer(0),
                ]
            );
        }
        // The typed result is the same JSON again.
        assert_eq!(serde_json::to_string(&result).unwrap(), sent.get());

        let empty = decode_result(r#"{"columns":[],"rows":[]}"#).unwrap();
        assert!(empty.columns().is_empty() && empty.rows().is_empty());
    }

    #[test]
    fn result_refuses_every_shape_the_encoder_cannot_write() {
        let cell = |cell: &str| format!(r#"{{"columns":["a"],"rows":[[{cell}]]}}"#);
        for value in [
            "null",
            "1",
            r#""a""#,
            r#"["integer","1"]"#,
            "{}",
            r#"{"value":"1"}"#,
            r#"{"type":"blob","value":""}"#,
            r#"{"type":"integer"}"#,
            r#"{"type":"integer","value":null}"#,
            r#"{"type":"integer","value":1}"#,
            r#"{"type":"integer","value":""}"#,
            r#"{"type":"integer","value":"+1"}"#,
            r#"{"type":"integer","value":"01"}"#,
            r#"{"type":"integer","value":"-0"}"#,
            r#"{"type":"integer","value":" 1"}"#,
            r#"{"type":"integer","value":"9223372036854775808"}"#,
            r#"{"type":"real","value":"1.0"}"#,
            r#"{"type":"real","value":null}"#,
            r#"{"type":"real","value":1e400}"#,
            r#"{"type":"text","value":1}"#,
            r#"{"type":"text"}"#,
            r#"{"type":"null","value":"a"}"#,
            r#"{"type":"null","type":"null"}"#,
            r#"{"type":"text","value":"a","value":"a"}"#,
            r#"{"type":"null","extra":1}"#,
        ] {
            assert_eq!(decode_result(&cell(value)), Err(InvalidResult), "{value}");
        }
        for result in [
            "null",
            "[]",
            r#"[["a"],[]]"#,
            "{}",
            r#"{"columns":[]}"#,
            r#"{"rows":[]}"#,
            r#"{"columns":[],"rows":[],"truncated":false}"#,
            r#"{"columns":[],"columns":[],"rows":[]}"#,
            r#"{"columns":[1],"rows":[]}"#,
            r#"{"columns":["a"],"rows":[{}]}"#,
            r#"{"columns":["a"],"rows":[[]]}"#,
            r#"{"columns":["a"],"rows":[[{"type":"null"},{"type":"null"}]]}"#,
            r#"{"columns":[],"rows":[[{"type":"null"}]]}"#,
        ] {
            assert_eq!(decode_result(result), Err(InvalidResult), "{result}");
        }
    }

    #[test]
    fn result_holds_the_rows_and_bytes_of_r130() {
        let rows = |count: usize| {
            format!(
                r#"{{"columns":[],"rows":[{}]}}"#,
                vec!["[]"; count].join(",")
            )
        };
        assert_eq!(
            decode_result(&rows(MAX_ROWS)).unwrap().rows().len(),
            MAX_ROWS
        );
        assert_eq!(decode_result(&rows(MAX_ROWS + 1)), Err(InvalidResult));

        // The limit is of the bytes received, whatever they spell.
        let empty = r#"{"columns":[],"rows":[]}"#;
        let padded = |bytes: usize| {
            format!(
                r#"{{"columns":[],"rows":[{}]}}"#,
                " ".repeat(bytes - empty.len())
            )
        };
        assert!(decode_result(&padded(MAX_RESULT_BYTES)).is_ok());
        assert_eq!(
            decode_result(&padded(MAX_RESULT_BYTES + 1)),
            Err(InvalidResult)
        );
    }

    #[test]
    fn timeout_refuses_at_start_during_rows_and_at_finish() {
        let expired = Instant::now();
        assert!(matches!(
            QueryResultEncoder::new(&[], expired),
            Err(QueryRefusal::Timeout)
        ));
        let deadline = expired + Duration::from_secs(60);
        for try_another_row in [false, true] {
            let mut encoder = QueryResultEncoder::new(&[b"x"], deadline).unwrap();
            encoder.push_row(&[QueryValue::Null]).unwrap();
            encoder.deadline = expired;
            if try_another_row {
                assert_eq!(
                    encoder.push_row(&[QueryValue::Null]),
                    Err(QueryRefusal::Timeout)
                );
            }
            assert_eq!(encoder.finish().unwrap_err().to_string(), "timeout");
        }
    }

    #[test]
    fn a_deadline_that_passes_during_final_validation_delivers_no_result() {
        let expired = Instant::now();
        let deadline = expired + Duration::from_secs(60);
        let mut encoder = QueryResultEncoder::new(&[b"x"], deadline).unwrap();
        encoder.push_row(&[QueryValue::Null]).unwrap();
        encoder.deadline_after_validation = Some(expired);
        assert_eq!(encoder.finish().err(), Some(QueryRefusal::Timeout));
    }

    #[test]
    fn sink_caps_growth_and_releases_the_buffer_after_refusal() {
        let mut sink = BoundedJson {
            bytes: Vec::new(),
            limit: 100,
        };
        assert_eq!(sink.append(&[b'a'; 101]), Err(QueryRefusal::ByteLimit));
        assert_eq!(sink.bytes.capacity(), 0);
        sink.append(&[b'a'; 64]).unwrap();
        sink.append(&[b'a'; 36]).unwrap();
        assert_eq!(sink.bytes.len(), 100);
        assert!(sink.bytes.capacity() <= 100);

        let deadline = Instant::now() + Duration::from_secs(60);
        let mut encoder = QueryResultEncoder::new(&[b"x"], deadline).unwrap();
        encoder.output.limit = 128;
        let escaped = [0; 64];
        assert_eq!(
            encoder.push_row(&[QueryValue::Text(&escaped)]),
            Err(QueryRefusal::ByteLimit)
        );
        assert_eq!(encoder.output.bytes.capacity(), 0);
    }
}
