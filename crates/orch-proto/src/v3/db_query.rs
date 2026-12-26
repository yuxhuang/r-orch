//! Inactive `db.query` result encoding (R130, E576 Q11–Q12).
//!
//! The query runner owns authorization, SQLite limits, and interruption. It
//! supplies the same absolute deadline used to run the statement, and calls
//! `finish` only after the source has ended successfully.

use serde::{Serialize, Serializer};
use serde_json::value::RawValue;
use std::io::{self, Write};
use std::time::Instant;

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

#[derive(Serialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
enum Cell<'a> {
    Integer(#[serde(serialize_with = "serialize_integer")] i64),
    Real(f64),
    Text(&'a str),
    Null,
}

fn serialize_integer<S: Serializer>(integer: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(integer)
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
                QueryValue::Null => Cell::Null,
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
    use std::time::Duration;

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
