use orch_proto::v3::db_query::{
    MAX_RESULT_BYTES, MAX_ROWS, QueryRefusal, QueryResultEncoder, QueryValue,
};
use serde_json::value::RawValue;
use std::time::{Duration, Instant};

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(60)
}

fn encode(columns: &[&[u8]], rows: &[&[QueryValue<'_>]]) -> Box<RawValue> {
    let mut encoder = QueryResultEncoder::new(columns, deadline()).unwrap();
    for row in rows {
        encoder.push_row(row).unwrap();
    }
    encoder.finish().unwrap()
}

#[test]
fn keeps_column_and_row_order_and_distinguishes_every_value_type() {
    let columns: &[&[u8]] = &[b"z", b"a", b"z", b"quoted\"\n", b"empty", b"last"];
    let first = [
        QueryValue::Integer(i64::MIN),
        QueryValue::Text(b"-9223372036854775808"),
        QueryValue::Integer(i64::MAX),
        QueryValue::Real(-0.0),
        QueryValue::Null,
        QueryValue::Text("é\0\n\"\\".as_bytes()),
    ];
    let second = [
        QueryValue::Integer(9_007_199_254_740_993),
        QueryValue::Integer(0),
        QueryValue::Real(1.25),
        QueryValue::Text(b""),
        QueryValue::Text(b"null"),
        QueryValue::Null,
    ];
    let expected = concat!(
        r#"{"columns":["z","a","z","quoted\"\n","empty","last"],"rows":[["#,
        r#"{"type":"integer","value":"-9223372036854775808"},"#,
        r#"{"type":"text","value":"-9223372036854775808"},"#,
        r#"{"type":"integer","value":"9223372036854775807"},"#,
        r#"{"type":"real","value":-0.0},{"type":"null"},"#,
        r#"{"type":"text","value":"é\u0000\n\"\\"}],["#,
        r#"{"type":"integer","value":"9007199254740993"},{"type":"integer","value":"0"},"#,
        r#"{"type":"real","value":1.25},{"type":"text","value":""},"#,
        r#"{"type":"text","value":"null"},{"type":"null"}]]}"#,
    );
    assert_eq!(encode(columns, &[&first, &second]).get(), expected);
    assert_eq!(encode(columns, &[&first, &second]).get(), expected);
    assert_eq!(
        encode(&[b"x", b"x"], &[]).get(),
        r#"{"columns":["x","x"],"rows":[]}"#
    );
}

#[test]
fn accepts_exact_row_limit_and_refuses_one_more_without_a_prefix() {
    for extra in [false, true] {
        let mut encoder = QueryResultEncoder::new(&[b"x"], deadline()).unwrap();
        for _ in 0..MAX_ROWS {
            encoder.push_row(&[QueryValue::Null]).unwrap();
        }
        if extra {
            assert_eq!(
                encoder.push_row(&[QueryValue::Null]),
                Err(QueryRefusal::RowLimit)
            );
            assert_eq!(encoder.finish().unwrap_err(), QueryRefusal::RowLimit);
        } else {
            let result = encoder.finish().unwrap();
            let decoded: serde_json::Value = serde_json::from_str(result.get()).unwrap();
            assert_eq!(decoded["rows"].as_array().unwrap().len(), 100_000);
        }
    }
}

#[test]
fn counts_exact_compact_bytes_and_refuses_one_more_escaped_byte() {
    // Each NUL contributes six bytes. Pin the entire empty-value wire shape
    // independently, including the escaped name, both rows, commas and suffix.
    let fixed = concat!(
        r#"{"columns":["\u0000"],"rows":[[{"type":"null"}],"#,
        r#"[{"type":"text","value":""}]]}"#,
    )
    .len();
    let payload = 16_777_216 - fixed;
    let mut text = vec![0; payload / 6];
    text.extend(std::iter::repeat_n(b'a', payload % 6));
    let mut encoder = QueryResultEncoder::new(&[b"\0"], deadline()).unwrap();
    encoder.push_row(&[QueryValue::Null]).unwrap();
    encoder.push_row(&[QueryValue::Text(&text)]).unwrap();
    let result = encoder.finish().unwrap();
    assert_eq!(result.get().len(), 16_777_216);
    assert!(result.get().ends_with(r#""}]]}"#));
    drop(result);

    text.push(b'a');
    let mut encoder = QueryResultEncoder::new(&[b"\0"], deadline()).unwrap();
    encoder.push_row(&[QueryValue::Null]).unwrap();
    assert_eq!(
        encoder.push_row(&[QueryValue::Text(&text)]),
        Err(QueryRefusal::ByteLimit)
    );
    assert_eq!(encoder.finish().unwrap_err(), QueryRefusal::ByteLimit);
}

#[test]
fn refuses_oversized_names_and_text() {
    let oversized = vec![b'a'; MAX_RESULT_BYTES + 1];
    assert!(matches!(
        QueryResultEncoder::new(&[&oversized], deadline()),
        Err(QueryRefusal::ByteLimit)
    ));
    let mut encoder = QueryResultEncoder::new(&[b"x"], deadline()).unwrap();
    assert_eq!(
        encoder.push_row(&[QueryValue::Text(&oversized)]),
        Err(QueryRefusal::ByteLimit)
    );
    assert_eq!(encoder.finish().unwrap_err(), QueryRefusal::ByteLimit);
}

#[test]
fn refuses_invalid_values_and_row_widths_after_a_valid_row() {
    let invalid: &[(&[QueryValue<'_>], QueryRefusal, &str)] = &[
        (
            &[QueryValue::Blob],
            QueryRefusal::UnsupportedBlob,
            "unsupported_blob",
        ),
        (
            &[QueryValue::Real(f64::NAN)],
            QueryRefusal::NonFiniteReal,
            "non_finite_real",
        ),
        (
            &[QueryValue::Real(f64::INFINITY)],
            QueryRefusal::NonFiniteReal,
            "non_finite_real",
        ),
        (
            &[QueryValue::Real(f64::NEG_INFINITY)],
            QueryRefusal::NonFiniteReal,
            "non_finite_real",
        ),
        (
            &[QueryValue::Text(b"\xff")],
            QueryRefusal::InvalidUtf8,
            "invalid_utf8",
        ),
        (&[], QueryRefusal::RowWidthMismatch, "row_width_mismatch"),
        (
            &[QueryValue::Null, QueryValue::Null],
            QueryRefusal::RowWidthMismatch,
            "row_width_mismatch",
        ),
    ];
    for &(row, refusal, name) in invalid {
        let mut encoder = QueryResultEncoder::new(&[b"x"], deadline()).unwrap();
        encoder.push_row(&[QueryValue::Null]).unwrap();
        assert_eq!(encoder.push_row(row), Err(refusal));
        assert_eq!(encoder.push_row(&[QueryValue::Null]), Err(refusal));
        assert_eq!(encoder.finish().unwrap_err().to_string(), name);
    }
    assert!(matches!(
        QueryResultEncoder::new(&[b"\xff"], deadline()),
        Err(QueryRefusal::InvalidUtf8)
    ));
}
