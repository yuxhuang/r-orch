//! The source-byte limit measures the bytes a reader was given, never the corrected text it
//! builds from them (T21 #620 repair).
//!
//! A raw LS or PS that stands inside a quoted scalar is read as libyaml reads it, and the
//! correction renders the scalar as double-quoted data, so a literal `"` in the original grows to
//! two bytes in the internal spelling. A source that is in budget as it arrived must stay in
//! budget however much its corrected spelling grows; a source one byte over must still be refused,
//! and the refusal must report the length that was read.

use super::{
    BudgetRefusal, MAX_YAML_READ_SIZE, SeparatorLedger, YamlLimits, parse_definition_yaml_bytes,
    parse_yaml_bytes_scratch, parse_yaml_bytes_with,
};
use crate::error::Error;
use std::path::Path;

const LS: &str = "\u{2028}";

/// `k: '` + `quotes` literal double quotes + a raw LS + `b'` + LF. In single quotes a `"` is
/// itself, and the LS is kept as text, so libyaml reads one string of `quotes + 3` characters.
/// The corrected spelling escapes every `"`, so it is about `quotes` bytes longer than this.
fn expanding(quotes: usize) -> String {
    format!("k: '{}{LS}b'\n", "\"".repeat(quotes))
}

/// The quotes that make [`expanding`] exactly `len` bytes.
fn quotes_for(len: usize) -> usize {
    len - expanding(0).len()
}

fn refusal(error: &Error) -> &BudgetRefusal {
    match error {
        Error::Serde { source, .. } => source
            .downcast_ref::<BudgetRefusal>()
            .unwrap_or_else(|| panic!("not a budget refusal: {error}")),
        other => panic!("not a serde refusal: {other}"),
    }
}

fn legacy(text: &str) -> serde_json::Value {
    let value: serde_yaml_ng::Value = serde_yaml_ng::from_str(text).unwrap();
    serde_json::to_value(value).unwrap()
}

async fn read(text: &str, limits: &YamlLimits) -> Result<serde_yaml_ng::Value, Error> {
    parse_yaml_bytes_with(Path::new("d.yml"), text.as_bytes(), limits).await
}

fn with_source_bytes(source_bytes: usize) -> YamlLimits {
    YamlLimits {
        source_bytes,
        ..YamlLimits::SHARED
    }
}

#[tokio::test]
async fn an_in_limit_source_whose_corrected_text_is_longer_is_read_at_a_tight_custom_limit() {
    let doc = expanding(20);
    assert_eq!(doc.len(), 30);
    let value = read(&doc, &with_source_bytes(30)).await.unwrap();
    // The reader's value is the 1.0 reader's.
    assert_eq!(serde_json::to_value(&value).unwrap(), legacy(&doc));
    assert_eq!(value["k"].as_str().map(str::len), Some(20 + 3 + 1));
}

#[tokio::test]
async fn one_byte_over_a_tight_custom_limit_is_refused_with_the_length_that_was_read() {
    let doc = expanding(21);
    assert_eq!(doc.len(), 31);
    let error = read(&doc, &with_source_bytes(30)).await.unwrap_err();
    assert_eq!(
        refusal(&error),
        &BudgetRefusal {
            rule: "bytes",
            limit: 30,
            observed: 31
        }
    );
}

#[tokio::test]
async fn an_expanding_source_is_read_at_the_default_ceiling_and_refused_one_byte_over() {
    // 600,010 bytes: well inside 1 MiB as it arrived, 1,200,009 as its correction spells it.
    let half = expanding(600_000);
    assert_eq!(half.len(), 600_010);
    let value = read(&half, &YamlLimits::SHARED).await.unwrap();
    assert_eq!(value["k"].as_str().map(str::len), Some(600_000 + 3 + 1));
    assert_eq!(serde_json::to_value(&value).unwrap(), legacy(&half));

    // Exactly the ceiling is read (inclusive); one byte more is refused as the original length.
    let at = expanding(quotes_for(MAX_YAML_READ_SIZE));
    assert_eq!(at.len(), MAX_YAML_READ_SIZE);
    assert!(read(&at, &YamlLimits::SHARED).await.is_ok());
    let over = expanding(quotes_for(MAX_YAML_READ_SIZE) + 1);
    let error = read(&over, &YamlLimits::SHARED).await.unwrap_err();
    assert_eq!(
        refusal(&error),
        &BudgetRefusal {
            rule: "bytes",
            limit: MAX_YAML_READ_SIZE as u64,
            observed: MAX_YAML_READ_SIZE as u64 + 1
        }
    );
}

#[tokio::test]
async fn the_ledger_entry_point_agrees_with_the_default_one() {
    let doc = expanding(quotes_for(MAX_YAML_READ_SIZE));
    let mut ledger = SeparatorLedger::for_source(doc.len());
    let value = parse_yaml_bytes_scratch(
        Path::new("d.yml"),
        doc.as_bytes(),
        &YamlLimits::SHARED,
        &mut ledger,
    )
    .await
    .unwrap();
    assert_eq!(value["k"].as_str().map(str::len), Some(doc.len() - 6));
}

#[tokio::test]
async fn the_strict_reader_reads_an_expanding_source_at_its_ceiling() {
    // The strict reader refuses a raw LS outside a scalar value, and reads this one as the shared
    // reader does, under its own ceilings.
    for len in [600_010, MAX_YAML_READ_SIZE] {
        let doc = expanding(quotes_for(len));
        assert_eq!(doc.len(), len);
        let value = parse_definition_yaml_bytes(Path::new("d.yml"), doc.as_bytes())
            .await
            .unwrap();
        assert_eq!(value, legacy(&doc), "{len}");
    }
    let over = expanding(quotes_for(MAX_YAML_READ_SIZE) + 1);
    let error = parse_definition_yaml_bytes(Path::new("d.yml"), over.as_bytes())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("1 MiB"), "{error}");
}
