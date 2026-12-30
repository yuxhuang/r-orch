//! A result too large for one frame arrives as `result_chunk` parts closed by a
//! streamed summary, as in protocol 2. A read and an event stream take them,
//! and each returns the whole result or nothing.

use crate::MAX_STREAMED_RESULT_BYTES;
use crate::call::hex_sha256;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use orch_proto::frame::{MAX_DEPTH, Part, PartKind, StreamEncoding, StreamedResult, limits};
use orch_proto::ndjson;
use orch_proto::v3::response::OkFrame3;
use serde_json::value::RawValue;
use std::borrow::Cow;

/// A frame that does not fit the stream it arrived in.
#[derive(Debug)]
pub(super) struct Invalid;

/// Refuse an orphaned or malformed [`StreamedResult`] summary when zero
/// `result_chunk` parts arrived.
///
/// The protocol reserves the top-level `"streamed"` object key for
/// [`StreamedResult`] summaries; no operation returns an inline JSON object
/// carrying that top-level key. Positional array summaries (valid or
/// malformed) are also refused, while ordinary inline arrays and nested
/// objects are preserved.
pub(super) fn reject_orphaned_summary(ok: &RawValue) -> Result<(), Invalid> {
    let raw = ok.get();
    let trimmed = raw.trim_ascii_start();
    if trimmed.starts_with('{') {
        ndjson::check_depth(raw.as_bytes(), MAX_DEPTH).map_err(|_| Invalid)?;
        if has_top_level_streamed_key(raw)? {
            return Err(Invalid);
        }
        return Ok(());
    }
    if trimmed.starts_with('[') {
        ndjson::check_depth(raw.as_bytes(), MAX_DEPTH).map_err(|_| Invalid)?;
        if is_positional_summary(raw)? {
            return Err(Invalid);
        }
    }
    Ok(())
}

fn has_top_level_streamed_key(raw: &str) -> Result<bool, Invalid> {
    struct HasStreamedKey(bool);

    impl<'de> serde::Deserialize<'de> for HasStreamedKey {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct Visitor;

            impl<'de> serde::de::Visitor<'de> for Visitor {
                type Value = HasStreamedKey;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a JSON object")
                }

                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Self::Value, A::Error> {
                    let mut found = false;
                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        if key == "streamed" {
                            found = true;
                        }
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                    Ok(HasStreamedKey(found))
                }
            }

            deserializer.deserialize_map(Visitor)
        }
    }

    serde_json::from_str::<HasStreamedKey>(raw)
        .map(|found| found.0)
        .map_err(|_| Invalid)
}

fn is_positional_summary(raw: &str) -> Result<bool, Invalid> {
    if ndjson::decode::<StreamedResult>(raw.as_bytes()).is_ok() {
        return Ok(true);
    }

    enum Elem {
        Bool,
        Str(String),
        Int,
        Other,
    }

    impl<'de> serde::Deserialize<'de> for Elem {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct Visitor;

            impl<'de> serde::de::Visitor<'de> for Visitor {
                type Value = Elem;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a JSON value")
                }

                fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                    Ok(Elem::Bool)
                }

                fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                    Ok(Elem::Int)
                }

                fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                    Ok(Elem::Int)
                }

                fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                    Ok(Elem::Other)
                }

                fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
                    Ok(Elem::Str(value.to_owned()))
                }

                fn visit_unit<E>(self) -> Result<Self::Value, E> {
                    Ok(Elem::Other)
                }

                fn visit_seq<A: serde::de::SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<Self::Value, A::Error> {
                    while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                    Ok(Elem::Other)
                }

                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Self::Value, A::Error> {
                    while map
                        .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                        .is_some()
                    {}
                    Ok(Elem::Other)
                }
            }

            deserializer.deserialize_any(Visitor)
        }
    }

    struct PositionalSummary(bool);

    impl<'de> serde::Deserialize<'de> for PositionalSummary {
        fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct Visitor;

            impl<'de> serde::de::Visitor<'de> for Visitor {
                type Value = PositionalSummary;

                fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    f.write_str("a JSON array")
                }

                fn visit_seq<A: serde::de::SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> Result<Self::Value, A::Error> {
                    let Some(first) = seq.next_element::<Elem>()? else {
                        return Ok(PositionalSummary(false));
                    };
                    if !matches!(first, Elem::Bool) {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        return Ok(PositionalSummary(false));
                    }
                    let Some(second) = seq.next_element::<Elem>()? else {
                        return Ok(PositionalSummary(false));
                    };
                    if matches!(&second, Elem::Str(s) if s == "json_utf8") {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        return Ok(PositionalSummary(true));
                    }
                    let third = seq.next_element::<Elem>()?;
                    let fourth = seq.next_element::<Elem>()?;
                    let mut extra = false;
                    while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                        extra = true;
                    }
                    let looks_like_bad_encoding_summary = !extra
                        && matches!(second, Elem::Str(_))
                        && matches!(third, Some(Elem::Int))
                        && matches!(
                            fourth,
                            Some(Elem::Str(ref digest))
                                if digest.len() == 64
                                    && digest.bytes().all(|b| b.is_ascii_hexdigit())
                        );
                    Ok(PositionalSummary(looks_like_bad_encoding_summary))
                }
            }

            deserializer.deserialize_seq(Visitor)
        }
    }

    serde_json::from_str::<PositionalSummary>(raw)
        .map(|found| found.0)
        .map_err(|_| Invalid)
}

/// The chunks of one reply so far, at most
/// [`MAX_STREAMED_RESULT_BYTES`].
#[derive(Default)]
pub(super) struct Parts {
    bytes: Vec<u8>,
    next: u64,
}

impl Parts {
    /// Chunks that follow other parts of their request, the first numbered `n`.
    pub(super) fn starting_at(n: u64) -> Self {
        Self {
            bytes: Vec::new(),
            next: n,
        }
    }

    /// Take the next part of this request: numbered without a gap from the
    /// first one (zero for a read), and holding one chunk that is neither empty
    /// nor over the chunk bound.
    pub(super) fn push(&mut self, part: Part) -> Result<(), Invalid> {
        if part.kind != PartKind::ResultChunk || part.n != self.next {
            return Err(Invalid);
        }
        let encoded: String = ndjson::decode(part.data.get().as_bytes()).map_err(|_| Invalid)?;
        let chunk = STANDARD.decode(encoded).map_err(|_| Invalid)?;
        if chunk.is_empty()
            || chunk.len() > limits::MAX_CHUNK_BYTES
            || chunk.len() > MAX_STREAMED_RESULT_BYTES - self.bytes.len()
        {
            return Err(Invalid);
        }
        self.next = self.next.checked_add(1).ok_or(Invalid)?;
        self.bytes.extend_from_slice(&chunk);
        Ok(())
    }

    /// The request's terminal `ok`: as it came when no part preceded it (provided
    /// it is not an orphaned or malformed streamed summary), and otherwise
    /// with the reassembled bytes in place of their summary.
    pub(super) fn finish(self, mut terminal: OkFrame3) -> Result<OkFrame3, Invalid> {
        if terminal.replayed {
            return Err(Invalid);
        }
        // Every accepted chunk holds bytes.
        if self.bytes.is_empty() {
            reject_orphaned_summary(&terminal.ok)?;
            return Ok(terminal);
        }
        if !terminal.ok.get().trim_ascii_start().starts_with('{') {
            return Err(Invalid);
        }
        let summary: StreamedResult =
            ndjson::decode(terminal.ok.get().as_bytes()).map_err(|_| Invalid)?;
        if !summary.streamed
            || summary.encoding != StreamEncoding::JsonUtf8
            || summary.bytes != self.bytes.len() as u64
            || summary.sha256.as_str() != hex_sha256(&self.bytes)
        {
            return Err(Invalid);
        }
        ndjson::check_depth(&self.bytes, MAX_DEPTH).map_err(|_| Invalid)?;
        let text = String::from_utf8(self.bytes).map_err(|_| Invalid)?;
        terminal.ok = RawValue::from_string(text).map_err(|_| Invalid)?;
        Ok(terminal)
    }
}
