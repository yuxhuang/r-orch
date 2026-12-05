//! Directory imports are legacy input, regardless of any claimed format or identity.
use super::document::{Limits, Refusal, check_json};
use serde::{Deserialize, de};
use serde_json::value::RawValue;
use std::fmt;

/// Budget the original bytes, remove only the legacy-unknown top-level identity,
/// then use the typed Run decoder. Callers hash the original bytes, never this view.
/// Native export decoding must not use this reader.
pub(super) fn decode(bytes: &[u8]) -> Result<(orch_domain::Run, bool), Refusal> {
    check_json(bytes, Limits::JSON)?;
    let document: LegacyDocument =
        serde_json::from_slice(bytes).map_err(|e| Refusal::invalid("type", e))?;
    let run = serde_json::from_str(&document.json).map_err(|e| Refusal::invalid("type", e))?;
    Ok((run, document.discarded))
}

struct LegacyDocument {
    json: String,
    discarded: bool,
}
impl<'de> Deserialize<'de> for LegacyDocument {
    fn deserialize<D: de::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        struct Members;
        impl<'de> de::Visitor<'de> for Members {
            type Value = LegacyDocument;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a legacy Run object")
            }
            fn visit_map<M: de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut json = String::from("{");
                let mut discarded = false;
                while let Some(key) = map.next_key::<String>()? {
                    let value = map.next_value::<Box<RawValue>>()?;
                    if key == "process_start" {
                        discarded = true;
                        continue;
                    }
                    if json.len() > 1 {
                        json.push(',');
                    }
                    // Keep repeated known members: a Value/map intermediary would
                    // make a formerly invalid duplicate silently become last-wins.
                    json.push_str(&serde_json::to_string(&key).map_err(de::Error::custom)?);
                    json.push(':');
                    json.push_str(value.get());
                }
                json.push('}');
                Ok(LegacyDocument { json, discarded })
            }
        }
        decoder.deserialize_map(Members)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn run() -> serde_json::Value {
        json!({"id":"run","task_id":"task","agent_id":"agent","attempt":0,
            "status":"succeeded","started_at":"opaque","workspace_path":"/never/open",
            "prompt":"exact é\ntext", "pid":123,
            "tokens":{"input":0,"output":0,"reasoning":0,"total":18446744073709551615u64,
                "cache_read":0,"cache_write":0}})
    }
    #[test]
    fn identity_is_removed_before_typed_decoding_for_every_json_type() {
        let expected: orch_domain::Run = serde_json::from_value(run()).unwrap();
        for identity in [
            json!(123),
            json!("linux:boot:123"),
            json!({"pid":123}),
            json!(["nested"]),
            json!(true),
            json!(null),
        ] {
            let mut value = run();
            value["process_start"] = identity;
            let bytes = serde_json::to_vec(&value).unwrap();
            let document: LegacyDocument = serde_json::from_slice(&bytes).unwrap();
            assert!(
                !serde_json::from_str::<serde_json::Value>(&document.json)
                    .unwrap()
                    .as_object()
                    .unwrap()
                    .contains_key("process_start")
            );
            assert_eq!(decode(&bytes).unwrap(), (expected.clone(), true));
        }
        assert_eq!(
            decode(&serde_json::to_vec(&run()).unwrap()).unwrap(),
            (expected, false)
        );
    }
    #[test]
    fn escaped_and_repeated_identity_keys_are_all_ignored_but_nested_keys_remain() {
        let bytes =
            br#"{"process_start":123,"process_\u0073tart":{"x":1},"extra":{"process_start":"nested"}}"#;
        let document: LegacyDocument = serde_json::from_slice(bytes).unwrap();
        assert!(document.discarded);
        assert_eq!(document.json, r#"{"extra":{"process_start":"nested"}}"#);
    }
    #[test]
    fn recognized_duplicates_and_invalid_values_remain_errors() {
        let valid = serde_json::to_string(&run()).unwrap();
        for invalid in [
            valid.replacen("\"attempt\":0", "\"attempt\":0,\"attempt\":1", 1),
            valid.replacen("\"attempt\":0", "\"attempt\":-1", 1),
        ] {
            let bytes = invalid.replacen('{', "{\"process_start\":123,", 1);
            assert!(decode(bytes.as_bytes()).is_err());
        }
    }
    #[test]
    fn budget_and_syntax_checks_apply_even_to_discarded_identity() {
        let deep = format!(
            "{{\"process_start\":{}0{}}}",
            "[".repeat(65),
            "]".repeat(65)
        );
        assert_eq!(decode(deep.as_bytes()).unwrap_err().rule, "depth");
        for invalid in [
            b"{} trailing".as_slice(),
            b"[]",
            b"null",
            b"{\"process_start\":}",
        ] {
            assert!(decode(invalid).is_err());
        }
    }
}
