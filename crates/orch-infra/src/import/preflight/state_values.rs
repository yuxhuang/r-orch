//! Signed Q3 representability checks, performed before any destination mutation.
use super::check::Check;
use super::names::short;
use crate::import::memory::Catalogue;
use orch_domain::OrchestratorState;
use serde_json::{Value, value::RawValue};

/// Select the last top-level retry_queue without retaining or ordering unrelated
/// source keys. serde still parses all values; the whole-document bounds have
/// already been checked. Raw queue elements preserve byte identity for Q3.
struct RetrySource(Option<Box<RawValue>>);
impl<'de> serde::Deserialize<'de> for RetrySource {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> serde::de::Visitor<'de> for Fields {
            type Value = RetrySource;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a state object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut queue = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key == "retry_queue" {
                        queue = Some(map.next_value::<Box<RawValue>>()?);
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(RetrySource(queue))
            }
        }
        deserializer.deserialize_map(Fields)
    }
}

impl Check<'_> {
    pub(super) fn state_values(&mut self, bytes: &[u8], raw: &Value, state: &OrchestratorState) {
        let path = "state.json";
        if ["version", "pid", "started_at"]
            .iter()
            .any(|key| raw.get(key).is_some())
        {
            self.note(path, "state_metadata", None,
                "version, pid and started_at describe the former daemon; never live identity; original bytes remain in the untouched source");
        }
        let stats = &state.stats;
        let tokens = &stats.total_tokens;
        // These are the effective 1.0 values, including zero defaults. Historical
        // Runs are deliberately not inputs to this validation or initialization.
        for (field, value) in [
            ("total:runs", stats.total_runs),
            ("total:tasks_completed", stats.total_tasks_completed),
            ("total:tasks_failed", stats.total_tasks_failed),
            ("total:runtime_ms", stats.total_runtime_ms),
            ("total:tokens_input", tokens.input),
            ("total:tokens_output", tokens.output),
            ("total:tokens_reasoning", tokens.reasoning),
            ("total:tokens_cache_read", tokens.cache_read),
            ("total:tokens_cache_write", tokens.cache_write),
        ] {
            if i64::try_from(value).is_err() {
                self.refuse(
                    path,
                    "state_total_range",
                    Some(i64::MAX as u64),
                    Some(value.to_string()),
                    &format!("historical counter {field} exceeds the signed range"),
                );
            }
        }
        let sum =
            u128::from(tokens.input) + u128::from(tokens.output) + u128::from(tokens.reasoning);
        if sum > i64::MAX as u128 {
            self.refuse(path, "state_total_sum", Some(i64::MAX as u64), Some(sum.to_string()),
                "the historical input + output + reasoning total exceeds the signed range; caches are independent");
        } else if raw.pointer("/stats/total_tokens/total").is_some()
            && u128::from(tokens.total) != sum
        {
            self.refuse(path, "state_total_mismatch", None, None,
                "explicit historical token total differs from input + output + reasoning; caches are excluded");
        }

        // from_raw intentionally defaults an entire undecodable queue to empty.
        // For an effective nonempty queue, retain the original object bytes so
        // semantically equal but byte-different repeats cannot choose a winner.
        if state.retry_queue.is_empty() {
            return;
        }
        let source = serde_json::from_slice::<RetrySource>(bytes)
            .ok()
            .and_then(|fields| fields.0)
            .and_then(|queue| serde_json::from_str::<Vec<Box<RawValue>>>(queue.get()).ok());
        let Some(source) = source.filter(|entries| entries.len() == state.retry_queue.len()) else {
            self.refuse(
                path,
                "state_retry_source",
                None,
                None,
                "effective retry queue has no exact source representation",
            );
            return;
        };
        let mut seen = Catalogue::new();
        let mut duplicates = 0u64;
        for (position, (entry, original)) in state.retry_queue.iter().zip(&source).enumerate() {
            if entry.attempt == 0 || entry.task_id.is_empty() {
                self.refuse(path, "state_retry_attempt", None, None,
                    &format!("retry task {} at queue position {position} requires a nonempty task and a positive attempt", short(&entry.task_id)));
            }
            crate::import::work::add(
                crate::import::work::Counter::StateIndexKeyBytes,
                (entry.task_id.len() + 1) as u64,
            );
            if let Some(&(first, bytes)) = seen.get_key(entry.task_id.as_str()) {
                if bytes == original.get() && entry.attempt > 0 {
                    duplicates += 1;
                    self.counts().retry_duplicate_entries += 1;
                } else {
                    self.refuse(path, "state_retry_conflict", None, None,
                        &format!("retry task {} differs at queue positions {first} and {position}; neither entry wins", short(&entry.task_id)));
                }
                continue;
            }
            seen.insert(entry.task_id.clone(), (position, original.get()));
            let conversion = match deadline(&entry.due_at) {
                Ok(Deadline::Exact(_)) => continue,
                Ok(Deadline::Rounded(_)) => (
                    "state_retry_rounded",
                    "positive fractional milliseconds round up",
                ),
                Ok(Deadline::BeforeEpoch) => (
                    "state_retry_pre_epoch",
                    "pre-epoch deadline becomes immediately due at zero",
                ),
                Ok(Deadline::Unparseable) => (
                    "state_retry_unparseable",
                    "unparseable deadline becomes immediately due at zero",
                ),
                Err(()) => {
                    self.refuse(path, "state_retry_deadline_range", Some(i64::MAX as u64), None,
                        &format!("retry task {} at queue position {position} has a valid deadline whose ceiling exceeds the signed range", short(&entry.task_id)));
                    continue;
                }
            };
            match conversion.0 {
                "state_retry_rounded" => self.counts().retry_rounded_deadlines += 1,
                "state_retry_pre_epoch" => self.counts().retry_pre_epoch_deadlines += 1,
                "state_retry_unparseable" => self.counts().retry_unparseable_deadlines += 1,
                _ => unreachable!("deadline note class"),
            }
            self.note(path, conversion.0, Some(position.to_string()), conversion.1);
        }
        if duplicates > 0 {
            self.note(path, "state_retry_duplicate", Some(duplicates.to_string()),
                "byte-identical positive-attempt retry duplicates collapse to their first occurrence");
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Deadline {
    Unparseable,
    BeforeEpoch,
    Exact(i64),
    Rounded(i64),
}

pub(super) fn deadline(text: &str) -> Result<Deadline, ()> {
    let Some((whole, fraction)) = instant(text) else {
        return Ok(Deadline::Unparseable);
    };
    ceiling_millis(whole, fraction)
}

// The source clock is the grammar/calendar authority, including its rollover
// and hour-24 rules. Its millisecond result alone loses positive submillisecond
// precision; the binding source-compatibility and precision requirements require
// retaining the original decimal digits alongside its whole-second component.
fn instant(text: &str) -> Option<(i128, &str)> {
    let millis = orch_core::clock::epoch_ms_from_iso(text)?;
    let fraction = text.split_once('.').map_or("", |(_, tail)| {
        let end = tail.bytes().take_while(u8::is_ascii_digit).count();
        &tail[..end]
    });
    Some((i128::from(millis.div_euclid(1000)), fraction))
}

fn ceiling_millis(seconds: i128, fraction: &str) -> Result<Deadline, ()> {
    if seconds < 0 {
        return Ok(Deadline::BeforeEpoch);
    }
    let mut millis = 0i128;
    for index in 0..3 {
        millis = millis * 10 + i128::from(fraction.as_bytes().get(index).map_or(0, |b| b - b'0'));
    }
    let rounded = fraction
        .as_bytes()
        .get(3..)
        .is_some_and(|tail| tail.iter().any(|&b| b != b'0'));
    let value = seconds
        .checked_mul(1000)
        .and_then(|base| base.checked_add(millis))
        .and_then(|base| base.checked_add(i128::from(rounded)))
        .and_then(|value| i64::try_from(value).ok())
        .ok_or(())?;
    Ok(if rounded {
        Deadline::Rounded(value)
    } else {
        Deadline::Exact(value)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_deadlines_keep_the_actual_source_clock_grammar_and_calendar() {
        for text in [
            "2050-01-01",
            "2050-01-01T00:00Z",
            "2050-01-01 00:00:00Z",
            "2050-01-01T00:00:00+0000",
            "+002050-01-01T00:00:00Z",
            "2050-01-01T24:00:00Z",
            "2050-02-30T00:00:00Z",
            "+010000-01-01T00:00:00Z",
            "1900-02-29T00:00:00Z",
        ] {
            let expected = orch_core::clock::epoch_ms_from_iso(text).unwrap();
            assert_eq!(
                deadline(text),
                Ok(if expected < 0 {
                    Deadline::BeforeEpoch
                } else {
                    Deadline::Exact(expected)
                }),
                "{text}"
            );
        }
        for text in [
            "2016-12-31T23:59:60Z",
            "2050-01-01T00:00:00",
            "2050-01-01T24:00:00.001Z",
            "2050-01-01T00:00:00Z\n",
        ] {
            assert_eq!(orch_core::clock::epoch_ms_from_iso(text), None);
            assert_eq!(deadline(text), Ok(Deadline::Unparseable), "{text}");
        }
        assert_eq!(
            deadline("+010000-01-01T00:00:00.000000000001+0000"),
            Ok(Deadline::Rounded(253402300800001))
        );
        // The source clock checks hour 24 against truncated milliseconds. Keep
        // that admission while retaining the original positive fractional part.
        assert_eq!(
            deadline("1970-01-01T24:00:00.000000000001Z"),
            Ok(Deadline::Rounded(86400001))
        );
    }

    #[test]
    fn exact_retry_deadlines_preserve_precision_and_checked_signed_boundaries() {
        for (text, expected) in [
            ("bad", Deadline::Unparseable),
            // The source clock rejects leap seconds.
            ("2016-12-31T23:59:60Z", Deadline::Unparseable),
            ("1970-01-01T00:00:00Z", Deadline::Exact(0)),
            ("1969-12-31T23:59:59.999999999Z", Deadline::BeforeEpoch),
            ("1970-01-01T00:00:00.000000001Z", Deadline::Rounded(1)),
            (
                "1970-01-01T01:00:00.0010000000000000000001+01:00",
                Deadline::Rounded(2),
            ),
            ("1970-01-01T00:00:01.002000Z", Deadline::Exact(1002)),
            (
                "9999-12-31T23:59:59.99999999999999999999Z",
                Deadline::Rounded(253402300800000),
            ),
        ] {
            assert_eq!(deadline(text), Ok(expected), "{text}");
        }
        assert_eq!(
            ceiling_millis(9223372036854775, "807"),
            Ok(Deadline::Exact(i64::MAX))
        );
        assert_eq!(
            ceiling_millis(9223372036854775, "80700000000000000001"),
            Err(())
        );
        assert_eq!(ceiling_millis(9223372036854775, "808"), Err(()));
        assert_eq!(ceiling_millis(i128::MAX, ""), Err(()));
        assert_eq!(ceiling_millis(i128::MIN, "9"), Ok(Deadline::BeforeEpoch));
    }
}
