//! Signed Q3 representability checks, performed before any destination mutation.
use super::check::Check;
use super::names::short;
use crate::import::memory::{AdmittedCatalogue, Budget, Mechanism, MemoryFailure, Reservation};
use orch_domain::{OrchestratorState, RetryEntry};
use serde::de::{DeserializeSeed, Deserializer as _, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Deserializer, Value, value::RawValue};
use std::{
    fmt::{self, Write as _},
    mem::size_of,
};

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
        // Every capacity below is reserved on the invocation's ledger before it is
        // allocated; the guards live as long as the borrows they pay for.
        let source = match retry_source(&self.options.budget, bytes, raw, state.retry_queue.len()) {
            Ok(source) => source,
            Err(failure) => {
                self.memory_refusal(path, failure);
                return;
            }
        };
        let Some((source, _source_held)) = source else {
            self.refuse(
                path,
                "state_retry_source",
                None,
                None,
                "effective retry queue has no exact source representation",
            );
            return;
        };
        let (first_of, _first_held) =
            match first_positions(&self.options.budget, &state.retry_queue) {
                Ok(first) => first,
                Err(failure) => {
                    self.memory_refusal(path, failure);
                    return;
                }
            };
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
            let first = first_of[position];
            if first != position {
                if source[first].get() == original.get() && entry.attempt > 0 {
                    duplicates += 1;
                    self.counts().retry_duplicate_entries += 1;
                } else {
                    self.refuse(path, "state_retry_conflict", None, None,
                        &format!("retry task {} differs at queue positions {first} and {position}; neither entry wins", short(&entry.task_id)));
                }
                continue;
            }
            if self
                .long_text_notes(
                    path,
                    &format!("/retry_queue/{position}/error"),
                    &entry.error,
                )
                .is_err()
            {
                self.refuse(
                    path,
                    "state_retry_source",
                    None,
                    None,
                    "a retry error cannot be measured",
                );
                return;
            }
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

/// Decoded member names that escape their text are rebuilt in a growing buffer;
/// while it moves, the old and the new block coexist. Charge three times the
/// longest decoded name, plus the smallest block, before any name is read.
const NAME_BUFFER_GROWTH: u64 = 3;
const NAME_BUFFER_MINIMUM: u64 = 8;

/// The original text of each effective retry entry, in queue order, borrowed from
/// the bytes already held. Only the slot vector is allocated: `expected` is the
/// decoded queue's length, so the vector is exact, never grows and is reserved
/// first. `None`: the queue text does not have exactly that many elements.
fn retry_source<'b>(
    budget: &Budget,
    bytes: &'b [u8],
    raw: &Value,
    expected: usize,
) -> Result<Option<(Vec<&'b RawValue>, Reservation)>, MemoryFailure> {
    let overflow = || budget.overflow(Mechanism::Orch);
    let slots = (expected as u64)
        .checked_mul(size_of::<&RawValue>() as u64)
        .ok_or_else(overflow)?;
    // The decoded document has already decoded every member name the same way.
    let longest = raw
        .as_object()
        .and_then(|members| members.keys().map(String::len).max())
        .unwrap_or(0) as u64;
    let name_buffer = longest
        .checked_mul(NAME_BUFFER_GROWTH)
        .and_then(|bytes| bytes.checked_add(NAME_BUFFER_MINIMUM))
        .ok_or_else(overflow)?;
    let held = budget.reserve(Mechanism::Orch, slots)?;
    let names = budget.reserve(Mechanism::Orch, name_buffer)?;
    let Some(queue) = top_level_queue(bytes) else {
        return Ok(None);
    };
    drop(names);
    let mut entries = Vec::with_capacity(expected);
    let mut elements = Deserializer::from_str(queue.get());
    let walked = elements.deserialize_seq(Elements {
        out: &mut entries,
        limit: expected,
    });
    Ok((walked.is_ok() && entries.len() == expected).then_some((entries, held)))
}

/// The last `retry_queue` member of the top-level object, as the text it has in
/// `bytes`. A repeated name is won by its last member, as in a decoded map.
fn top_level_queue(bytes: &[u8]) -> Option<&RawValue> {
    let mut document = Deserializer::from_slice(bytes);
    let queue = document.deserialize_map(Members).ok()?;
    document.end().ok()?;
    queue
}

struct Members;
impl<'de> Visitor<'de> for Members {
    type Value = Option<&'de RawValue>;
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("the state object")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut queue = None;
        while let Some(is_queue) = map.next_key_seed(IsQueue)? {
            if is_queue {
                queue = Some(map.next_value::<&'de RawValue>()?);
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(queue)
    }
}

/// A member name compared where it is decoded; no name is kept.
struct IsQueue;
impl<'de> DeserializeSeed<'de> for IsQueue {
    type Value = bool;
    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_str(self)
    }
}
impl Visitor<'_> for IsQueue {
    type Value = bool;
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a member name")
    }
    fn visit_str<E>(self, name: &str) -> Result<bool, E> {
        Ok(name == "retry_queue")
    }
}

/// Fills a vector that was sized for exactly `limit` elements; one more fails.
struct Elements<'v, 'a> {
    out: &'v mut Vec<&'a RawValue>,
    limit: usize,
}
impl<'de, 'v> Visitor<'de> for Elements<'v, 'de> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("the retry queue")
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while let Some(entry) = seq.next_element::<&'de RawValue>()? {
            if self.out.len() == self.limit {
                return Err(serde::de::Error::custom(
                    "more entries than the queue holds",
                ));
            }
            self.out.push(entry);
        }
        Ok(())
    }
}

/// For every queue position, the position of the first entry with the same task
/// id (its own when it is the first). Byte-order trie work, linear in the bytes of
/// the ids: the ids are keyed with their zero-padded position, which makes every
/// key unique and puts the first position of each id first in the trie's order.
/// The labels, the positions and the index are reserved before they are built.
fn first_positions(
    budget: &Budget,
    queue: &[RetryEntry],
) -> Result<(Vec<usize>, Reservation), MemoryFailure> {
    let overflow = || budget.overflow(Mechanism::Orch);
    let count = queue.len();
    let width = count.max(1).ilog10() as usize + 1;
    let labels_bytes = count.checked_mul(width).ok_or_else(overflow)?;
    let positions_bytes = count.checked_mul(size_of::<usize>()).ok_or_else(overflow)?;
    let held = budget.reserve(Mechanism::Orch, positions_bytes as u64)?;
    let _labels_held = budget.reserve(Mechanism::Orch, labels_bytes as u64)?;
    let mut labels = String::with_capacity(labels_bytes);
    for position in 0..count {
        write!(labels, "{position:0width$}").map_err(|_| overflow())?;
    }
    let label = |position: usize| &labels[position * width..(position + 1) * width];
    let index = AdmittedCatalogue::<(String, String), (String, Option<u64>)>::build_projected(
        budget,
        queue.iter().enumerate().map(|(position, entry)| {
            (
                (entry.task_id.as_str(), label(position)),
                ("", Some(position as u64)),
            )
        }),
    )
    .map_err(|error| match error {
        crate::import::memory::CatalogueError::Memory(failure) => failure,
        // Positions are distinct, so neither can occur; refuse closed if one does.
        _ => overflow(),
    })?;
    let mut first_of = vec![0; count];
    let mut group: Option<(&str, usize)> = None;
    for ((id, _), (_, position)) in index.iter() {
        let position = position.map_or(count, |p| p as usize);
        let Some(slot) = first_of.get_mut(position) else {
            return Err(overflow());
        };
        match group {
            Some((previous, first)) if previous == id => *slot = first,
            _ => {
                group = Some((id, position));
                *slot = position;
            }
        }
    }
    Ok((first_of, held))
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
    use crate::import::memory::MemoryLimit;

    fn entry(id: String) -> RetryEntry {
        RetryEntry {
            task_id: id,
            attempt: 1,
            due_at: String::new(),
            error: String::new(),
        }
    }

    #[test]
    fn first_positions_agree_with_an_ordered_map_for_prefixes_nuls_and_empty_ids() {
        // A deterministic soup over a tiny alphabet: many shared prefixes, repeats,
        // embedded NULs, multi-byte characters and empty ids.
        let alphabet = ["a", "b", "\u{0}", "é"];
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let queue: Vec<_> = (0..3000)
            .map(|_| {
                let length = next() % 6;
                entry(
                    (0..length)
                        .map(|_| alphabet[(next() % 4) as usize])
                        .collect(),
                )
            })
            .collect();
        let mut seen = std::collections::BTreeMap::new();
        let expected: Vec<_> = queue
            .iter()
            .enumerate()
            .map(|(position, e)| *seen.entry(e.task_id.as_str()).or_insert(position))
            .collect();
        assert!(expected.iter().enumerate().any(|(p, f)| p != *f));
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let (first_of, held) = first_positions(&budget, &queue).unwrap();
        assert_eq!(first_of, expected);
        assert_eq!(
            budget.remaining().unwrap(),
            MemoryLimit::DEFAULT.bytes() - held.bytes(),
            "only the positions outlive the call"
        );
        drop(held);
        assert_eq!(budget.remaining().unwrap(), MemoryLimit::DEFAULT.bytes());
        let (single, _) = first_positions(&budget, &queue[..1]).unwrap();
        assert_eq!(single, [0]);
    }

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

    /// The retry owners are reserved whole before they are built: the position index
    /// and the slot vector, and the member-name buffer. The whole-run tests cannot
    /// isolate them, because the check's state phases hold more than they do.
    mod owners {
        use super::*;
        use crate::import::memory::MemoryLimit;

        fn budget(bytes: u64) -> Budget {
            Budget::new(bytes.to_string().parse::<MemoryLimit>().unwrap())
        }

        #[test]
        fn the_position_index_is_reserved_exactly_and_one_byte_less_is_refused() {
            let ids = ["a", "ab", "a", "b", "c", "ab"];
            let count = ids.len() as u64;
            let width = u64::from(count.max(1).ilog10()) + 1;
            let keys = ids.iter().map(|id| id.len() as u64).sum::<u64>() + count * width;
            let positions = count * size_of::<usize>() as u64;
            let exact = positions
                + count * width
                + AdmittedCatalogue::<(String, String), (String, Option<u64>)>::working_bytes(
                    count, keys, 0,
                )
                .unwrap();
            let queue: Vec<_> = ids.iter().map(|id| entry((*id).into())).collect();
            let b = budget(exact);
            let (first, held) = first_positions(&b, &queue).unwrap();
            assert_eq!(first, [0, 1, 0, 3, 4, 1]);
            assert_eq!(held.bytes(), positions);
            assert_eq!(
                b.remaining().unwrap(),
                exact - positions,
                "only the positions outlive the call"
            );
            drop(held);
            assert_eq!(b.remaining().unwrap(), exact);
            let short = budget(exact - 1);
            let error = first_positions(&short, &queue).unwrap_err();
            assert_eq!(error.observed, Some(exact));
            assert_eq!(short.remaining().unwrap(), exact - 1, "nothing leaked");
        }

        #[test]
        fn the_member_name_buffer_and_slots_are_reserved_before_the_queue_is_read() {
            let bytes = br#"{"retry_queue":[{"task_id":"t"}],"x":1}"#;
            let raw: Value = serde_json::from_slice(bytes).unwrap();
            let slots = size_of::<&RawValue>() as u64;
            let exact =
                slots + NAME_BUFFER_GROWTH * "retry_queue".len() as u64 + NAME_BUFFER_MINIMUM;
            let b = budget(exact);
            let (source, held) = retry_source(&b, bytes, &raw, 1).unwrap().unwrap();
            assert_eq!(source.len(), 1);
            assert_eq!(held.bytes(), slots);
            assert_eq!(
                b.remaining().unwrap(),
                exact - slots,
                "the name buffer is gone"
            );
            drop(held);
            let short = budget(exact - 1);
            let error = retry_source(&short, bytes, &raw, 1).unwrap_err();
            assert_eq!(error.observed, Some(exact));
            assert_eq!(short.remaining().unwrap(), exact - 1, "nothing leaked");
        }
    }
}
