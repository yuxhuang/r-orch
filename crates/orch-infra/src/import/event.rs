//! Bounded JSONL reader: rejected consecutive lines become one gap.
//!
//! Every owner this stream creates is reserved on the invocation's `Budget` before
//! it allocates (E38 G1), and released by drop: the reader and line buffers for the
//! life of the stream, for each line the structural check's working set while the
//! check runs, and for each row its retained tree plus the scratch that decoding and
//! the readback check need. A reservation failure is a distinct `EventError::Memory`;
//! it is never an `event_readback` refusal or a gap.
use super::document::{Limits, Refusal, check_json, check_json_working};
use super::literal::Literal;
use super::memory::{Budget, Mechanism, MemoryFailure, Reservation};
use std::io::{BufRead, BufReader, Read};

/// Source-derived working envelopes, not measurements of RSS and not an allocator
/// proof. The tree rate is checked by `calibration_tests` against measured trees.
pub(crate) mod charge {
    use super::Limits;

    /// Bytes charged per source byte for the decoded `serde_json::Value` tree of a
    /// line. `size_of::<Value>()` is 72 and a one-element array costs one four-slot
    /// `Vec` (304 B) for two source bytes, so the structural worst case under the
    /// depth limit of 64 is 152; the measured worst case is 149.1. The earlier 128 was
    /// below the measurement.
    pub(crate) const TREE_BYTES_PER_SOURCE_BYTE: u64 = 192;
    /// serde_json's escape scratch: it grows by doubling up to the longest string
    /// (at most one line, 65,536 bytes), so old plus new capacity is below 3 x 65,536.
    pub(crate) const PARSE_SCRATCH: u64 = 196_608;
    pub(crate) const READER_BUFFER: usize = 8192;

    pub(crate) fn tree(line_len: usize) -> Option<u64> {
        u64::try_from(line_len)
            .ok()?
            .checked_mul(TREE_BYTES_PER_SOURCE_BYTE)
    }
    /// The reader buffer plus the line buffer. The line grows with
    /// `try_reserve_exact`, so old and new blocks coexist: twice `bytes + 1`.
    pub(crate) fn line_working(limits: &Limits) -> Option<u64> {
        let line = u64::try_from(limits.bytes)
            .ok()?
            .checked_add(1)?
            .checked_mul(2)?;
        line.checked_add(READER_BUFFER as u64)
    }
}

/// How one checked physical line becomes a row. Production lines are `RunEvent`s;
/// the stream stays generic so its line handling can be tested on scalar rows.
pub(crate) trait Decode: Sized {
    fn decode(line: &[u8]) -> Result<Self, serde_json::Error>;
    /// Whether the row, once stored, reads back as this value. A decoded row that
    /// does not is refused outright, not skipped as a gap: the stream ends with
    /// the refusal (E37, `readback`).
    fn reads_back(&self) -> bool {
        true
    }
    /// Bytes the decoded row keeps live for as long as its consumer holds it.
    /// `None` is a checked-arithmetic overflow.
    fn retained_bytes(line_len: usize) -> Option<u64> {
        charge::tree(line_len)
    }
    /// Bytes that decoding and `reads_back` need while the row is built and
    /// checked; released as soon as `reads_back` returns. This is the handoff to
    /// the readback check: the stream reserves it before the check runs and holds
    /// it across the call, so the check itself stays free of the ledger.
    fn transient_bytes(_line_len: usize) -> Option<u64> {
        Some(charge::PARSE_SCRATCH)
    }
}

/// The field list, names and shapes of `RunEvent`, with `data` read literally.
/// Reading `RunEvent` itself would decode `data` through `Value`, whose
/// raw-token branch re-parses a member as a new, unchecked document.
#[derive(serde::Deserialize)]
struct Line {
    timestamp: String,
    #[serde(rename = "type")]
    event_type: orch_domain::run::RunEventType,
    data: Literal,
}
impl Decode for orch_domain::RunEvent {
    fn decode(line: &[u8]) -> Result<Self, serde_json::Error> {
        let Line {
            timestamp,
            event_type,
            data: Literal(data),
        } = serde_json::from_slice(line)?;
        // A struct expression, so a field added to `RunEvent` fails to compile here
        // until the mirror above reads it.
        Ok(orch_domain::RunEvent {
            timestamp,
            event_type,
            data,
        })
    }
    fn reads_back(&self) -> bool {
        super::readback::reads_back(self)
    }
    /// The parse scratch that decoding needs, plus `readback::transient_bound` for
    /// the lockstep readback check (one exact encode buffer, the parser's string
    /// scratch and one error value; no second tree). Decoding and the check run one
    /// after the other, so the sum covers both with room to spare. A `line_len` too
    /// large for `u64` is an overflow, like every other charge.
    fn transient_bytes(line_len: usize) -> Option<u64> {
        charge::PARSE_SCRATCH
            .checked_add(u64::try_from(super::readback::transient_bound(line_len)).ok()?)
    }
}
#[cfg(test)]
impl Decode for serde_json::Value {
    fn decode(line: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice::<Literal>(line).map(|literal| literal.0)
    }
}
#[cfg(test)]
impl Decode for u64 {
    fn decode(line: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(line)
    }
}

#[derive(Debug, PartialEq)]
pub enum EventItem<T> {
    Event { line: u64, value: T },
    Gap { first: u64, last: u64 },
}

/// Why the stream ended. Keeping the two apart is the point: a ledger refusal must
/// never be reported as a legacy event that would not read back.
#[derive(Debug)]
pub(crate) enum EventError {
    Refusal(Refusal),
    Memory(MemoryFailure),
}
impl From<Refusal> for EventError {
    fn from(refusal: Refusal) -> Self {
        Self::Refusal(refusal)
    }
}
impl From<MemoryFailure> for EventError {
    fn from(failure: MemoryFailure) -> Self {
        Self::Memory(failure)
    }
}

/// One item with the charge for the row it carries (none for a gap). Dropping the
/// charge releases it; a batch absorbs the charges of its rows.
#[derive(Debug)]
pub(crate) struct Charged<T> {
    pub(crate) item: EventItem<T>,
    pub(crate) held: Option<Reservation>,
}

/// Retains at most `line_bytes + 1` bytes of a line, even without a newline.
/// Dropping the stream stops reading; consumers control batching and disk checks.
pub(crate) struct EventStream<R, T> {
    reader: BufReader<R>,
    limits: Limits,
    line: u64,
    pending: Option<Charged<T>>,
    finished: bool,
    budget: Budget,
    /// Reader and line buffer, charged before either exists.
    _working: Reservation,
}
impl<R: Read, T: Decode> EventStream<R, T> {
    pub(crate) fn with_budget(
        reader: R,
        limits: Limits,
        budget: &Budget,
    ) -> Result<Self, MemoryFailure> {
        let bytes =
            charge::line_working(&limits).ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let working = budget.reserve(Mechanism::Orch, bytes)?;
        Ok(Self {
            reader: BufReader::with_capacity(charge::READER_BUFFER, reader),
            limits,
            line: 0,
            pending: None,
            finished: false,
            budget: budget.clone(),
            _working: working,
        })
    }
    /// Whether one line passes `check_json`. The check's working set is reserved
    /// before it runs and held until it returns, whether it accepts or refuses the
    /// line, so a line that is not valid JSON is a gap and never an unreserved
    /// allocation; a reservation the ledger refuses is `EventError::Memory`. A line
    /// over the byte limit is not valid and the check is not called for it.
    fn structurally_valid(&self, bytes: &[u8]) -> Result<bool, MemoryFailure> {
        self.checked_with(bytes, check_json)
    }
    /// `structurally_valid` with the check passed in, so a test can look at the
    /// ledger while the check runs, or see that it does not run. Production passes
    /// `check_json`.
    fn checked_with(
        &self,
        bytes: &[u8],
        check: impl FnOnce(&[u8], Limits) -> Result<(), Refusal>,
    ) -> Result<bool, MemoryFailure> {
        let working = check_json_working(bytes.len(), self.limits)
            .ok_or_else(|| self.budget.overflow(Mechanism::Orch))?;
        // A line the check would refuse before it allocates needs nothing, and the
        // check must not run: refusing it builds a formatted error `String` that no
        // reservation covers. It is a gap, the same answer the refusal gave.
        if working == 0 {
            return Ok(false);
        }
        let _held = self.budget.reserve(Mechanism::Orch, working)?;
        Ok(check(bytes, self.limits).is_ok())
    }
    /// Reserve, decode and check one line that passed `check_json`. `Ok(None)` is a
    /// line that is not a row (a gap). The reservation precedes the first
    /// allocation it covers and is held across `reads_back`; the part that only the
    /// build and the check need is released before the row is returned.
    fn admit(&self, bytes: &[u8]) -> Result<Option<(T, Reservation)>, EventError> {
        let overflow = || self.budget.overflow(Mechanism::Orch);
        let retained = T::retained_bytes(bytes.len()).ok_or_else(overflow)?;
        let transient = T::transient_bytes(bytes.len()).ok_or_else(overflow)?;
        let total = retained.checked_add(transient).ok_or_else(overflow)?;
        let mut held = self.budget.reserve(Mechanism::Orch, total)?;
        let Ok(value) = T::decode(bytes) else {
            return Ok(None);
        };
        // Before the event is returned, so no consumer batches or writes it.
        if !value.reads_back() {
            return Err(super::readback::refusal(self.line).into());
        }
        drop(held.split_off(transient));
        Ok(Some((value, held)))
    }
    pub(crate) fn reader(&self) -> &R {
        self.reader.get_ref()
    }
    fn line(&mut self) -> Result<Option<Vec<u8>>, Refusal> {
        let mut bytes = Vec::new();
        let ceiling = self.limits.bytes.saturating_add(1);
        let mut seen = false;
        loop {
            let chunk = match self.reader.fill_buf() {
                Ok(chunk) => chunk,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(Refusal::invalid("io", error)),
            };
            if chunk.is_empty() {
                return Ok(seen.then_some(bytes));
            }
            seen = true;
            let newline = chunk.iter().position(|b| *b == b'\n');
            let count = newline.unwrap_or(chunk.len());
            let retain = count.min(ceiling.saturating_sub(bytes.len()));
            let next = bytes
                .len()
                .checked_add(retain)
                .filter(|&next| next <= ceiling)
                .ok_or_else(|| Refusal::invalid("allocation", "event line capacity overflow"))?;
            // Avoid Vec's geometric growth, including the limit+1 oversize
            // marker. Allocator rounding and old/new realloc overlap remain
            // separate physical budget terms.
            bytes
                .try_reserve_exact(next - bytes.len())
                .map_err(|_| Refusal::invalid("allocation", "event line allocation refused"))?;
            bytes.extend_from_slice(&chunk[..retain]);
            self.reader.consume(count + usize::from(newline.is_some()));
            if newline.is_some() {
                return Ok(Some(bytes));
            }
        }
    }
}
/// The stream without its ledger, for tests of line handling that look only at items
/// and refusals: a ledger of its own at the default selection. Production code uses
/// `with_budget` with the invocation's budget.
#[cfg(test)]
pub(crate) struct Unbudgeted<R, T>(EventStream<R, T>);
#[cfg(test)]
impl<R: Read, T: Decode> EventStream<R, T> {
    #[allow(
        clippy::new_ret_no_self,
        reason = "test-only constructor that keeps the pre-ledger call shape of existing tests"
    )]
    pub(crate) fn new(reader: R, limits: Limits) -> Unbudgeted<R, T> {
        Unbudgeted(
            Self::with_budget(reader, limits, &Budget::new(Default::default()))
                .expect("the default budget admits one stream"),
        )
    }
}
#[cfg(test)]
impl<R: Read, T: Decode> Iterator for Unbudgeted<R, T> {
    type Item = Result<EventItem<T>, Refusal>;
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|row| match row {
            Ok(charged) => Ok(charged.item),
            Err(EventError::Refusal(refusal)) => Err(refusal),
            Err(EventError::Memory(_)) => Err(Refusal::invalid("memory_budget", "memory")),
        })
    }
}

impl<R: Read, T: Decode> Iterator for EventStream<R, T> {
    type Item = Result<Charged<T>, EventError>;
    fn next(&mut self) -> Option<Self::Item> {
        if let Some(item) = self.pending.take() {
            return Some(Ok(item));
        }
        if self.finished {
            return None;
        }
        let mut gap = None;
        loop {
            let bytes = match self.line() {
                Ok(Some(bytes)) => bytes,
                Ok(None) => {
                    self.finished = true;
                    return gap.map(|item| Ok(Charged { item, held: None }));
                }
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error.into()));
                }
            };
            self.line = match self.line.checked_add(1) {
                Some(line) => line,
                None => {
                    self.finished = true;
                    // Defensive internal diagnostic, not an input-size budget. The
                    // generic refusal keeps its historical zero limit; reaching
                    // it requires more than u64::MAX physical lines.
                    return Some(Err(Refusal::invalid("lines", "line count overflow").into()));
                }
            };
            let admitted = match self.structurally_valid(&bytes) {
                Ok(true) => match self.admit(&bytes) {
                    Ok(admitted) => admitted,
                    Err(error) => {
                        self.finished = true;
                        return Some(Err(error));
                    }
                },
                Ok(false) => None,
                Err(failure) => {
                    self.finished = true;
                    return Some(Err(failure.into()));
                }
            };
            if let Some((value, held)) = admitted {
                let event = Charged {
                    item: EventItem::Event {
                        line: self.line,
                        value,
                    },
                    held: Some(held),
                };
                if let Some(item) = gap {
                    self.pending = Some(event);
                    return Some(Ok(Charged { item, held: None }));
                }
                return Some(Ok(event));
            }
            gap = Some(match gap {
                Some(EventItem::Gap { first, .. }) => EventItem::Gap {
                    first,
                    last: self.line,
                },
                _ => EventItem::Gap {
                    first: self.line,
                    last: self.line,
                },
            });
        }
    }
}

#[cfg(test)]
mod overflow_tests {
    use super::*;

    #[test]
    fn retained_line_capacity_stays_within_the_existing_probe_ceiling() {
        for limit in [0, 1, 8192, 65_536] {
            let mut source = vec![b'x'; limit + 19];
            source.extend_from_slice(b"\n0\n");
            let mut stream = EventStream::<_, serde_json::Value>::with_budget(
                source.as_slice(),
                Limits {
                    bytes: limit,
                    ..Limits::EVENT
                },
                &Budget::new(Default::default()),
            )
            .unwrap();
            let line = stream.line().unwrap().unwrap();
            assert_eq!(line.len(), limit + 1);
            assert!(
                line.capacity() <= limit + 1,
                "limit {limit}, capacity {}",
                line.capacity()
            );
            assert!(line.iter().all(|b| *b == b'x'));
            assert_eq!(stream.line().unwrap().unwrap(), b"0");
            assert!(stream.line().unwrap().is_none());
        }
    }

    #[test]
    fn theoretical_line_counter_overflow_is_a_terminal_lines_diagnostic() {
        // No filesystem fixture can practically contain 2^64 physical lines.
        // Seed only the counter; use the actual line reader and refusal path.
        let mut stream = EventStream::<_, serde_json::Value>::with_budget(
            &b"0\n1\n"[..],
            Limits::EVENT,
            &Budget::new(Default::default()),
        )
        .unwrap();
        stream.line = u64::MAX;
        let Err(EventError::Refusal(error)) = stream.next().unwrap() else {
            panic!("expected the lines refusal");
        };
        assert_eq!(error.rule, "lines");
        assert_eq!(error.limit, 0);
        assert!(stream.next().is_none());
    }
}

#[cfg(test)]
mod literal_tests {
    use super::*;
    use orch_domain::{RunEvent, RunEventType};
    use serde_json::json;

    const TOKEN: &str = "$serde_json::private::RawValue";

    fn run_events(source: &[u8]) -> EventStream<&[u8], RunEvent> {
        EventStream::with_budget(source, Limits::EVENT, &Budget::new(Default::default())).unwrap()
    }

    #[test]
    fn the_reserved_key_after_another_member_is_ordinary_event_data() {
        let lines = format!(
            "{{\"timestamp\":\"t\",\"type\":\"done\",\"data\":{{\"k\":\"v\",\"{TOKEN}\":\"[1]\"}}}}\n\
             {{\"timestamp\":\"u\",\"type\":\"error\",\"data\":[{{\"j\":0,\"{TOKEN}\":7}}]}}\n"
        );
        let items: Vec<_> = run_events(lines.as_bytes())
            .map(|charged| charged.unwrap().item)
            .collect();
        assert_eq!(
            items,
            vec![
                EventItem::Event {
                    line: 1,
                    value: RunEvent {
                        timestamp: "t".into(),
                        event_type: RunEventType::Done,
                        data: json!({ "k": "v", TOKEN: "[1]" }),
                    }
                },
                EventItem::Event {
                    line: 2,
                    value: RunEvent {
                        timestamp: "u".into(),
                        event_type: RunEventType::Error,
                        data: json!([{ "j": 0, TOKEN: 7 }]),
                    }
                },
            ]
        );
    }

    #[test]
    fn the_reserved_key_first_in_event_data_is_a_terminal_refusal_not_a_gap() {
        let event = r#"{"timestamp":"t","type":"done","data":"x"}"#;
        for data in [
            format!("{{\"{TOKEN}\":\"[1]\"}}"),
            format!("{{\"{TOKEN}\":7,\"k\":\"v\"}}"),
            format!("[{{\"{TOKEN}\":\"{{}}\"}}]"),
        ] {
            let bad = format!("{{\"timestamp\":\"t\",\"type\":\"done\",\"data\":{data}}}");
            // The damaged line is a pending gap when the refusal ends the stream.
            let source = format!("{event}\nnot json\n{bad}\n{event}\n");
            let mut stream = run_events(source.as_bytes());
            assert!(matches!(
                stream.next(),
                Some(Ok(Charged {
                    item: EventItem::Event { line: 1, .. },
                    ..
                }))
            ));
            let Err(EventError::Refusal(refusal)) = stream.next().unwrap() else {
                panic!("expected the readback refusal");
            };
            assert_eq!(
                (refusal.rule, refusal.limit, refusal.observed),
                ("event_readback", 0, 3)
            );
            assert!(!refusal.detail.contains(TOKEN), "{}", refusal.detail);
            assert!(stream.next().is_none(), "{data}");
        }
    }

    #[test]
    fn ordinary_event_lines_read_as_run_event_does() {
        for line in [
            r#"{"timestamp":"t","type":"done","data":"x"}"#,
            r#"{"type":"error","data":null,"timestamp":"t","extra":[1]}"#,
            r#"["t","tool_call",{"a":1}]"#,
            r#"{"timestamp":"t","type":"done"}"#,
            r#"{"timestamp":"t","type":"nope","data":1}"#,
            r#"{"timestamp":"t","timestamp":"u","type":"done","data":1}"#,
            r#"{"timestamp":7,"type":"done","data":1}"#,
            r#"{"timestamp":"t","type":"done","data":{"a":[1.5,{"b":null}]}}"#,
        ] {
            let literal = <RunEvent as Decode>::decode(line.as_bytes()).ok();
            let derived = serde_json::from_slice::<RunEvent>(line.as_bytes()).ok();
            assert_eq!(literal, derived, "{line}");
        }
    }
}

#[cfg(test)]
mod ledger_tests {
    use super::*;
    use crate::import::memory::MemoryLimit;
    use orch_domain::RunEvent;

    fn budget(bytes: u64) -> Budget {
        Budget::new(bytes.to_string().parse::<MemoryLimit>().unwrap())
    }
    fn fixed() -> u64 {
        charge::line_working(&Limits::EVENT).unwrap()
    }
    const EVENT: &str = r#"{"timestamp":"t","type":"done","data":{"k":[1,2,3]}}"#;
    fn need(line_len: usize) -> (u64, u64) {
        (
            <RunEvent as Decode>::retained_bytes(line_len).unwrap(),
            <RunEvent as Decode>::transient_bytes(line_len).unwrap(),
        )
    }
    fn stream<'a, T: Decode>(source: &'a [u8], budget: &Budget) -> EventStream<&'a [u8], T> {
        EventStream::with_budget(source, Limits::EVENT, budget).unwrap()
    }

    #[test]
    fn the_stream_reserves_its_buffers_first_and_a_row_while_its_holder_lives() {
        let b = budget(1 << 30);
        let source = format!("{EVENT}\nnot json\n{EVENT}\n");
        let mut s = stream::<RunEvent>(source.as_bytes(), &b);
        assert_eq!(b.remaining().unwrap(), (1 << 30) - fixed());
        let (retained, _) = need(EVENT.len());
        let first = s.next().unwrap().unwrap();
        assert_eq!(first.held.as_ref().unwrap().bytes(), retained);
        // The transient part was released before the row was returned.
        assert_eq!(b.remaining().unwrap(), (1 << 30) - fixed() - retained);
        // The next call reads past a gap line and reserves the following row; the
        // gap is returned first, and the row's charge already stands while it waits.
        let gap = s.next().unwrap().unwrap();
        assert!(gap.held.is_none() && matches!(gap.item, EventItem::Gap { first: 2, last: 2 }));
        assert_eq!(b.remaining().unwrap(), (1 << 30) - fixed() - 2 * retained);
        drop(first);
        assert_eq!(b.remaining().unwrap(), (1 << 30) - fixed() - retained);
        let second = s.next().unwrap().unwrap();
        assert!(matches!(second.item, EventItem::Event { line: 3, .. }));
        assert!(s.next().is_none());
        drop((gap, second));
        assert_eq!(b.remaining().unwrap(), (1 << 30) - fixed());
        drop(s);
        assert_eq!(b.remaining().unwrap(), 1 << 30);
    }

    #[test]
    fn exact_fit_is_admitted_and_one_below_is_a_memory_refusal_with_nothing_leaked() {
        let (retained, transient) = need(EVENT.len());
        let exact = fixed() + retained + transient;
        let b = budget(exact);
        let source = format!("{EVENT}\n");
        let mut s = stream::<RunEvent>(source.as_bytes(), &b);
        let row = s.next().unwrap().unwrap();
        assert!(matches!(row.item, EventItem::Event { line: 1, .. }));
        drop((row, s));
        assert_eq!(b.remaining().unwrap(), exact);

        let b = budget(exact - 1);
        let mut s = stream::<RunEvent>(source.as_bytes(), &b);
        let Err(EventError::Memory(failure)) = s.next().unwrap() else {
            panic!("one byte below the need must be a memory refusal");
        };
        assert_eq!(
            failure,
            MemoryFailure {
                limit: exact - 1,
                observed: Some(exact),
                mechanism: Mechanism::Orch
            }
        );
        assert!(s.next().is_none(), "a memory refusal ends the stream");
        assert_eq!(
            b.remaining().unwrap(),
            exact - 1 - fixed(),
            "nothing leaked"
        );
        assert_eq!(b.failure(), Some(failure));
    }

    #[test]
    fn the_stream_itself_is_refused_when_its_buffers_do_not_fit() {
        let b = budget(fixed() - 1);
        let error = EventStream::<_, RunEvent>::with_budget(&b""[..], Limits::EVENT, &b)
            .err()
            .unwrap();
        assert_eq!(error.observed, Some(fixed()));
        assert_eq!(b.remaining().unwrap(), fixed() - 1);
    }

    #[test]
    fn a_readback_refusal_is_not_a_memory_refusal_and_releases_what_it_held() {
        let key = "$serde_json::private::RawValue";
        let bad = format!(r#"{{"timestamp":"t","type":"done","data":{{"{key}":"[1]"}}}}"#);
        let b = budget(1 << 30);
        let source = format!("{bad}\n{EVENT}\n");
        let mut s = stream::<RunEvent>(source.as_bytes(), &b);
        let Err(EventError::Refusal(refusal)) = s.next().unwrap() else {
            panic!("the reserved key first is an event_readback refusal");
        };
        assert_eq!(refusal.rule, "event_readback");
        assert_eq!(b.remaining().unwrap(), (1 << 30) - fixed());
        assert!(b.failure().is_none(), "no memory failure was recorded");
    }

    #[test]
    fn a_float_that_does_not_read_back_is_a_readback_refusal_through_the_stream() {
        // The numeric-drift case of the lockstep check, end to end through the stream:
        // the same digits as a string are an ordinary row.
        let drift = r#"{"timestamp":"t","type":"done","data":{"k":1.0715660391465826e-75}}"#;
        let b = budget(1 << 30);
        let source = format!("{drift}\n{EVENT}\n");
        let mut s = stream::<RunEvent>(source.as_bytes(), &b);
        let Err(EventError::Refusal(refusal)) = s.next().unwrap() else {
            panic!("a float that reads back differently is an event_readback refusal");
        };
        assert_eq!((refusal.rule, refusal.observed), ("event_readback", 1));
        assert_eq!(b.remaining().unwrap(), (1 << 30) - fixed());
        let text = drift.replace("1.0715660391465826e-75", "\"1.0715660391465826e-75\"");
        let source = format!("{text}\n");
        let mut s = stream::<RunEvent>(source.as_bytes(), &budget(1 << 30));
        assert!(matches!(
            s.next().unwrap().unwrap().item,
            EventItem::Event { line: 1, .. }
        ));
    }

    #[test]
    fn the_readback_handoff_is_infallible_and_charges_the_lockstep_bound() {
        // `reads_back` stays a plain `fn(&RunEvent) -> bool`: the reservation belongs to
        // the stream, so the check cannot fail on the ledger.
        let _: fn(&RunEvent) -> bool = crate::import::readback::reads_back;
        // The charge is the decode scratch plus the lockstep bound, for any line length,
        // and does not carry a second tree or the 3 MiB encode overlap of the interim.
        for len in [0, 1, 3, 65_000, 65_536, 1_048_576, usize::MAX] {
            let bound = u64::try_from(crate::import::readback::transient_bound(len)).unwrap();
            assert_eq!(
                <RunEvent as Decode>::transient_bytes(len),
                Some(charge::PARSE_SCRATCH + bound),
                "{len}"
            );
        }
    }

    fn structural(line_len: usize) -> u64 {
        crate::import::document::check_json_working(line_len, Limits::EVENT).unwrap()
    }

    #[test]
    fn an_oversize_line_reserves_nothing() {
        let b = budget(fixed());
        // The budget holds only the stream's buffers: any reservation would fail. The
        // check refuses an oversize line before it allocates, so it is a gap.
        let long = "x".repeat(65_537);
        let source = format!("{long}\n");
        let mut s = stream::<RunEvent>(source.as_bytes(), &b);
        let gap = s.next().unwrap().unwrap();
        assert!(gap.held.is_none() && matches!(gap.item, EventItem::Gap { first: 1, last: 1 }));
        assert!(s.next().is_none());
        assert_eq!(b.remaining().unwrap(), 0);
        assert!(b.failure().is_none());
    }

    #[test]
    fn an_oversize_line_never_reaches_the_structural_check() {
        // The check's first refusal formats an error `String`, an allocation nothing
        // reserves for an oversize line. It must not run, at the limit's edge either.
        let b = budget(1 << 30);
        let s = stream::<RunEvent>(b"", &b);
        let before = b.remaining().unwrap();
        for len in [Limits::EVENT.bytes + 1, Limits::EVENT.bytes * 2] {
            let ran = std::cell::Cell::new(false);
            let result = s.checked_with(&vec![b'x'; len], |_, _| {
                ran.set(true);
                Ok(())
            });
            assert!(!ran.get(), "{len}");
            assert!(!result.unwrap(), "{len}");
            assert_eq!(b.remaining().unwrap(), before, "{len}");
        }
        // A line exactly at the limit is in limit: the check runs and its answer stands.
        let ran = std::cell::Cell::new(false);
        let line = vec![b'x'; Limits::EVENT.bytes];
        let accepted = s.checked_with(&line, |_, _| {
            ran.set(true);
            Ok(())
        });
        assert!(ran.get() && accepted.unwrap());
        assert!(b.failure().is_none());
    }

    #[test]
    fn a_line_that_is_not_json_reserves_the_structural_working_set_then_releases_it() {
        for line in ["not json", "", "[1,", "{\"a\":\"b\\u12\"}"] {
            let need = structural(line.len());
            let source = format!("{line}\n");
            let b = budget(fixed() + need);
            let mut s = stream::<RunEvent>(source.as_bytes(), &b);
            // A gap, not a refusal, and the reservation is gone when it is returned.
            let gap = s.next().unwrap().unwrap();
            assert!(gap.held.is_none() && matches!(gap.item, EventItem::Gap { first: 1, last: 1 }));
            assert!(s.next().is_none());
            assert_eq!(b.remaining().unwrap(), need, "released: {line:?}");
            assert!(b.failure().is_none(), "{line:?}");
        }
    }

    #[test]
    fn one_byte_below_the_structural_need_is_a_memory_refusal_before_the_check_and_the_decoder() {
        // Valid JSON, an invalid line and an event alike: the structural reservation comes
        // first, so the refusal names it (its `observed` is the structural total, not the
        // row's) and the line is neither a gap nor a decoded row.
        for line in ["not json", "[1]", EVENT] {
            let need = structural(line.len());
            let b = budget(fixed() + need - 1);
            let source = format!("{line}\n{EVENT}\n");
            let mut s = stream::<RunEvent>(source.as_bytes(), &b);
            let Err(EventError::Memory(failure)) = s.next().unwrap() else {
                panic!("one byte below the need must be a memory refusal: {line:?}");
            };
            assert_eq!(
                failure,
                MemoryFailure {
                    limit: fixed() + need - 1,
                    observed: Some(fixed() + need),
                    mechanism: Mechanism::Orch
                },
                "{line:?}"
            );
            assert!(s.next().is_none(), "a memory refusal ends the stream");
            assert_eq!(b.remaining().unwrap(), need - 1, "nothing leaked: {line:?}");
            assert_eq!(b.failure(), Some(failure));
        }
    }

    #[test]
    fn a_pending_gap_does_not_survive_a_structural_memory_refusal() {
        // A refusal ends the stream, as an admit refusal does; no item follows it.
        let need = structural(EVENT.len());
        let b = budget(fixed() + need - 1);
        let source = format!("not json\n{EVENT}\n");
        let mut s = stream::<RunEvent>(source.as_bytes(), &b);
        assert!(matches!(s.next().unwrap(), Err(EventError::Memory(_))));
        assert!(s.next().is_none());
    }

    #[test]
    fn the_structural_working_set_is_held_while_the_check_runs_and_released_on_every_exit() {
        for (line, accepted) in [(EVENT, true), ("not json", false)] {
            let total = 1 << 30;
            let b = budget(total);
            let s = stream::<RunEvent>(b"", &b);
            let working = structural(line.len());
            let seen = std::cell::Cell::new(None);
            let result = s.checked_with(line.as_bytes(), |bytes, limits| {
                seen.set(Some(b.remaining().unwrap()));
                check_json(bytes, limits)
            });
            assert_eq!(result.unwrap(), accepted, "{line:?}");
            assert_eq!(
                seen.get(),
                Some(total - fixed() - working),
                "held during the check: {line:?}"
            );
            assert_eq!(
                b.remaining().unwrap(),
                total - fixed(),
                "released: {line:?}"
            );
            // A check that refuses releases too, and a refusal is not a memory failure.
            let refused = s.checked_with(line.as_bytes(), |_, _| {
                Err(Refusal::invalid("parse", "refused"))
            });
            assert!(!refused.unwrap());
            assert_eq!(
                b.remaining().unwrap(),
                total - fixed(),
                "released: {line:?}"
            );
            assert!(b.failure().is_none());
        }
    }

    #[test]
    fn valid_json_that_is_not_an_event_is_reserved_then_released_and_is_a_gap() {
        // The reservation precedes the decoder, which is the first allocation.
        let (retained, transient) = need(3);
        let b = budget(fixed() + retained + transient);
        let mut s = stream::<RunEvent>(b"[1]\n", &b);
        let gap = s.next().unwrap().unwrap();
        assert!(matches!(gap.item, EventItem::Gap { first: 1, last: 1 }));
        assert_eq!(b.remaining().unwrap(), retained + transient);
        let b = budget(fixed() + retained + transient - 1);
        let mut s = stream::<RunEvent>(b"[1]\n", &b);
        assert!(matches!(s.next().unwrap(), Err(EventError::Memory(_))));
    }

    #[test]
    fn a_charge_that_cannot_be_computed_is_a_distinct_overflow_refusal() {
        struct Huge;
        impl Decode for Huge {
            fn decode(_: &[u8]) -> Result<Self, serde_json::Error> {
                Ok(Huge)
            }
            fn retained_bytes(_: usize) -> Option<u64> {
                None
            }
        }
        let b = budget(1 << 30);
        let mut s = stream::<Huge>(b"1\n", &b);
        let Err(EventError::Memory(failure)) = s.next().unwrap() else {
            panic!("an overflow is a memory refusal");
        };
        assert_eq!(
            (failure.observed, failure.mechanism),
            (None, Mechanism::Orch)
        );
        let b = budget(1 << 30);
        struct Wide;
        impl Decode for Wide {
            fn decode(_: &[u8]) -> Result<Self, serde_json::Error> {
                Ok(Wide)
            }
            fn retained_bytes(_: usize) -> Option<u64> {
                Some(u64::MAX)
            }
            fn transient_bytes(_: usize) -> Option<u64> {
                Some(1)
            }
        }
        let mut s = stream::<Wide>(b"1\n", &b);
        assert!(matches!(
            s.next().unwrap(),
            Err(EventError::Memory(MemoryFailure { observed: None, .. }))
        ));
    }

    #[test]
    fn charges_grow_with_the_line_and_use_the_corrected_rate() {
        assert_eq!(charge::TREE_BYTES_PER_SOURCE_BYTE, 192);
        // The transient part is the decode scratch plus `readback::transient_bound`:
        // an exact encode buffer, three times the longest string and one error value.
        assert_eq!(need(0), (0, 196_608 + 1_048_576 + 1_024));
        let (retained, transient) = need(65_536);
        assert_eq!(retained, 12_582_912);
        assert_eq!(transient, 196_608 + 1_246_208);
        assert_eq!(transient, charge::PARSE_SCRATCH + 1_246_208);
        // No second event tree: the transient part does not grow with the tree rate.
        assert!(transient < retained / 8);
        assert_eq!(<RunEvent as Decode>::retained_bytes(usize::MAX), None);
        assert_eq!(
            charge::line_working(&Limits::EVENT),
            Some(2 * 65_537 + 8192)
        );
    }
}

/// The charged tree rate against measured trees (resident-set growth of 24 live trees,
/// divided by the line length). Linux only, like the importer's other checks.
///
/// This is the child half. The parent is `tests/b1_calibration.rs`: it starts this
/// test executable once per shape, so that one shape's freed memory cannot be reused
/// by the next, and judges what the child prints against the charged rates the child
/// reports. A process builder is not constructed here: `spawn_gate` forbids one in a
/// source file of a crate.
#[cfg(test)]
mod calibration_tests {
    use super::*;
    use orch_domain::RunEvent;

    const SHAPE: &str = "ORCH_E38_CALIBRATION_SHAPE";
    const TREES: usize = 24;

    fn data(kind: &str) -> String {
        let group = match kind {
            "objects" => "{\"\":0}".to_owned(),
            "arrays" => "[[]]".to_owned(),
            "chain_arrays" => format!("{}{}", "[".repeat(60), "]".repeat(60)),
            "chain_objects" => format!("{}0{}", "{\"\":".repeat(60), "}".repeat(60)),
            "chain_mixed" => format!("{}0{}", "[{\"\":".repeat(30), "}]".repeat(30)),
            "scalars" => "0".to_owned(),
            "wide_objects" => "{\"a\":0,\"b\":0,\"c\":0,\"d\":0,\"e\":0}".to_owned(),
            other => panic!("unknown shape {other}"),
        };
        let mut text = String::from("[");
        while text.len() + group.len() + 1 < 65_000 {
            if text.len() > 1 {
                text.push(',');
            }
            text.push_str(&group);
        }
        text.push(']');
        text
    }
    fn line(kind: &str) -> String {
        format!(r#"{{"timestamp":"t","type":"done","data":{}}}"#, data(kind))
    }
    fn status(field: &str) -> u64 {
        let text = std::fs::read_to_string("/proc/self/status").unwrap();
        let row = text.lines().find(|l| l.starts_with(field)).unwrap();
        row.split_whitespace()
            .nth(1)
            .unwrap()
            .parse::<u64>()
            .unwrap()
            * 1024
    }

    /// What this executable was built from, for the parent to compare with what the
    /// parent itself was built from (`tests/b1_calibration.rs` keeps the same list and
    /// fails closed on any difference). `profile` is the build profile; each file is
    /// the SHA-256 of the bytes this executable embedded at compile time: the decoder,
    /// its limits, the charged constants, the readback check, the domain row and the
    /// dependency lock, then the `TypeId`s that identify the builds of `sha2`,
    /// `serde_json` and the domain crate this executable links. Not a proof of the whole
    /// build, but an older candidate, or a build of another profile or feature set, cannot
    /// present it unless it embedded those bytes and linked those builds.
    fn build_identity() -> String {
        use sha2::{Digest, Sha256};
        let files: [(&str, &[u8]); 7] = [
            ("event.rs", include_bytes!("event.rs")),
            ("document.rs", include_bytes!("document.rs")),
            ("literal.rs", include_bytes!("literal.rs")),
            ("memory.rs", include_bytes!("memory.rs")),
            ("readback.rs", include_bytes!("readback.rs")),
            ("run.rs", include_bytes!("../../../orch-domain/src/run.rs")),
            ("Cargo.lock", include_bytes!("../../../../Cargo.lock")),
        ];
        let mut tokens = vec![format!(
            "profile={}",
            if cfg!(debug_assertions) {
                "debug"
            } else {
                "release"
            }
        )];
        for (name, bytes) in files {
            tokens.push(format!("{name}={:x}", Sha256::digest(bytes)));
        }
        // The builds of the crates the decoder stands on. A `TypeId` carries the stable
        // id of its crate, which Cargo derives from the crate's profile, features and
        // own dependencies, so an executable linked against another build of `sha2`
        // (the `test` profile optimises it, `dev` does not), `serde_json` or the domain
        // crate reports other tokens even from the same sources.
        tokens.push(format!("sha2={:?}", std::any::TypeId::of::<Sha256>()));
        tokens.push(format!(
            "serde_json={:?}",
            std::any::TypeId::of::<serde_json::Value>()
        ));
        tokens.push(format!(
            "domain={:?}",
            std::any::TypeId::of::<orch_domain::RunEvent>()
        ));
        tokens.join(" ")
    }

    /// Measures one shape when asked to by the parent; otherwise passes at once. The
    /// shape `identity` reports the build identity and measures nothing: the parent
    /// uses it to pick the executable. Every real measurement reports it too.
    #[test]
    fn child_measures_one_shape() {
        let Ok(kind) = std::env::var(SHAPE) else {
            return;
        };
        println!("E38-BUILD {}", build_identity());
        if kind == "identity" {
            return;
        }
        let line = line(&kind);
        assert!(check_json(line.as_bytes(), Limits::EVENT).is_ok(), "{kind}");
        let before = status("VmRSS:");
        let mut kept = Vec::new();
        for _ in 0..TREES {
            kept.push(<RunEvent as Decode>::decode(line.as_bytes()).unwrap());
        }
        let retained = status("VmRSS:") - before;
        // One more row through the readback check, with every tree still live.
        let probe = <RunEvent as Decode>::decode(line.as_bytes()).unwrap();
        assert!(probe.reads_back());
        // What the highest point held beyond the 24 live trees: the probe's own tree
        // and everything the readback check allocated on top of it.
        let extra = status("VmHWM:")
            .saturating_sub(before)
            .saturating_sub(retained);
        let len = line.len() as f64;
        // What the stream charges for one row in flight: its tree plus the build-and-check
        // scratch, which is what it reserves for one line of 65,000 bytes before decoding.
        let row = (<RunEvent as Decode>::retained_bytes(65_000).unwrap()
            + <RunEvent as Decode>::transient_bytes(65_000).unwrap()) as f64
            / 65_000.0;
        println!(
            "E38 {kind} retained {} extra {} rate {} row {row}",
            retained as f64 / TREES as f64 / len,
            extra as f64 / len,
            charge::TREE_BYTES_PER_SOURCE_BYTE as f64,
        );
        drop((kept, probe));
    }
}
