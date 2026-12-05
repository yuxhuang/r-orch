//! Bounded JSONL reader: rejected consecutive lines become one gap.
use super::document::{Limits, Refusal, check_json};
use serde::de::DeserializeOwned;
use std::io::{BufRead, BufReader, Read};

#[derive(Debug, PartialEq)]
pub enum EventItem<T> {
    Event { line: u64, value: T },
    Gap { first: u64, last: u64 },
}

/// Retains at most `line_bytes + 1` bytes of a line, even without a newline.
/// Dropping the stream stops reading; consumers control batching and disk checks.
pub(crate) struct EventStream<R, T> {
    reader: BufReader<R>,
    limits: Limits,
    line: u64,
    pending: Option<EventItem<T>>,
    finished: bool,
}
impl<R: Read, T: DeserializeOwned> EventStream<R, T> {
    pub(crate) fn new(reader: R, limits: Limits) -> Self {
        Self {
            reader: BufReader::with_capacity(8192, reader),
            limits,
            line: 0,
            pending: None,
            finished: false,
        }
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
impl<R: Read, T: DeserializeOwned> Iterator for EventStream<R, T> {
    type Item = Result<EventItem<T>, Refusal>;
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
                    return gap.map(Ok);
                }
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error));
                }
            };
            self.line = match self.line.checked_add(1) {
                Some(line) => line,
                None => {
                    self.finished = true;
                    // Defensive internal diagnostic, not an input-size budget. The
                    // generic refusal keeps its historical zero limit; reaching
                    // it requires more than u64::MAX physical lines.
                    return Some(Err(Refusal::invalid("lines", "line count overflow")));
                }
            };
            let value = check_json(&bytes, self.limits)
                .ok()
                .and_then(|()| serde_json::from_slice::<T>(&bytes).ok());
            if let Some(value) = value {
                let event = EventItem::Event {
                    line: self.line,
                    value,
                };
                if let Some(gap) = gap {
                    self.pending = Some(event);
                    return Some(Ok(gap));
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
            let mut stream = EventStream::<_, serde_json::Value>::new(
                source.as_slice(),
                Limits {
                    bytes: limit,
                    ..Limits::EVENT
                },
            );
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
        let mut stream = EventStream::<_, serde_json::Value>::new(&b"0\n1\n"[..], Limits::EVENT);
        stream.line = u64::MAX;
        let error = stream.next().unwrap().unwrap_err();
        assert_eq!(error.rule, "lines");
        assert_eq!(error.limit, 0);
        assert!(stream.next().is_none());
    }
}
