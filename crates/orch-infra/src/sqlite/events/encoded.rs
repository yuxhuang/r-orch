use super::*;
use std::borrow::Cow;
use std::io::Write;

/// One numbered event with its secret values masked in `data`
/// (`storage::redact`), and the length of its encoding: the form that custody
/// and the producer hold.
///
/// [`MaskedEvent::mask`] is the only way to make one and it gives no mutable
/// access, so what holds one never masks it again. The importer does not use
/// it: it encodes the event as 1.0 wrote it.
#[derive(Debug, Clone, PartialEq)]
pub struct MaskedEvent {
    row: SequencedEvent,
    encoded_len: usize,
}

impl MaskedEvent {
    /// Takes the event over. An event without a secret is moved as it is, with
    /// its allocations; otherwise the masked copy replaces it. The result is
    /// measured here, once, so that it can be refused for its size unread.
    pub fn mask(row: SequencedEvent) -> Self {
        #[cfg(test)]
        MASKED.with(|n| n.set(n.get() + 1));
        let SequencedEvent { seq, event } = row;
        let masked = match redact_event(&event) {
            Cow::Borrowed(_) => None,
            Cow::Owned(masked) => Some(masked),
        };
        let event = masked.unwrap_or(event);
        let encoded_len = json_len(&event);
        Self {
            row: SequencedEvent { seq, event },
            encoded_len,
        }
    }

    /// The bytes that [`EncodedEvent::encode`] writes for this event.
    pub(super) fn encoded_len(&self) -> usize {
        self.encoded_len
    }
}

/// The length of the event as JSON, counted without keeping a byte of it. An
/// event that cannot be encoded fits nowhere.
fn json_len(event: &RunEvent) -> usize {
    struct Count(usize);
    impl Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, event).map_or(usize::MAX, |()| count.0)
}

impl std::ops::Deref for MaskedEvent {
    type Target = SequencedEvent;

    fn deref(&self) -> &SequencedEvent {
        &self.row
    }
}

/// Events masked into a [`MaskedEvent`] on this thread since it started.
#[cfg(test)]
pub(super) fn masked_events() -> usize {
    MASKED.with(std::cell::Cell::get)
}

#[cfg(test)]
thread_local! {
    static MASKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug)]
pub(in crate::sqlite) struct EncodedEvent {
    pub seq: u64,
    pub at: i64,
    pub kind: &'static str,
    pub payload: Box<str>,
}

impl EncodedEvent {
    pub(in crate::sqlite) fn rows(&self) -> u8 {
        if self.payload.len() > crate::blob::INLINE_TEXT_MAX_BYTES {
            2
        } else {
            1
        }
    }

    pub(in crate::sqlite) fn encode(row: &SequencedEvent, limit: usize) -> Option<Self> {
        struct Bounded {
            bytes: Vec<u8>,
            limit: usize,
        }
        impl Write for Bounded {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                let size = self
                    .bytes
                    .len()
                    .checked_add(bytes.len())
                    .filter(|size| *size <= self.limit)
                    .ok_or_else(|| std::io::Error::other("event exceeds available bytes"))?;
                if size > self.bytes.capacity() {
                    let growth = (size - self.bytes.len())
                        .max(64 * 1024)
                        .min(self.limit - self.bytes.len());
                    self.bytes
                        .try_reserve_exact(growth)
                        .map_err(std::io::Error::other)?;
                }
                self.bytes.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut out = Bounded {
            bytes: Vec::new(),
            limit,
        };
        serde_json::to_writer(&mut out, &row.event).ok()?;
        // serde_json writes UTF-8. Keep the exact encoding, without a fresh JSON parse.
        let payload = String::from_utf8(out.bytes).ok()?.into_boxed_str();
        Some(Self {
            seq: row.seq,
            at: event_at(&row.event),
            kind: row.event.event_type.as_str(),
            payload,
        })
    }
}

pub(in crate::sqlite) fn matches(
    conn: &Connection,
    project: &str,
    run: &str,
    event: &EncodedEvent,
    disk: &DiskBlobStore,
) -> Result<Option<bool>> {
    let row: Option<(i64, String, String)> = conn
        .query_row(
            "SELECT at,type,payload FROM run_events WHERE project_id=?1 AND run_id=?2 AND seq=?3",
            params![project, run, event.seq as i64],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((at, kind, payload)) = row else {
        return Ok(None);
    };
    // An event's frozen encoding is an object. Only the separate stored tag can
    // select a blob; data inside the object cannot do so. Avoid a decoded tree.
    let payload = if payload.starts_with('{') {
        payload
    } else {
        let tag: [String; 2] = serde_json::from_str(&payload)
            .map_err(|_| EventsError::Corrupt("invalid event blob reference".into()))?;
        if tag[0] != BLOB_TAG {
            return Err(EventsError::Corrupt("invalid event blob reference".into()));
        }
        load_payload(conn, project, &payload, Some(disk))?
    };
    Ok(Some(
        at == event.at && kind == event.kind && payload == event.payload.as_ref(),
    ))
}
