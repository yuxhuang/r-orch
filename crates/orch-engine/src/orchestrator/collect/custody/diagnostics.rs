//! What custody may say about a claim: a reason from a closed list,
//! encoded run ids, counts and range ends. No payload, usage string, path or
//! backend text can be passed in, so none can come out.

use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::time::{Duration, Instant};

use orch_core::store::{Caller, StoreError};

use super::buffer::Claim;

/// Bytes of one record.
const RECORD_BYTES: usize = 1024;
/// Run ids in one record.
const RECORD_IDS: usize = 16;
/// One record for a run and reason in this time.
const PER_KEY: Duration = Duration::from_secs(60);
/// Records in any one second, over all runs and reasons.
const PER_SECOND: usize = 10;
/// Raw bytes of a run id that are shown; the lease ports admit no longer one.
const ID_BYTES: usize = orch_core::store::intents::MAX_ID_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Reason {
    OutputDropped,
    EventTooLarge,
    SequenceExhausted,
    ProducerClosed,
    InvalidEvents,
    StaleClaim,
    StorageFailed,
    UnrecordedAtStop,
}

impl Reason {
    /// The code for a storage failure. The error's own text goes no further.
    pub(super) fn of(error: &StoreError) -> Self {
        match error {
            StoreError::InvalidEvents(_) => Self::InvalidEvents,
            StoreError::StaleEpoch => Self::StaleClaim,
            StoreError::CounterExhausted => Self::SequenceExhausted,
            _ => Self::StorageFailed,
        }
    }

    pub(super) fn code(self) -> &'static str {
        match self {
            Self::OutputDropped => "output_dropped",
            Self::EventTooLarge => "event_too_large",
            Self::SequenceExhausted => "sequence_exhausted",
            Self::ProducerClosed => "producer_closed",
            Self::InvalidEvents => "invalid_events",
            Self::StaleClaim => "stale_claim",
            Self::StorageFailed => "storage_failed",
            Self::UnrecordedAtStop => "unrecorded_at_stop",
        }
    }
}

/// A diagnostic formatter and limiter for one authorized caller.
pub(super) struct Diagnostics {
    authorized: Caller,
    keys: HashMap<(String, Reason), Instant>,
    second: VecDeque<Instant>,
    suppressed: u64,
}

impl Diagnostics {
    /// Bind the caller authorized by the owner of the diagnostic sink.
    pub(super) fn new(authorized: Caller) -> Self {
        Self {
            authorized,
            keys: HashMap::new(),
            second: VecDeque::new(),
            suppressed: 0,
        }
    }

    /// Refuse a different viewer or a claim from another project without
    /// changing the limiter. Count rate-limited reports into the next record.
    pub(super) fn report(
        &mut self,
        now: Instant,
        viewer: &Caller,
        claim: &Claim,
        reason: Reason,
        count: u64,
        range: Option<(u64, u64)>,
    ) -> Option<String> {
        if viewer != &self.authorized || claim.project() != self.authorized.project {
            return None;
        }
        self.keys
            .retain(|_, at| now.saturating_duration_since(*at) < PER_KEY);
        while self
            .second
            .front()
            .is_some_and(|at| now.saturating_duration_since(*at) >= Duration::from_secs(1))
        {
            self.second.pop_front();
        }
        let id = encoded(&claim.lease().run);
        let key = (id.clone(), reason);
        if self.second.len() >= PER_SECOND || self.keys.contains_key(&key) {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        self.keys.insert(key, now);
        self.second.push_back(now);
        let mut record = format!("custody reason={} run={id} count={count}", reason.code());
        if let Some((first, last)) = range {
            let _ = write!(record, " first={first} last={last}");
        }
        let _ = write!(
            record,
            " suppressed={}",
            std::mem::take(&mut self.suppressed)
        );
        Some(record)
    }

    /// The runs that an ordered stop could not record (R139), split over as
    /// many records as it takes to name every one of them. Not rate limited.
    pub(super) fn stop_report<'a>(
        &self,
        viewer: &Caller,
        claims: impl Iterator<Item = &'a Claim>,
    ) -> Vec<String> {
        if viewer != &self.authorized {
            return Vec::new();
        }
        let head = format!("custody reason={} run=", Reason::UnrecordedAtStop.code());
        let mut records: Vec<String> = Vec::new();
        let mut ids = 0;
        for claim in claims.filter(|claim| claim.project() == self.authorized.project) {
            let id = encoded(&claim.lease().run);
            match records.last_mut() {
                Some(record) if ids < RECORD_IDS && record.len() + 1 + id.len() <= RECORD_BYTES => {
                    record.push(',');
                    record.push_str(&id);
                    ids += 1;
                }
                _ => {
                    records.push(format!("{head}{id}"));
                    ids = 1;
                }
            }
        }
        records
    }

    /// Keys held for the per-run rate.
    pub(super) fn remembered(&self) -> usize {
        self.keys.len()
    }
}

/// An id with every byte that could end a field or a line written as `%XX`,
/// cut with `~` past [`ID_BYTES`] raw bytes.
fn encoded(id: &str) -> String {
    let mut out = String::new();
    for byte in id.bytes().take(ID_BYTES) {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    if id.len() > ID_BYTES {
        out.push('~');
    }
    out
}
