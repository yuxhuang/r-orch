//! Confined, hash-checked JSONL reads; only a small event step is retained.
use super::*;
use crate::import::memory::{Budget, Mechanism, MemoryFailure, Reservation};
use crate::import::{
    ImportEvent, ImportEventBatch,
    event::{Charged, Decode, EventError, EventStream, charge},
};
use sha2::{Digest, Sha256};
use std::io::Read;

/// Events in one batch at most (spec R111, "a bounded event step").
const BATCH_ITEMS: usize = 64;

/// What the writer needs while it stores one event of a batch, reserved by the
/// caller before `import_events` and held until the receipt is drained. Source:
/// `import_batch.rs` `import_events` (the per-event `value.clone()`, a second tree
/// of up to 65,536 source bytes), `EncodedEvent::encode` (exact growth, so old and
/// new blocks of up to 1,048,576 coexist), `events::encoded::matches` (the stored row
/// and a blob, up to 1,048,576 each, with one more as the read grows), `disk.put` of
/// the payload (1,048,576), the inline payload copy (65,536) and the reference
/// strings and parameters (4,096). One event is live at a time in the writer.
pub(crate) const WRITER_STEP_BYTES: u64 = charge::TREE_BYTES_PER_SOURCE_BYTE * 65_536
    + 2 * 1_048_576
    + 3 * 1_048_576
    + 1_048_576
    + 65_536
    + 4_096;

/// The most one event can hold at once (tree plus the build-and-check scratch):
/// what a batch must still be able to admit before it takes another event.
pub(super) fn event_worst() -> Option<u64> {
    let line = super::super::document::Limits::EVENT.bytes;
    <orch_domain::RunEvent as Decode>::retained_bytes(line)?
        .checked_add(<orch_domain::RunEvent as Decode>::transient_bytes(line)?)
}

pub(super) struct EventSource {
    pub(super) name: std::ffi::OsString,
    pub(super) run: String,
    pub(super) hash: String,
    pub(super) pin: TaskFile,
    pub(super) authentication: super::event_auth::Extent,
}
pub(super) struct HashRead<R> {
    inner: R,
    digest: Sha256,
}
impl<R> HashRead<R> {
    pub(super) fn new(inner: R) -> Self {
        Self {
            inner,
            digest: Sha256::new(),
        }
    }
    pub(super) fn hash(&self) -> String {
        format!("{:x}", self.digest.clone().finalize())
    }
}
impl<R: Read> Read for HashRead<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(bytes)?;
        self.digest.update(&bytes[..n]);
        Ok(n)
    }
}
struct OwnedRead {
    file: std::fs::File,
    cancel: Arc<AtomicBool>,
}
impl Read for OwnedRead {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        if self.cancel.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(std::io::Error::other("cancelled"));
        }
        self.file.read(bytes)
    }
}
/// A stream owns its opened source descriptor; PreparedImport still owns locks.
pub struct ImportEventStream {
    stream: EventStream<HashRead<super::event_auth::Verified<OwnedRead>>, orch_domain::RunEvent>,
    source: String,
    run: String,
    hash: String,
    /// Escaped, relative to the source `.orchestry/`; the one item a failure implicates.
    path: String,
    offset: u64,
    finished: bool,
    budget: Budget,
    /// The batch last handed out: slots and every row's retained tree. A batch is
    /// consumed before the next call, so the charge is released at its start.
    lent: Option<Reservation>,
}
impl ImportEventStream {
    pub fn path(&self) -> &str {
        &self.path
    }
    /// Reserve the writer's working set for one step; hold it across
    /// `import_events` and drop it after the receipt.
    pub fn reserve_writer_step(&self) -> Result<Reservation, MemoryFailure> {
        self.budget.reserve(Mechanism::Orch, WRITER_STEP_BYTES)
    }
    /// At most 64 items from bounded physical lines, fewer when the ledger cannot
    /// also admit one more event and the writer's step: the file is then written
    /// in smaller batches, and only an empty batch that cannot admit one event is
    /// refused (`PreflightError::Memory`). Raw blocks authenticate before parsing;
    /// EOF also verifies all original bytes and line endings. The previous batch
    /// must be dropped before this call; its charge is released here.
    pub fn next_batch(&mut self) -> Result<Option<ImportEventBatch>, PreflightError> {
        self.lent = None;
        if self.finished {
            return Ok(None);
        }
        let overflow = || PreflightError::Memory(self.budget.overflow(Mechanism::Orch));
        let slots = std::mem::size_of::<ImportEvent<orch_domain::RunEvent>>()
            .checked_mul(BATCH_ITEMS)
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(overflow)?;
        let headroom = event_worst()
            .and_then(|worst| worst.checked_add(WRITER_STEP_BYTES))
            .ok_or_else(overflow)?;
        let mut lent = self
            .budget
            .reserve(Mechanism::Orch, slots)
            .map_err(PreflightError::Memory)?;
        let mut items = Vec::new();
        // Charged above, so this cannot enlarge a ledger that refused.
        items
            .try_reserve_exact(BATCH_ITEMS)
            .map_err(|_| PreflightError::Source("event batch allocation refused".into()))?;
        while items.len() < BATCH_ITEMS {
            if !items.is_empty()
                && self.budget.remaining().map_err(PreflightError::Memory)? < headroom
            {
                break;
            }
            match self.stream.next() {
                Some(Ok(Charged { item, held })) => {
                    if let Some(held) = held {
                        lent.absorb(held).map_err(|_| {
                            self.finished = true;
                            PreflightError::Source("event accounting mismatch".into())
                        })?;
                    }
                    items.push(item);
                }
                Some(Err(EventError::Memory(failure))) => {
                    self.finished = true;
                    return Err(PreflightError::Memory(failure));
                }
                Some(Err(EventError::Refusal(_))) => {
                    self.finished = true;
                    return Err(PreflightError::Source("event load failed".into()));
                }
                None => {
                    if self.stream.reader().hash() != self.hash {
                        return Err(PreflightError::Source(
                            "event bytes changed since preflight".into(),
                        ));
                    }
                    self.finished = true;
                    break;
                }
            }
        }
        let batch = ImportEventBatch {
            source: self.source.clone(),
            run: self.run.clone(),
            sha256: self.hash.clone(),
            offset: self.offset,
            items,
            eof: self.finished,
        };
        self.offset += batch.items.len() as u64;
        self.lent = Some(lent);
        Ok(Some(batch))
    }
}
impl PreparedImport {
    pub fn event_inventory(&self) -> crate::import::EventInventory {
        self.events
            .iter()
            .map(|s| (s.run.clone(), s.hash.clone()))
            .collect()
    }
    /// Borrow checked Run IDs and hashes until the whole catalogue is admitted.
    pub fn event_inventory_with_budget(
        &self,
        budget: &crate::import::memory::Budget,
    ) -> Result<crate::import::AdmittedEventInventory, crate::import::memory::CatalogueError> {
        crate::import::AdmittedEventInventory::build_projected(
            budget,
            self.events
                .iter()
                .map(|input| (input.run.as_str(), input.hash.as_str())),
        )
    }
    pub fn event_file_count(&self) -> usize {
        self.events.len()
    }
    pub fn open_events(&self, index: usize) -> Result<ImportEventStream, PreflightError> {
        use crate::data_dir::confined::FileAccess;
        self.verify_source()?;
        let input = self
            .events
            .get(index)
            .ok_or_else(|| PreflightError::Source("event index out of range".into()))?;
        let dir = self
            .orch
            .open_dir("runs")
            .map_err(|_| PreflightError::Source("event directory changed".into()))?;
        let file = dir
            .open_file(&input.name, FileAccess::Untrusted)
            .map_err(|_| PreflightError::Source("event file changed".into()))?;
        if TaskFile::capture(&dir, &file)? != input.pin {
            return Err(PreflightError::Source(
                "event source identity or size changed".into(),
            ));
        }
        Ok(ImportEventStream {
            stream: EventStream::with_budget(
                HashRead::new(super::event_auth::Verified::new(
                    OwnedRead {
                        file,
                        cancel: self.cancel.clone(),
                    },
                    input.authentication.clone(),
                )?),
                super::super::document::Limits::EVENT,
                &self.budget,
            )
            .map_err(PreflightError::Memory)?,
            source: self.project.to_string_lossy().into_owned(),
            run: input.run.clone(),
            hash: input.hash.clone(),
            path: super::names::relative(&[std::ffi::OsStr::new("runs"), &input.name]),
            offset: 0,
            finished: false,
            budget: self.budget.clone(),
            lent: None,
        })
    }
}
