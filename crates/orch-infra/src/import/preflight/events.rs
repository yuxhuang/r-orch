//! Confined, hash-checked JSONL reads; only a small event step is retained.
use super::*;
use crate::import::{ImportEventBatch, event::EventStream};
use sha2::{Digest, Sha256};
use std::io::Read;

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
    offset: u64,
    finished: bool,
}
impl ImportEventStream {
    /// At most 64 items from bounded physical lines. Raw blocks authenticate
    /// before parsing; EOF also verifies all original bytes and line endings.
    pub fn next_batch(&mut self) -> Result<Option<ImportEventBatch>, PreflightError> {
        if self.finished {
            return Ok(None);
        }
        let mut items = Vec::new();
        while items.len() < 64 {
            match self.stream.next() {
                Some(Ok(item)) => items.push(item),
                Some(Err(_)) => {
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
            stream: EventStream::new(
                HashRead::new(super::event_auth::Verified::new(
                    OwnedRead {
                        file,
                        cancel: self.cancel.clone(),
                    },
                    input.authentication.clone(),
                )?),
                super::super::document::Limits::EVENT,
            ),
            source: self.project.to_string_lossy().into_owned(),
            run: input.run.clone(),
            hash: input.hash.clone(),
            offset: 0,
            finished: false,
        })
    }
}
