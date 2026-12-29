//! Byte accounting for ordinary sources whose opener has proved provenance.
use std::cell::Cell;
use std::future::Future;
use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, Ordering};

use orch_core::store::request_keys::{KeyCheck, RequestScope};
use orch_core::store::{self, Caller, StoreError};
use orch_infra::sqlite::{DeletionExclusion, PublishedAttachments, SqliteStorage};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};

use crate::ops::protocol3::{Executed, store_error_with_execution};

mod admission;
#[cfg(target_os = "linux")]
mod source;

pub(super) use admission::{SourceKind, classify, ordinary_names};

/// Publish the named sources of one request. Each is opened once, proved
/// outside the data directory `scratch` belongs to, and read from that one
/// open object. Any failure registers nothing; objects already published stay
/// unnamed for the sweep.
#[cfg(target_os = "linux")]
pub(in crate::ops::authorization) fn publish_paths(
    storage: &SqliteStorage,
    caller: Caller,
    exclusion: &DeletionExclusion,
    cancelled: &AtomicBool,
    scratch: &orch_infra::data_dir::staging::Staging,
    sources: Vec<(String, std::path::PathBuf)>,
) -> Result<PublishedAttachments, ErrorBody> {
    let descriptors = std::fs::File::open("/proc/self/fd")
        .map_err(|_| crate::ops::protocol3::refuse("cannot prove attachment source identity"))?;
    let refused = Cell::new(None);
    let opened = sources.into_iter().map(|(name, path)| {
        source::open_checked(&path, &descriptors, |held| {
            scratch
                .prove_outside(held)
                .map_err(|_| source::uncertain(&path))
        })
        .map(|(file, len)| (name, file, len))
        .map_err(|error| {
            refused.set(Some(error));
            StoreError::Unrepresentable
        })
    });
    publish(storage, caller, exclusion, cancelled, opened)
        .map_err(|error| refused.take().unwrap_or_else(|| error.answer()))
}

#[derive(Default)]
pub(in crate::ops::authorization::joined_changes) struct AttachmentKeys(admission::InFlightKeys);

pub(super) enum KeyAdmission {
    New(Option<Box<dyn Send>>),
    Replay(Executed),
}

impl AttachmentKeys {
    pub(super) async fn admit<F>(
        &self,
        scope: Option<&RequestScope>,
        lookup: impl FnMut(RequestScope) -> F,
    ) -> Result<KeyAdmission, ErrorBody>
    where
        F: Future<Output = Result<KeyCheck, ErrorBody>>,
    {
        match self.0.admit(scope, lookup).await? {
            admission::Admission::New(key) => Ok(KeyAdmission::New(
                key.map(|key| Box::new(key) as Box<dyn Send>),
            )),
            admission::Admission::Replay(result) => Ok(KeyAdmission::Replay(result)),
        }
    }
}

const FILE_LIMIT: u64 = 64 * 1024 * 1024;
const REQUEST_LIMIT: u64 = 256 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub(super) enum PublicationError {
    #[error("ordinary attachments are limited to 64 MiB per file and 256 MiB per request")]
    Size,
    #[error("request cancelled before execution")]
    Cancelled,
    #[error(transparent)]
    Store(#[from] StoreError),
}

impl PublicationError {
    /// Publication comes before the write, so no refusal here ran the change.
    fn answer(&self) -> ErrorBody {
        let code = match self {
            Self::Size => ErrorCode::InvalidArguments,
            Self::Cancelled => ErrorCode::Conflict,
            Self::Store(error) => {
                return store_error_with_execution(error, Execution::NotExecuted);
            }
        };
        ErrorBody::new(code, &self.to_string(), Execution::NotExecuted)
    }
}

#[derive(Clone, Copy)]
enum Refusal {
    Size,
    Cancelled,
}

/// The source iterator opens one checked object at a time and returns the
/// length observed on that object. Storage holds deletion exclusion over
/// publication and returns its custody with the successful batch.
pub(super) fn publish<'source, R: Read + 'source>(
    storage: &SqliteStorage,
    caller: Caller,
    exclusion: &DeletionExclusion,
    cancelled: &AtomicBool,
    sources: impl IntoIterator<Item = store::Result<(String, R, u64)>>,
) -> Result<PublishedAttachments, PublicationError> {
    let budget = Budget::new(cancelled);
    let mut sources = sources.into_iter();
    let inputs = std::iter::from_fn(|| {
        if cancelled.load(Ordering::SeqCst) {
            budget.refusal.set(Some(Refusal::Cancelled));
            return Some(Err(StoreError::Unrepresentable));
        }
        sources.next().map(|source| {
            let (name, reader, len) = source?;
            Ok((name, budget.open(reader, len)?))
        })
    });
    let result = storage.publish_ordinary_attachments(caller, inputs, exclusion);
    // The retained publisher normalizes Read errors. Keep the typed local
    // cause across that boundary without interpreting any storage diagnostic.
    match budget.refusal.get() {
        Some(Refusal::Size) => Err(PublicationError::Size),
        Some(Refusal::Cancelled) => Err(PublicationError::Cancelled),
        None => result.map_err(PublicationError::Store),
    }
}

struct Budget<'a> {
    opened: Cell<u64>,
    read: Cell<u64>,
    refusal: Cell<Option<Refusal>>,
    cancelled: &'a AtomicBool,
}

impl<'a> Budget<'a> {
    fn new(cancelled: &'a AtomicBool) -> Self {
        Self {
            opened: Cell::new(0),
            read: Cell::new(0),
            refusal: Cell::new(None),
            cancelled,
        }
    }

    fn check_read_cancellation(&self) -> io::Result<()> {
        if self.cancelled.load(Ordering::SeqCst) {
            self.refusal.set(Some(Refusal::Cancelled));
            // BlobStore retries Interrupted, so withdrawal must be terminal.
            return Err(io::Error::other("attachment read cancelled"));
        }
        Ok(())
    }

    fn open<'source>(
        &self,
        reader: impl Read + 'source,
        len: u64,
    ) -> store::Result<Bounded<'_, 'a, 'source>> {
        let Some(total) = self.opened.get().checked_add(len) else {
            self.refusal.set(Some(Refusal::Size));
            return Err(StoreError::Unrepresentable);
        };
        if len > FILE_LIMIT || total > REQUEST_LIMIT {
            self.refusal.set(Some(Refusal::Size));
            return Err(StoreError::Unrepresentable);
        }
        self.opened.set(total);
        Ok(Bounded {
            reader: Box::new(reader),
            budget: self,
            read: 0,
        })
    }
}

struct Bounded<'budget, 'cancel, 'source> {
    reader: Box<dyn Read + 'source>,
    budget: &'budget Budget<'cancel>,
    read: u64,
}

impl Read for Bounded<'_, '_, '_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.budget.check_read_cancellation()?;
        let total = self.budget.read.get();
        let remaining = (FILE_LIMIT - self.read).min(REQUEST_LIMIT - total);
        // At the bound, read one byte to distinguish EOF from overflow.
        let window = buf.len().min((remaining + 1) as usize);
        let count = self.reader.read(&mut buf[..window]);
        self.budget.check_read_cancellation()?;
        let count = count?;
        if count as u64 > remaining {
            self.budget.refusal.set(Some(Refusal::Size));
            return Err(io::Error::other("attachment byte limit exceeded"));
        }
        self.read += count as u64;
        self.budget.read.set(total + count as u64);
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::store::Principal;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::StorageOptions;
    use std::sync::Arc;

    #[test]
    fn opening_charges_every_file_and_accepts_exact_limits() {
        let cancelled = AtomicBool::new(false);
        let budget = Budget::new(&cancelled);
        assert!(budget.open(io::empty(), 0).is_ok());
        for _ in 0..4 {
            assert!(budget.open(io::empty(), FILE_LIMIT).is_ok());
        }
        assert!(budget.open(io::empty(), 0).is_ok());
        assert!(budget.open(io::empty(), 1).is_err());
        assert!(matches!(budget.refusal.get(), Some(Refusal::Size)));

        let fresh = Budget::new(&cancelled);
        assert!(fresh.open(io::empty(), FILE_LIMIT + 1).is_err());
        assert!(matches!(fresh.refusal.get(), Some(Refusal::Size)));
    }

    #[test]
    fn actual_bytes_are_charged_independently_of_opening_lengths() {
        let cancelled = AtomicBool::new(false);
        let budget = Budget::new(&cancelled);
        for _ in 0..4 {
            let mut reader = budget
                .open(io::repeat(0).take(FILE_LIMIT), 0)
                .expect("open initially empty source");
            assert_eq!(
                io::copy(&mut reader, &mut io::sink()).expect("exact file limit"),
                FILE_LIMIT
            );
        }
        let mut empty = budget.open(io::empty(), 0).expect("open empty source");
        assert_eq!(empty.read(&mut [0]).expect("EOF at aggregate limit"), 0);
        let mut growing = budget.open(&b"x"[..], 0).expect("open growing source");
        assert!(growing.read(&mut [0; 2]).is_err());
        assert!(matches!(budget.refusal.get(), Some(Refusal::Size)));

        let fresh = Budget::new(&cancelled);
        let mut growing = fresh
            .open(io::repeat(0).take(FILE_LIMIT + 1), FILE_LIMIT)
            .expect("open exact-size source");
        assert!(io::copy(&mut growing, &mut io::sink()).is_err());
        assert!(matches!(fresh.refusal.get(), Some(Refusal::Size)));
    }

    #[test]
    fn withdrawn_reader_refuses_without_reading_its_source() {
        struct Unread;
        impl Read for Unread {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                panic!("cancelled source was accessed");
            }
        }

        let cancelled = AtomicBool::new(false);
        let budget = Budget::new(&cancelled);
        let mut reader = budget.open(Unread, 1).expect("open synthetic reader");
        cancelled.store(true, Ordering::SeqCst);
        assert!(reader.read(&mut [0]).is_err());
        assert!(matches!(budget.refusal.get(), Some(Refusal::Cancelled)));
    }

    #[test]
    fn withdrawal_during_the_eof_probe_refuses_instead_of_finishing() {
        struct CancelAtEof<'a>(&'a AtomicBool);
        impl Read for CancelAtEof<'_> {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                self.0.store(true, Ordering::SeqCst);
                Ok(0)
            }
        }

        let cancelled = AtomicBool::new(false);
        let budget = Budget::new(&cancelled);
        let source = io::repeat(0)
            .take(FILE_LIMIT)
            .chain(CancelAtEof(&cancelled));
        let mut reader = budget
            .open(source, FILE_LIMIT)
            .expect("open synthetic reader");
        assert_eq!(
            io::copy(&mut reader.by_ref().take(FILE_LIMIT), &mut io::sink())
                .expect("read exact file limit"),
            FILE_LIMIT
        );
        assert!(reader.read(&mut [0]).is_err());
        assert!(matches!(budget.refusal.get(), Some(Refusal::Cancelled)));
    }

    #[tokio::test]
    async fn storage_publication_preserves_a_typed_overrun_from_the_reader() {
        let temp = tempfile::tempdir().expect("new synthetic project");
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        };
        let data = Arc::new(
            DataDir::acquire(&temp.path().join("data"), &holder)
                .expect("hold synthetic data directory"),
        );
        let storage =
            SqliteStorage::open(data, StorageOptions::default()).expect("open synthetic storage");
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let sizes = [0, FILE_LIMIT + 1];
        let sources = sizes.into_iter().enumerate().map(|(index, bytes)| {
            Ok((
                format!("{index}.bin"),
                io::repeat(0).take(bytes),
                bytes.min(FILE_LIMIT),
            ))
        });
        let result = publish(
            &storage,
            caller,
            &DeletionExclusion::default(),
            &AtomicBool::new(false),
            sources,
        );
        let Err(error @ PublicationError::Size) = result else {
            panic!("growth must retain the typed size refusal");
        };
        let diagnostic = error.to_string();
        assert!(diagnostic.contains("64 MiB per file"));
        assert!(diagnostic.contains("256 MiB per request"));
        storage.close().await.expect("close synthetic storage");
    }
}
