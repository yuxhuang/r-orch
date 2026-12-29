//! The disk adapter. Writes follow R58: temporary file, sync, rename, and only then may a row name the blob.
use super::{BlobHash, InvalidHash, MAX_BLOB_BYTES, Scratch};
use crate::data_dir::confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess};
use sha2::{Digest, Sha256};
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Read, Write};

mod orphans;
pub use orphans::{BlobAdoption, BlobAdoptionOutcome, BlobAdoptionPass};

mod temporaries;
pub use temporaries::TemporarySweep;

#[derive(Debug, thiserror::Error)]
pub enum BlobError {
    #[error(transparent)]
    InvalidHash(#[from] InvalidHash),
    #[error("no blob {0}")]
    NotFound(BlobHash),
    #[error("blob {0} does not hash to its name")]
    Corrupt(BlobHash),
    #[error("blob is over the {limit} byte limit")]
    TooLarge { limit: u64 },
    #[error(transparent)]
    Confined(#[from] ConfinedError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub(super) type Result<T> = std::result::Result<T, BlobError>;

/// The steps of a write, in order, and those of a removal (of an object or of expired temporaries).
/// Each runs through [`Hooks`] so a test can see the order and fail one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    WriteTmp,
    SyncTmp,
    Publish,
    SyncDirs,
    RemoveTmp,
    Unlink,
    SyncRemovals,
}

/// A seam for the order of a write and for failing one step; production runs the operation unchanged.
pub(crate) trait Hooks: Send + Sync {
    fn run(&self, step: Step, op: &mut dyn FnMut() -> Result<()>) -> Result<()>;
}

#[derive(Debug)]
struct Direct;

impl Hooks for Direct {
    fn run(&self, _step: Step, op: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        op()
    }
}

#[cfg(test)]
struct RemoveHooks<F> {
    before_unlink: F,
    fail_after_unlink: bool,
}

#[cfg(test)]
impl<F: Fn() -> Result<()> + Send + Sync> Hooks for RemoveHooks<F> {
    fn run(&self, step: Step, op: &mut dyn FnMut() -> Result<()>) -> Result<()> {
        if step == Step::Unlink {
            (self.before_unlink)()?;
        }
        if step == Step::SyncRemovals && self.fail_after_unlink {
            // Stand in for interruption after removal has reached the directory.
            op()?;
            return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
        }
        op()
    }
}

/// One access to a stored object, so a test can prove what a reader touched:
/// `op` is `open`, `stat` or `read`, and only a read asks for and gets bytes.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Access {
    pub(crate) op: &'static str,
    pub(crate) hash: BlobHash,
    pub(crate) asked: usize,
    pub(crate) got: usize,
}

/// The most [`DiskBlobStore::read_registered`] asks the file for at a time.
const REGISTERED_WINDOW: usize = 64 * 1024;

/// `blobs/sha256/` and `blobs/tmp/` of one data directory, held by descriptor.
pub struct DiskBlobStore {
    sha256: ConfinedDir,
    tmp: Option<ConfinedDir>,
    hooks: Box<dyn Hooks>,
    #[cfg(test)]
    fail_stream_read: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    accesses: std::sync::Mutex<Vec<Access>>,
}

impl std::fmt::Debug for DiskBlobStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskBlobStore").finish_non_exhaustive()
    }
}

fn is_missing(e: &ConfinedError) -> bool {
    matches!(e, ConfinedError::Io(io) if io.kind() == io::ErrorKind::NotFound)
}

/// Opens or creates one directory; the flag says whether this call made it.
fn open_or_create(parent: &ConfinedDir, name: &str) -> Result<(ConfinedDir, bool)> {
    match parent.create_dir(name) {
        Ok(dir) => Ok((dir, true)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
            Ok((parent.open_dir(name)?, false))
        }
        Err(e) => Err(e.into()),
    }
}

impl DiskBlobStore {
    /// `data_root` is the data directory's confined root (`DataDir::root()`).
    pub fn open(data_root: &ConfinedDir) -> Result<Self> {
        Self::with_hooks(data_root, Box::new(Direct))
    }

    /// Opens existing object directories without creating or syncing anything.
    /// This capability refuses every mutation, including deduplication syncs.
    pub(crate) fn open_read_only(data_root: &ConfinedDir) -> Result<Self> {
        Ok(Self {
            sha256: data_root.open_dir("blobs")?.open_dir("sha256")?,
            tmp: None,
            hooks: Box::new(Direct),
            #[cfg(test)]
            fail_stream_read: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            accesses: Default::default(),
        })
    }

    fn writable_tmp(&self) -> Result<&ConfinedDir> {
        self.tmp
            .as_ref()
            .ok_or_else(|| io::Error::from(io::ErrorKind::PermissionDenied).into())
    }

    pub(crate) fn with_hooks(data_root: &ConfinedDir, hooks: Box<dyn Hooks>) -> Result<Self> {
        let blobs = data_root.ensure_dir("blobs")?;
        let sha256 = blobs.ensure_dir("sha256")?;
        let tmp = blobs.ensure_dir("tmp")?;
        blobs.sync()?;
        data_root.sync()?;
        Ok(Self {
            sha256,
            tmp: Some(tmp),
            hooks,
            #[cfg(test)]
            fail_stream_read: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            accesses: Default::default(),
        })
    }

    #[cfg(test)]
    fn record(&self, op: &'static str, hash: &BlobHash, asked: usize, got: usize) {
        self.accesses
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Access {
                op,
                hash: *hash,
                asked,
                got,
            });
    }

    /// Every access since the last call.
    #[cfg(test)]
    pub(crate) fn take_accesses(&self) -> Vec<Access> {
        std::mem::take(
            &mut *self
                .accesses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    #[cfg(test)]
    pub(crate) fn fail_next_stream_read(&self) {
        self.fail_stream_read
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Stores the bytes and returns their hash; a blob already stored, and intact, is not written again.
    /// When this returns the bytes are durable under their name, so a row may name them.
    pub fn put(&self, bytes: &[u8]) -> Result<BlobHash> {
        self.writable_tmp()?;
        if bytes.len() as u64 > MAX_BLOB_BYTES {
            return Err(BlobError::TooLarge {
                limit: MAX_BLOB_BYTES,
            });
        }
        let hash = BlobHash::of(bytes);
        let (ab, cd, name) = names(&hash);
        // Anything unusable at the final name (a link, a FIFO, other bytes) is replaced by the rename below.
        if self.is_intact(&hash, bytes.len() as u64, &ab, &cd, &name) {
            // A prior publication may have failed its directory sync, or its
            // transaction may have rolled back. Re-establish durability on retry.
            self.sync_name(&ab, &cd, &name)?;
            return Ok(hash);
        }
        let mut scratch = Scratch::create(self.writable_tmp()?)?;
        let result = self.publish(bytes, &mut scratch, &ab, &cd, &name);
        if result.is_err() {
            // The temporary file is ours; best effort, the sweep removes what this leaves.
            let _ = self.writable_tmp()?.remove_file(&scratch.name);
        }
        result.map(|()| hash)
    }

    /// Publish from an already admitted reader, framing actual bytes through EOF.
    /// The probe at the limit detects growth without storing an oversized object.
    pub(crate) fn put_reader(&self, mut reader: impl Read) -> Result<(BlobHash, u64)> {
        let tmp = self.writable_tmp()?;
        let mut scratch = Scratch::create(tmp)?;
        let result = self.publish_reader(&mut reader, &mut scratch);
        if !matches!(result, Ok((_, _, true))) {
            // On deduplication or error this invocation may still own a scratch name.
            // A failed removal remains eligible for the existing temporary sweep.
            let _ = tmp.remove_file(&scratch.name);
        }
        result.map(|(hash, size, _)| (hash, size))
    }

    fn publish_reader(
        &self,
        reader: &mut impl Read,
        scratch: &mut Scratch,
    ) -> Result<(BlobHash, u64, bool)> {
        let mut digest = Sha256::new();
        let mut buffer = [0u8; REGISTERED_WINDOW];
        let mut size = 0;
        self.hooks.run(Step::WriteTmp, &mut || {
            loop {
                let window = buffer.len().min((MAX_BLOB_BYTES + 1 - size) as usize);
                let count = match reader.read(&mut buffer[..window]) {
                    Ok(0) => break,
                    Ok(count) => count,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) => return Err(error.into()),
                };
                size += count as u64;
                if size > MAX_BLOB_BYTES {
                    return Err(BlobError::TooLarge {
                        limit: MAX_BLOB_BYTES,
                    });
                }
                let bytes = &buffer[..count];
                digest.update(bytes);
                scratch.file.write_all(bytes)?;
            }
            Ok(())
        })?;
        let hash = BlobHash::from_digest(digest.finalize().into());
        let (ab, cd, name) = names(&hash);
        if self.is_intact(&hash, size, &ab, &cd, &name) {
            self.sync_name(&ab, &cd, &name)?;
            return Ok((hash, size, false));
        }
        self.install_scratch(scratch, &ab, &cd, &name)?;
        Ok((hash, size, true))
    }

    fn publish(
        &self,
        bytes: &[u8],
        scratch: &mut Scratch,
        ab: &str,
        cd: &str,
        name: &str,
    ) -> Result<()> {
        let file = &mut scratch.file;
        self.hooks
            .run(Step::WriteTmp, &mut || Ok(file.write_all(bytes)?))?;
        self.install_scratch(scratch, ab, cd, name)
    }

    fn install_scratch(&self, scratch: &Scratch, ab: &str, cd: &str, name: &str) -> Result<()> {
        self.hooks
            .run(Step::SyncTmp, &mut || Ok(scratch.file.sync_all()?))?;
        let (ab_dir, _) = open_or_create(&self.sha256, ab)?;
        let (cd_dir, _) = open_or_create(&ab_dir, cd)?;
        self.hooks.run(Step::Publish, &mut || {
            Ok(self.writable_tmp()?.rename(&scratch.name, &cd_dir, name)?)
        })?;
        self.sync_name(ab, cd, name)
    }

    /// Makes the name of a stored object durable, as a put of the same bytes does.
    pub(crate) fn sync_published(&self, hash: &BlobHash) -> Result<()> {
        let (ab, cd, name) = names(hash);
        self.sync_name(&ab, &cd, &name)
    }

    fn sync_name(&self, ab: &str, cd: &str, name: &str) -> Result<()> {
        self.hooks.run(Step::SyncDirs, &mut || {
            let ab_dir = self.sha256.open_dir(ab)?;
            let cd_dir = ab_dir.open_dir(cd)?;
            cd_dir.open_file(name, FileAccess::Read)?.sync_all()?;
            cd_dir.sync()?;
            // Sync ancestors even if created by a previous failed put.
            ab_dir.sync()?;
            self.sha256.sync()?;
            self.writable_tmp()?.sync()?;
            Ok(())
        })
    }

    /// A blob registered as `size` bytes. The open file itself must have that
    /// length, no read asks for more than is left of it or, at the end, for
    /// more than the one byte that shows growth, and the bytes are hashed
    /// against the name. `keep_going` is asked before every read.
    ///
    /// `None` where the whole registered extent was not read: the file is
    /// shorter or longer than that, or `keep_going` answered no.
    pub(crate) fn read_registered(
        &self,
        hash: &BlobHash,
        size: u64,
        keep_going: &mut dyn FnMut() -> bool,
    ) -> Result<Option<Vec<u8>>> {
        if size > MAX_BLOB_BYTES {
            return Err(BlobError::TooLarge {
                limit: MAX_BLOB_BYTES,
            });
        }
        let (ab, cd, name) = names(hash);
        #[cfg(test)]
        self.record("open", hash, 0, 0);
        let mut file = self
            .shard(&ab, &cd)
            .and_then(|dir| dir.open_file(&name, FileAccess::Read))
            .map_err(|e| missing(hash, e))?;
        #[cfg(test)]
        self.record("stat", hash, 0, 0);
        if file.metadata()?.len() != size {
            return Ok(None);
        }
        let size = size as usize;
        let mut bytes = vec![0; size];
        let mut probe = [0];
        let mut seen = 0;
        loop {
            if !keep_going() {
                return Ok(None);
            }
            let window = if seen < size {
                &mut bytes[seen..size.min(seen + REGISTERED_WINDOW)]
            } else {
                &mut probe[..]
            };
            #[cfg(test)]
            let asked = window.len();
            let n = match file.read(window) {
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            };
            #[cfg(test)]
            self.record("read", hash, asked, n);
            if seen == size {
                if n != 0 {
                    return Ok(None);
                }
                break;
            }
            if n == 0 {
                return Ok(None);
            }
            seen += n;
        }
        if BlobHash::of(&bytes) != *hash {
            return Err(BlobError::Corrupt(*hash));
        }
        Ok(Some(bytes))
    }

    /// The whole blob, after its bytes have been hashed against its name.
    pub fn get(&self, hash: &BlobHash) -> Result<Vec<u8>> {
        let (ab, cd, name) = names(hash);
        #[cfg(test)]
        self.record("open", hash, 0, 0);
        let mut file = self
            .shard(&ab, &cd)
            .and_then(|dir| dir.open_file(&name, FileAccess::Read))
            .map_err(|e| missing(hash, e))?;
        let mut bytes = Vec::new();
        (&mut file)
            .take(MAX_BLOB_BYTES + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BLOB_BYTES {
            return Err(BlobError::TooLarge {
                limit: MAX_BLOB_BYTES,
            });
        }
        if BlobHash::of(&bytes) != *hash {
            return Err(BlobError::Corrupt(*hash));
        }
        Ok(bytes)
    }

    /// Compare retained importer bytes without materializing a second payload.
    /// Still validate the entire saved object's hash even after a byte mismatch.
    pub(crate) fn matches(&self, hash: &BlobHash, expected: &[u8]) -> Result<(bool, u64)> {
        let (ab, cd, name) = names(hash);
        let mut file = self
            .shard(&ab, &cd)
            .and_then(|dir| dir.open_file(&name, FileAccess::Read))
            .map_err(|e| missing(hash, e))?;
        let mut digest = Sha256::new();
        let mut buffer = [0u8; 65_536];
        let mut seen = 0usize;
        let mut equal = true;
        loop {
            // At the limit, probe one byte without allocating or over-reading.
            let remaining = (MAX_BLOB_BYTES as usize + 1 - seen).min(buffer.len());
            let n = match file.read(&mut buffer[..remaining]) {
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            };
            if n == 0 {
                break;
            }
            if seen + n > MAX_BLOB_BYTES as usize {
                return Err(BlobError::TooLarge {
                    limit: MAX_BLOB_BYTES,
                });
            }
            equal &= expected.get(seen..seen + n) == Some(&buffer[..n]);
            digest.update(&buffer[..n]);
            seen += n;
        }
        if BlobHash::from_digest(digest.finalize().into()) != *hash {
            return Err(BlobError::Corrupt(*hash));
        }
        Ok((equal && seen == expected.len(), seen as u64))
    }

    #[cfg(test)]
    pub(crate) fn with_remove_hooks(
        data_root: &ConfinedDir,
        before_unlink: impl Fn() -> Result<()> + Send + Sync + 'static,
        fail_after_unlink: bool,
    ) -> Result<Self> {
        Self::with_hooks(
            data_root,
            Box::new(RemoveHooks {
                before_unlink,
                fail_after_unlink,
            }),
        )
    }

    pub(crate) fn owns_object_tree(&self, tree: &ConfinedDir) -> bool {
        self.sha256.check_same_dir(tree).is_ok()
    }

    /// Deletes a blob's file; an absent blob is success (the `blob.delete` intent is repeated). Returns
    /// whether a file was removed. Only the object that the name stands for is removed: a link, a
    /// special or mounted file, other bytes under the name, an entry exchanged while it is read and
    /// a shard reached through a link or a mount are refused and left in place. An answer of `Ok`
    /// is durable: the shard directory is synced, also where an earlier attempt had unlinked the
    /// name and stopped.
    pub fn remove(&self, hash: &BlobHash) -> Result<bool> {
        self.writable_tmp()?;
        let (ab, cd, name) = names(hash);
        let shard = self
            .sha256
            .open_dir_no_mount(&ab)
            .and_then(|dir| dir.open_dir_no_mount(&cd));
        let dir = match shard {
            Ok(dir) => dir,
            Err(e) if is_missing(&e) => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let removed = match dir.open_file_no_mount(&name, FileAccess::Read) {
            Ok(file) => {
                // Held open over the unlink, so that its inode cannot name another file.
                let read = EntryIdentity::of(&file)?;
                hashes_to(&file, hash)?;
                self.hooks.run(Step::Unlink, &mut || {
                    dir.check_recorded_entry(OsStr::new(&name), read)?;
                    Ok(dir.remove_file(&name)?)
                })?;
                true
            }
            Err(e) if is_missing(&e) => false,
            Err(e) => return Err(e.into()),
        };
        self.hooks
            .run(Step::SyncRemovals, &mut || Ok(dir.sync()?))?;
        Ok(removed)
    }

    fn shard(&self, ab: &str, cd: &str) -> std::result::Result<ConfinedDir, ConfinedError> {
        self.sha256.open_dir(ab)?.open_dir(cd)
    }

    fn is_intact(&self, hash: &BlobHash, len: u64, ab: &str, cd: &str, name: &str) -> bool {
        let Ok(mut file) = self
            .shard(ab, cd)
            .and_then(|dir| dir.open_file(name, FileAccess::Read))
        else {
            return false;
        };
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        let mut seen = 0u64;
        loop {
            match file.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    seen += n as u64;
                    if seen > len {
                        return false;
                    }
                    hasher.update(&buf[..n]);
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return false,
            }
        }
        seen == len && BlobHash::from_digest(hasher.finalize().into()) == *hash
    }
}

fn missing(hash: &BlobHash, e: ConfinedError) -> BlobError {
    if is_missing(&e) {
        BlobError::NotFound(*hash)
    } else {
        e.into()
    }
}

/// Whether the open file holds the object `hash`, reading no more than an object can have.
fn hashes_to(file: &File, hash: &BlobHash) -> Result<()> {
    let mut digest = Sha256::new();
    if io::copy(&mut file.take(MAX_BLOB_BYTES + 1), &mut digest)? > MAX_BLOB_BYTES {
        return Err(BlobError::TooLarge {
            limit: MAX_BLOB_BYTES,
        });
    }
    if BlobHash::from_digest(digest.finalize().into()) != *hash {
        return Err(BlobError::Corrupt(*hash));
    }
    Ok(())
}

/// Shard directories and file name of a parsed hash: the first two and the next two hex digits.
fn names(hash: &BlobHash) -> (String, String, String) {
    let hex = hash.to_string();
    (hex[0..2].to_owned(), hex[2..4].to_owned(), hex)
}

use orch_core::store::blob::BlobStreamHasher;
use orch_core::store::retries::stream::{
    RETRY_STREAM_WINDOW_BYTES, Result as StreamResult, RetryStreamError,
};
use tokio_util::sync::CancellationToken;

fn stream_access(error: BlobError) -> RetryStreamError {
    match error {
        BlobError::Io(e) | BlobError::Confined(ConfinedError::Io(e))
            if e.kind() != io::ErrorKind::NotFound =>
        {
            RetryStreamError::Store(orch_core::store::StoreError::Backend(
                orch_core::Error::other("retry object access failed"),
            ))
        }
        _ => RetryStreamError::Corrupt,
    }
}

struct StreamHasher(Sha256);
impl BlobStreamHasher for StreamHasher {
    fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }
    fn matches(&self, expected: &str) -> bool {
        let hash = BlobHash::from_digest(self.0.clone().finalize().into());
        // Avoid allocating a formatted hash, including on malformed input.
        expected.len() == 64
            && hash
                .as_bytes()
                .iter()
                .zip(expected.as_bytes().as_chunks::<2>().0)
                .all(|(byte, pair)| {
                    const HEX: &[u8] = b"0123456789abcdef";
                    *pair == [HEX[(byte >> 4) as usize], HEX[(byte & 15) as usize]]
                })
    }
}

impl DiskBlobStore {
    /// Preserve native disk-I/O origin privately. Consumer callback failures
    /// bypass this observation; the public blob/stream error stays unchanged.
    pub(crate) fn read_windowed_observed(
        &self,
        hash: &BlobHash,
        window: &mut [u8],
        cancel: &CancellationToken,
        consume: &mut dyn FnMut(&[u8]) -> StreamResult<()>,
        observed: &mut Option<io::ErrorKind>,
    ) -> StreamResult<()> {
        let mut access = |error: BlobError| {
            match &error {
                BlobError::Io(e) | BlobError::Confined(ConfinedError::Io(e))
                    if e.kind() != io::ErrorKind::NotFound =>
                {
                    *observed = Some(e.kind());
                }
                _ => {}
            }
            stream_access(error)
        };

        if cancel.is_cancelled() {
            return Err(RetryStreamError::Cancelled);
        }
        #[cfg(test)]
        if self
            .fail_stream_read
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return Err(access(BlobError::Io(
                io::ErrorKind::PermissionDenied.into(),
            )));
        }
        if window.is_empty() || window.len() > RETRY_STREAM_WINDOW_BYTES {
            return Err(RetryStreamError::Resource);
        }
        let (ab, cd, name) = names(hash);
        #[cfg(test)]
        self.record("open", hash, 0, 0);
        let mut file = self
            .shard(&ab, &cd)
            .and_then(|dir| dir.open_file(&name, FileAccess::Read))
            .map_err(|e| access(missing(hash, e)))?;
        let length = file.metadata().map_err(|e| access(e.into()))?.len();
        if length > MAX_BLOB_BYTES {
            return Err(RetryStreamError::Corrupt);
        }
        let mut digest = Sha256::new();
        let mut seen = 0u64;
        loop {
            if cancel.is_cancelled() {
                return Err(RetryStreamError::Cancelled);
            }
            let n = match file.read(window) {
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(access(e.into())),
            };
            if n == 0 {
                break;
            }
            seen = seen
                .checked_add(n as u64)
                .ok_or(RetryStreamError::Resource)?;
            if seen > length {
                return Err(RetryStreamError::Corrupt);
            }
            digest.update(&window[..n]);
            if cancel.is_cancelled() {
                return Err(RetryStreamError::Cancelled);
            }
            consume(&window[..n])?;
        }
        if seen != length || BlobHash::from_digest(digest.finalize().into()) != *hash {
            return Err(RetryStreamError::Corrupt);
        }
        if cancel.is_cancelled() {
            return Err(RetryStreamError::Cancelled);
        }
        Ok(())
    }
}

impl orch_core::store::blob::BlobStore for DiskBlobStore {
    type Hash = BlobHash;
    type Error = BlobError;
    fn put(&self, bytes: &[u8]) -> Result<BlobHash> {
        DiskBlobStore::put(self, bytes)
    }
    fn get(&self, hash: &BlobHash) -> Result<Vec<u8>> {
        DiskBlobStore::get(self, hash)
    }
    fn remove(&self, hash: &BlobHash) -> Result<bool> {
        DiskBlobStore::remove(self, hash)
    }
    fn stream_len(&self, hash: &BlobHash) -> StreamResult<u64> {
        let (ab, cd, name) = names(hash);
        #[cfg(test)]
        self.record("stat", hash, 0, 0);
        let file = self
            .shard(&ab, &cd)
            .and_then(|dir| dir.open_file(&name, FileAccess::Read))
            .map_err(|e| stream_access(missing(hash, e)))?;
        let length = file.metadata().map_err(|e| stream_access(e.into()))?.len();
        if length > MAX_BLOB_BYTES {
            return Err(RetryStreamError::Corrupt);
        }
        Ok(length)
    }
    fn read_windowed(
        &self,
        hash: &BlobHash,
        window: &mut [u8],
        cancel: &CancellationToken,
        consume: &mut dyn FnMut(&[u8]) -> StreamResult<()>,
    ) -> StreamResult<()> {
        self.read_windowed_observed(hash, window, cancel, consume, &mut None)
    }
    fn with_stream_hasher(
        &self,
        work: &mut dyn FnMut(&mut dyn BlobStreamHasher) -> StreamResult<()>,
    ) -> StreamResult<()> {
        work(&mut StreamHasher(Sha256::new()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// Whether the blob has its final name, looked at through the same confined module.
    fn published(root: &ConfinedDir, hash: &BlobHash) -> bool {
        let (ab, cd, name) = names(hash);
        root.open_dir("blobs")
            .and_then(|d| d.open_dir("sha256"))
            .and_then(|d| d.open_dir(&ab))
            .and_then(|d| d.open_dir(&cd))
            .and_then(|d| d.open_file(&name, FileAccess::Read))
            .is_ok()
    }

    /// Records each step with whether the blob had its final name when the step ran, runs the real
    /// operation, and fails the chosen step instead of running it.
    struct Probe {
        root: ConfinedDir,
        hash: BlobHash,
        fail: Option<Step>,
        seen: Mutex<Vec<(Step, bool)>>,
    }

    impl Hooks for Arc<Probe> {
        fn run(&self, step: Step, op: &mut dyn FnMut() -> Result<()>) -> Result<()> {
            let named = published(&self.root, &self.hash);
            self.seen.lock().unwrap().push((step, named));
            if self.fail == Some(step) {
                return Err(BlobError::Io(io::Error::other("injected")));
            }
            op()
        }
    }

    struct Rig {
        _tmp: tempfile::TempDir,
        root: ConfinedDir,
        store: DiskBlobStore,
        probe: Arc<Probe>,
        hash: BlobHash,
    }

    fn rig(bytes: &[u8], fail: Option<Step>) -> Rig {
        let tmp = tempfile::tempdir().unwrap();
        let hash = BlobHash::of(bytes);
        let probe = Arc::new(Probe {
            root: ConfinedDir::open(tmp.path()).unwrap(),
            hash,
            fail,
            seen: Mutex::new(Vec::new()),
        });
        let root = ConfinedDir::open(tmp.path()).unwrap();
        let store = DiskBlobStore::with_hooks(&root, Box::new(probe.clone())).unwrap();
        Rig {
            _tmp: tmp,
            root,
            store,
            probe,
            hash,
        }
    }

    fn steps(rig: &Rig) -> Vec<(Step, bool)> {
        rig.probe.seen.lock().unwrap().clone()
    }

    fn tmp_entries(rig: &Rig) -> usize {
        rig.root
            .open_dir("blobs")
            .and_then(|d| d.open_dir("tmp"))
            .and_then(|d| d.list())
            .unwrap()
            .len()
    }

    #[test]
    fn bytes_are_written_and_synced_before_the_blob_has_its_name() {
        let rig = rig(b"ordered", None);
        rig.store.put(b"ordered").unwrap();
        assert_eq!(
            steps(&rig),
            [
                (Step::WriteTmp, false),
                (Step::SyncTmp, false),
                (Step::Publish, false),
                (Step::SyncDirs, true),
            ]
        );
    }

    #[test]
    fn a_stored_blob_only_rechecks_durability() {
        let rig = rig(b"twice", None);
        rig.store.put(b"twice").unwrap();
        let first = steps(&rig).len();
        rig.store.put(b"twice").unwrap();
        assert_eq!(&steps(&rig)[first..], &[(Step::SyncDirs, true)]);
    }

    #[test]
    fn a_failure_before_publication_leaves_no_blob_and_no_temporary_file() {
        for step in [Step::WriteTmp, Step::SyncTmp, Step::Publish] {
            let rig = rig(b"fails", Some(step));
            assert!(rig.store.put(b"fails").is_err(), "{step:?}");
            assert!(!published(&rig.root, &rig.hash), "{step:?}");
            assert_eq!(tmp_entries(&rig), 0, "{step:?}");
            // A retry without the fault stores the blob.
            let retry = DiskBlobStore::open(&rig.root).unwrap();
            assert!(retry.get(&rig.hash).is_err(), "{step:?}");
            retry.put(b"fails").unwrap();
            assert_eq!(retry.get(&rig.hash).unwrap(), b"fails");
        }
    }

    #[test]
    fn a_retry_after_failed_directory_sync_must_sync_before_returning_a_hash() {
        let rig = rig(b"retry sync", Some(Step::SyncDirs));
        assert!(rig.store.put(b"retry sync").is_err());
        // Failure persists: a dedup hit cannot turn the unsynced publication into success.
        assert!(rig.store.put(b"retry sync").is_err());
    }

    #[test]
    fn a_failure_to_sync_the_directories_reports_the_error_and_leaves_an_intact_blob() {
        let rig = rig(b"dirs", Some(Step::SyncDirs));
        assert!(rig.store.put(b"dirs").is_err());
        // The caller got no hash, so no row names it; the bytes are whole and a later put must retry the directory sync.
        assert_eq!(rig.store.get(&rig.hash).unwrap(), b"dirs");
    }

    #[test]
    fn a_removal_is_reported_only_after_its_directory_sync() {
        let rig = rig(b"removed", Some(Step::SyncRemovals));
        rig.store.put(b"removed").expect("store the object");
        assert!(rig.store.remove(&rig.hash).is_err());
        assert!(!published(&rig.root, &rig.hash));
        // The name is gone already. Its absence is not an answer until the directory is synced.
        assert!(rig.store.remove(&rig.hash).is_err());
        let retry = DiskBlobStore::open(&rig.root).expect("reopen the store");
        assert!(!retry.remove(&rig.hash).expect("synced absence"));
    }

    /// Puts another file with the same bytes under the name, after the object was read and
    /// before the unlink.
    struct Exchange(std::path::PathBuf);

    impl Hooks for Exchange {
        fn run(&self, step: Step, op: &mut dyn FnMut() -> Result<()>) -> Result<()> {
            if step == Step::Unlink {
                let other = self.0.with_extension("other");
                std::fs::copy(&self.0, &other).expect("another file");
                std::fs::rename(&other, &self.0).expect("exchange the entry");
            }
            op()
        }
    }

    #[test]
    fn a_removal_takes_only_the_object_that_its_name_stands_for() {
        let tmp = tempfile::tempdir().expect("temporary folder");
        let root = ConfinedDir::open(tmp.path()).expect("data root");
        let store = DiskBlobStore::open(&root).expect("open the store");
        let hash = store.put(b"invented object").expect("store the object");
        let (ab, cd, name) = names(&hash);
        let path = tmp.path().join("blobs/sha256").join(ab).join(cd).join(name);

        // Another file with the same bytes takes the name between the read and the unlink.
        let exchanged = DiskBlobStore::with_hooks(&root, Box::new(Exchange(path.clone())))
            .expect("open the store");
        assert!(matches!(
            exchanged.remove(&hash),
            Err(BlobError::Confined(_))
        ));
        assert!(path.is_file());

        // Other bytes under the name are a replacement, though a regular file.
        std::fs::write(&path, b"invented replacement").expect("replace the bytes");
        assert!(matches!(
            store.remove(&hash),
            Err(BlobError::Corrupt(named)) if named == hash
        ));
        assert_eq!(
            std::fs::read(&path).expect("replacement stays"),
            b"invented replacement"
        );
    }
}

#[cfg(test)]
mod retry_stream_tests {
    use super::*;
    use orch_core::store::blob::BlobStore;
    use orch_core::store::retries::stream::{RetryStreamAdmission, RetryStreamError};
    use tokio_util::sync::CancellationToken;

    #[test]
    fn confined_stream_verifies_without_whole_get_and_honors_cancellation() {
        let tmp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(tmp.path()).unwrap();
        let store = DiskBlobStore::open(&root).unwrap();
        let bytes = "é🙂".repeat(22_000).into_bytes();
        let hash = store.put(&bytes).unwrap();
        assert_eq!(store.stream_len(&hash).unwrap(), bytes.len() as u64);
        let admission = RetryStreamAdmission::new(65_536);
        let mut window = admission.buffer(65_536).unwrap();
        let token = CancellationToken::new();
        let mut seen = 0;
        store
            .read_windowed(&hash, window.as_mut_slice(), &token, &mut |part| {
                assert!(part.len() <= 65_536);
                assert_eq!(part, &bytes[seen..seen + part.len()]);
                seen += part.len();
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, bytes.len());
        token.cancel();
        assert!(matches!(
            store.read_windowed(&hash, window.as_mut_slice(), &token, &mut |_| panic!(
                "cancelled callback"
            )),
            Err(RetryStreamError::Cancelled)
        ));
        let (ab, cd, name) = names(&hash);
        let path = tmp.path().join("blobs/sha256").join(ab).join(cd).join(name);
        std::fs::write(path, vec![b'x'; bytes.len()]).unwrap();
        assert!(matches!(
            store.read_windowed(
                &hash,
                window.as_mut_slice(),
                &CancellationToken::new(),
                &mut |_| Ok(())
            ),
            Err(RetryStreamError::Corrupt)
        ));
    }
}

#[cfg(test)]
mod registered_read_tests {
    use super::*;

    fn stored(
        bytes: &[u8],
    ) -> (
        tempfile::TempDir,
        DiskBlobStore,
        BlobHash,
        std::path::PathBuf,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(temp.path()).unwrap();
        let store = DiskBlobStore::open(&root).unwrap();
        let hash = store.put(bytes).unwrap();
        let (ab, cd, name) = names(&hash);
        let path = temp
            .path()
            .join("blobs/sha256")
            .join(ab)
            .join(cd)
            .join(name);
        store.take_accesses();
        (temp, store, hash, path)
    }

    /// The bytes asked for and received, over every read.
    fn totals(accesses: &[Access]) -> (usize, usize) {
        accesses.iter().fold((0, 0), |sum, access| {
            (sum.0 + access.asked, sum.1 + access.got)
        })
    }

    fn ops(accesses: &[Access]) -> Vec<&'static str> {
        accesses.iter().map(|access| access.op).collect()
    }

    #[test]
    fn reads_the_registered_extent_and_one_probe_byte() {
        for size in [0, 1, REGISTERED_WINDOW, 2 * REGISTERED_WINDOW + 7] {
            let bytes = vec![b'x'; size];
            let (_temp, store, hash, _) = stored(&bytes);
            let read = store
                .read_registered(&hash, size as u64, &mut || true)
                .unwrap();
            assert!(read == Some(bytes), "{size}");
            let accesses = store.take_accesses();
            assert_eq!(ops(&accesses)[..2], ["open", "stat"], "{size}");
            assert_eq!(totals(&accesses), (size + 1, size), "{size}");
            assert!(
                accesses
                    .iter()
                    .all(|access| access.asked <= REGISTERED_WINDOW),
                "{size}"
            );
        }
    }

    #[test]
    fn a_length_that_differs_from_the_registration_reads_nothing() {
        let (_temp, store, hash, _) = stored(b"synthetic");
        for size in [8, 10] {
            let read = store.read_registered(&hash, size, &mut || true).unwrap();
            assert!(read.is_none(), "{size}");
            assert_eq!(ops(&store.take_accesses()), ["open", "stat"], "{size}");
        }
    }

    #[test]
    fn growth_or_truncation_after_the_length_check_is_caught_within_one_byte() {
        let bytes = vec![b'x'; 2 * REGISTERED_WINDOW];
        for changed in [3 * REGISTERED_WINDOW, REGISTERED_WINDOW / 2] {
            let (_temp, store, hash, path) = stored(&bytes);
            // The first call comes after the length check and before any read.
            let mut calls = 0;
            let read = store
                .read_registered(&hash, bytes.len() as u64, &mut || {
                    if calls == 0 {
                        std::fs::write(&path, vec![b'x'; changed]).unwrap();
                    }
                    calls += 1;
                    true
                })
                .unwrap();
            assert!(read.is_none(), "{changed}");
            let (_, got) = totals(&store.take_accesses());
            assert_eq!(got, changed.min(bytes.len() + 1), "{changed}");
        }
    }

    #[test]
    fn other_bytes_of_the_same_length_and_a_missing_file_are_errors() {
        let (_temp, store, hash, path) = stored(b"synthetic");
        std::fs::write(&path, b"different").unwrap();
        assert!(matches!(
            store.read_registered(&hash, 9, &mut || true),
            Err(BlobError::Corrupt(named)) if named == hash
        ));
        std::fs::remove_file(&path).unwrap();
        assert!(matches!(
            store.read_registered(&hash, 9, &mut || true),
            Err(BlobError::NotFound(named)) if named == hash
        ));
    }

    #[test]
    fn a_stop_between_two_windows_reads_no_further() {
        let bytes = vec![b'x'; 3 * REGISTERED_WINDOW];
        let (_temp, store, hash, _) = stored(&bytes);
        let mut windows = 0;
        let read = store
            .read_registered(&hash, bytes.len() as u64, &mut || {
                windows += 1;
                windows == 1
            })
            .unwrap();
        assert!(read.is_none());
        assert_eq!(
            totals(&store.take_accesses()),
            (REGISTERED_WINDOW, REGISTERED_WINDOW)
        );
    }

    #[test]
    fn a_registration_over_the_object_limit_touches_no_file() {
        let (_temp, store, hash, _) = stored(b"synthetic");
        assert!(matches!(
            store.read_registered(&hash, MAX_BLOB_BYTES + 1, &mut || true),
            Err(BlobError::TooLarge { .. })
        ));
        assert_eq!(store.take_accesses(), []);
    }
}

#[cfg(test)]
mod read_only_tests {
    use super::*;
    #[test]
    fn existing_object_reader_never_creates_or_repairs_directories() {
        let temp = tempfile::tempdir().unwrap();
        let root = ConfinedDir::open(temp.path()).unwrap();
        assert!(DiskBlobStore::open_read_only(&root).is_err());
        assert!(!temp.path().join("blobs").exists());
        let store = DiskBlobStore::open(&root).unwrap();
        let hash = store.put(b"synthetic").unwrap();
        drop(store);
        std::fs::remove_dir(temp.path().join("blobs/tmp")).unwrap();
        let read = DiskBlobStore::open_read_only(&root).unwrap();
        assert_eq!(read.get(&hash).unwrap(), b"synthetic");
        assert!(read.put(b"synthetic").is_err());
        assert!(read.remove(&hash).is_err());
        assert!(!temp.path().join("blobs/tmp").exists());
        assert_eq!(read.get(&hash).unwrap(), b"synthetic");
    }
}
