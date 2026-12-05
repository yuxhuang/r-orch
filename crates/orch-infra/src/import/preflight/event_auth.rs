//! Fixed-block authentication for mutable JSONL sources. Only records, never
//! source bytes, live in the anonymous scratch permitted by the T21 decision.
use sha2::{Digest, Sha256};
use std::fs::File;
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

const BLOCK: usize = 65_536;
const RECORD: u64 = 40;

fn invalid() -> io::Error {
    io::Error::other("event authentication failed")
}

fn floor(file: &File, growth: u64) -> io::Result<()> {
    let stat = nix::sys::statvfs::fstatvfs(file).map_err(io::Error::from)?;
    let total = stat
        .blocks()
        .checked_mul(stat.fragment_size())
        .ok_or_else(invalid)?;
    let free = stat
        .blocks_available()
        .checked_mul(stat.fragment_size())
        .ok_or_else(invalid)?;
    let required = (5 * 1024 * 1024 * 1024).max(total / 20);
    if free.checked_sub(growth).is_none_or(|free| free < required) {
        return Err(io::Error::other(
            "event authentication scratch below disk floor",
        ));
    }
    Ok(())
}

pub(super) struct Index {
    file: Option<Arc<File>>,
    seal: Arc<OnceLock<u64>>,
    len: u64,
    digest: Sha256,
    current: Sha256,
    current_bytes: u64,
    exclusions: Vec<PathBuf>,
    cancel: Arc<AtomicBool>,
    space: fn(&File, u64) -> io::Result<()>,
}
impl Index {
    pub(super) fn new(exclusions: Vec<PathBuf>, cancel: Arc<AtomicBool>) -> Self {
        Self {
            file: None,
            seal: Arc::new(OnceLock::new()),
            len: 0,
            digest: Sha256::new(),
            current: Sha256::new(),
            current_bytes: 0,
            exclusions,
            cancel,
            space: floor,
        }
    }
    fn check_cancel(&self) -> io::Result<()> {
        if self.cancel.load(Ordering::Relaxed) {
            return Err(io::Error::other("cancelled"));
        }
        Ok(())
    }
    pub(super) fn start(&mut self) -> io::Result<u64> {
        self.check_cancel()?;
        if self.seal.get().is_some() {
            return Err(invalid());
        }
        if self.file.is_none() {
            let file =
                crate::import::run_plan::Planner::new(self.exclusions.clone()).create_scratch()?;
            // Match the data directory's supported local filesystems. The signed
            // scratch permission does not admit an NFS or unknown temporary mount.
            #[cfg(target_os = "linux")]
            if !matches!(
                nix::sys::statfs::fstatfs(&file)
                    .map_err(io::Error::from)?
                    .filesystem_type()
                    .0,
                0xef53 | 0x58465342 | 0x9123683e | 0xf2f52010 | 0x01021994 | 0x794c7630
            ) {
                return Err(io::Error::other(
                    "event metadata requires a local filesystem",
                ));
            }
            (self.space)(&file, 0)?;
            self.file = Some(Arc::new(file));
        }
        self.current = Sha256::new();
        self.current_bytes = 0;
        Ok(self.len)
    }
    fn record(&mut self, block: &[u8]) -> io::Result<()> {
        if block.is_empty() || block.len() > BLOCK || self.seal.get().is_some() {
            return Err(invalid());
        }
        let file = self.file.as_ref().ok_or_else(invalid)?;
        self.check_cancel()?;
        (self.space)(file, RECORD)?;
        let next = self.len.checked_add(RECORD).ok_or_else(invalid)?;
        let mut record = [0; RECORD as usize];
        record[..8].copy_from_slice(&(block.len() as u64).to_be_bytes());
        record[8..].copy_from_slice(&Sha256::digest(block));
        file.write_all_at(&record, self.len)?;
        self.current_bytes = self
            .current_bytes
            .checked_add(block.len() as u64)
            .ok_or_else(invalid)?;
        self.current.update(record);
        self.digest.update(record);
        self.len = next;
        Ok(())
    }
    pub(super) fn extent(&self, start: u64, bytes: u64) -> io::Result<Extent> {
        let records = bytes.div_ceil(BLOCK as u64);
        if bytes != self.current_bytes
            || start.checked_add(records.checked_mul(RECORD).ok_or_else(invalid)?) != Some(self.len)
        {
            return Err(invalid());
        }
        Ok(Extent {
            file: self.file.as_ref().ok_or_else(invalid)?.clone(),
            seal: self.seal.clone(),
            start,
            bytes,
            end: self.len,
            digest: self.current.clone().finalize().into(),
            cancel: self.cancel.clone(),
        })
    }
    pub(super) fn finish(&self) -> io::Result<()> {
        if let Some(file) = &self.file {
            self.check_cancel()?;
            (self.space)(file, 0)?;
            file.sync_data()?;
            if file.metadata()?.len() != self.len
                || hash_extent(file, 0, self.len, &self.cancel)?
                    != <[u8; 32]>::from(self.digest.clone().finalize())
            {
                return Err(invalid());
            }
        }
        self.seal.set(self.len).map_err(|_| invalid())
    }
}

fn hash_extent(file: &File, start: u64, end: u64, cancel: &AtomicBool) -> io::Result<[u8; 32]> {
    let mut digest = Sha256::new();
    let mut buffer = [0; 4096];
    let mut offset = start;
    while offset < end {
        if cancel.load(Ordering::Relaxed) {
            return Err(io::Error::other("cancelled"));
        }
        let size = (end - offset).min(buffer.len() as u64) as usize;
        file.read_exact_at(&mut buffer[..size], offset)?;
        digest.update(&buffer[..size]);
        offset = offset.checked_add(size as u64).ok_or_else(invalid)?;
    }
    Ok(digest.finalize().into())
}

#[derive(Clone)]
pub(super) struct Extent {
    file: Arc<File>,
    seal: Arc<OnceLock<u64>>,
    start: u64,
    end: u64,
    bytes: u64,
    digest: [u8; 32],
    cancel: Arc<AtomicBool>,
}

/// Fill a complete raw block despite short reads; an error never exposes a
/// partially read block. EventStream carries line state across these blocks.
fn fill(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<usize> {
    let mut used = 0;
    while used < buffer.len() {
        match reader.read(&mut buffer[used..]) {
            Ok(0) => break,
            Ok(n) => used += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(used)
}

pub(super) struct Recording<'a, R> {
    inner: R,
    index: &'a mut Index,
    buffer: Box<[u8; BLOCK]>,
    cursor: usize,
    used: usize,
    eof: bool,
}
impl<'a, R> Recording<'a, R> {
    pub(super) fn new(inner: R, index: &'a mut Index) -> Self {
        Self {
            inner,
            index,
            buffer: Box::new([0; BLOCK]),
            cursor: 0,
            used: 0,
            eof: false,
        }
    }
}
impl<R: Read> Read for Recording<'_, R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.cursor == self.used && !self.eof {
            self.used = fill(&mut self.inner, self.buffer.as_mut())?;
            self.cursor = 0;
            self.eof = self.used < BLOCK;
            if self.used > 0 {
                self.index.record(&self.buffer[..self.used])?;
            }
        }
        let n = output.len().min(self.used - self.cursor);
        output[..n].copy_from_slice(&self.buffer[self.cursor..self.cursor + n]);
        self.cursor += n;
        Ok(n)
    }
}

pub(super) struct Verified<R> {
    inner: R,
    extent: Extent,
    record: u64,
    remaining: u64,
    buffer: Box<[u8; BLOCK]>,
    cursor: usize,
    used: usize,
    eof: bool,
}
impl<R: Read> Verified<R> {
    pub(super) fn new(inner: R, extent: Extent) -> io::Result<Self> {
        let total = *extent.seal.get().ok_or_else(invalid)?;
        if extent.start > extent.end
            || extent.end > total
            || extent.file.metadata()?.len() != total
            || extent.end - extent.start
                != extent
                    .bytes
                    .div_ceil(BLOCK as u64)
                    .checked_mul(RECORD)
                    .ok_or_else(invalid)?
            || hash_extent(&extent.file, extent.start, extent.end, &extent.cancel)? != extent.digest
        {
            return Err(invalid());
        }
        Ok(Self {
            inner,
            record: extent.start,
            remaining: extent.bytes,
            extent,
            buffer: Box::new([0; BLOCK]),
            cursor: 0,
            used: 0,
            eof: false,
        })
    }
}
impl<R: Read> Read for Verified<R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.cursor == self.used && !self.eof {
            if self.extent.file.metadata()?.len() != *self.extent.seal.get().ok_or_else(invalid)? {
                return Err(invalid());
            }
            let expected = self.remaining.min(BLOCK as u64) as usize;
            let used = fill(&mut self.inner, self.buffer.as_mut())?;
            if used != expected {
                return Err(invalid());
            }
            if expected == 0 {
                if self.record != self.extent.end {
                    return Err(invalid());
                }
                self.eof = true;
                return Ok(0);
            }
            let mut record = [0; RECORD as usize];
            let next = self.record.checked_add(RECORD).ok_or_else(invalid)?;
            if next > self.extent.end {
                return Err(invalid());
            }
            self.extent.file.read_exact_at(&mut record, self.record)?;
            if record[..8] != (used as u64).to_be_bytes()
                || record[8..] != Sha256::digest(&self.buffer[..used])[..]
            {
                return Err(invalid());
            }
            self.record = next;
            self.remaining -= used as u64;
            self.used = used;
            self.cursor = 0;
        }
        let n = output.len().min(self.used - self.cursor);
        output[..n].copy_from_slice(&self.buffer[self.cursor..self.cursor + n]);
        self.cursor += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::os::unix::fs::MetadataExt;

    fn indexed(bytes: &[u8]) -> (Index, Extent) {
        let mut index = Index::new(Vec::new(), Arc::new(AtomicBool::new(false)));
        let start = index.start().unwrap();
        let mut reader = Recording::new(Cursor::new(bytes), &mut index);
        let mut actual = Vec::new();
        reader.read_to_end(&mut actual).unwrap();
        assert_eq!(actual, bytes);
        let extent = index.extent(start, bytes.len() as u64).unwrap();
        index.finish().unwrap();
        (index, extent)
    }

    #[test]
    fn empty_exact_and_short_blocks_round_trip_with_fixed_metadata() {
        for len in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK] {
            let bytes = vec![b'x'; len];
            let (index, extent) = indexed(&bytes);
            let file = index.file.as_ref().unwrap();
            assert_eq!(
                file.metadata().unwrap().len(),
                (len as u64).div_ceil(BLOCK as u64) * RECORD
            );
            assert_eq!(file.metadata().unwrap().nlink(), 0);
            assert_eq!(file.metadata().unwrap().mode() & 0o777, 0o600);
            let mut verified = Verified::new(Cursor::new(&bytes), extent).unwrap();
            let mut actual = Vec::new();
            verified.read_to_end(&mut actual).unwrap();
            assert_eq!(actual, bytes);
        }
    }

    struct Partial<R>(R);
    impl<R: Read> Read for Partial<R> {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            let n = output.len().min(13);
            self.0.read(&mut output[..n])
        }
    }
    #[test]
    fn partial_reads_are_filled_before_exposure_and_preserve_parser_state() {
        use crate::import::{
            document::Limits,
            event::{EventItem, EventStream},
        };
        let mut bytes = vec![b' '; BLOCK - 4];
        bytes.extend_from_slice(b"0\r\n");
        bytes.extend_from_slice("\"é\\r\\n\"\r\n\n42".as_bytes());
        let (_, extent) = indexed(&bytes);
        let verified = Verified::new(Partial(Cursor::new(&bytes)), extent).unwrap();
        let items = EventStream::<_, serde_json::Value>::new(verified, Limits::EVENT)
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(items.len(), 4);
        assert!(matches!(items[0], EventItem::Event { line: 1, .. }));
        assert!(matches!(items[1], EventItem::Event { line: 2, .. }));
        assert!(matches!(items[3], EventItem::Event { line: 4, .. }));
    }

    #[test]
    fn changed_truncated_or_extra_source_never_exposes_bad_block() {
        let bytes = vec![b'a'; BLOCK * 2 + 3];
        for case in 0..3 {
            let (_, extent) = indexed(&bytes);
            let mut changed = bytes.clone();
            match case {
                0 => changed[BLOCK + 7] = b'b',
                1 => {
                    changed.truncate(BLOCK + 9);
                }
                _ => changed.push(b'x'),
            }
            let mut verified = Verified::new(Cursor::new(changed), extent).unwrap();
            let mut first = vec![0; BLOCK];
            verified.read_exact(&mut first).unwrap();
            assert_eq!(first, bytes[..BLOCK]);
            let mut rest = Vec::new();
            assert!(verified.read_to_end(&mut rest).is_err());
            assert!(rest.iter().all(|byte| *byte == b'a'));
            assert!(rest.len() <= BLOCK);
        }
    }

    struct Eio {
        left: usize,
    }
    impl Read for Eio {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            if self.left == 0 {
                return Err(io::Error::from_raw_os_error(nix::libc::EIO));
            }
            let n = self.left.min(output.len());
            output[..n].fill(b'a');
            self.left -= n;
            Ok(n)
        }
    }
    #[test]
    fn terminal_source_eio_does_not_expose_partial_block() {
        let bytes = vec![b'a'; BLOCK * 2];
        let (_, extent) = indexed(&bytes);
        let mut verified = Verified::new(Eio { left: BLOCK + 9 }, extent).unwrap();
        let mut out = Vec::new();
        assert_eq!(
            verified.read_to_end(&mut out).unwrap_err().raw_os_error(),
            Some(nix::libc::EIO)
        );
        assert_eq!(out, bytes[..BLOCK]);
    }

    #[test]
    fn metadata_corruption_short_reads_and_unsealed_extents_refuse() {
        let bytes = vec![b'a'; BLOCK + 9];
        for case in 0..3 {
            let (index, extent) = indexed(&bytes);
            let file = index.file.as_ref().unwrap();
            match case {
                0 => file.write_all_at(&[1], 8).unwrap(),
                1 => file.set_len(RECORD).unwrap(),
                _ => file.set_len(RECORD * 3).unwrap(),
            }
            assert!(Verified::new(Cursor::new(&bytes), extent).is_err());
        }
        let mut index = Index::new(Vec::new(), Arc::new(AtomicBool::new(false)));
        let start = index.start().unwrap();
        let extent = index.extent(start, 0).unwrap();
        assert!(Verified::new(Cursor::new([]), extent).is_err());
    }

    #[test]
    fn multiple_extents_do_not_alias_and_no_record_is_added_after_seal() {
        let mut index = Index::new(Vec::new(), Arc::new(AtomicBool::new(false)));
        let mut extents = Vec::new();
        for bytes in [&b"one"[..], &b"two"[..], &b""[..]] {
            let start = index.start().unwrap();
            io::copy(&mut Recording::new(bytes, &mut index), &mut io::sink()).unwrap();
            extents.push(index.extent(start, bytes.len() as u64).unwrap());
        }
        index.finish().unwrap();
        for (extent, bytes) in extents
            .into_iter()
            .zip([&b"one"[..], &b"two"[..], &b""[..]])
        {
            let mut out = Vec::new();
            Verified::new(bytes, extent)
                .unwrap()
                .read_to_end(&mut out)
                .unwrap();
            assert_eq!(out, bytes);
        }
        assert!(index.start().is_err());
        assert!(index.record(b"x").is_err());
    }
    #[test]
    fn cancellation_and_injected_floor_refusal_stop_metadata_growth() {
        let cancel = Arc::new(AtomicBool::new(false));
        let mut index = Index::new(Vec::new(), cancel.clone());
        index.start().unwrap();
        index.space = |_, _| Err(io::Error::other("injected disk floor"));
        assert!(index.record(b"never recorded").is_err());
        assert_eq!(index.file.as_ref().unwrap().metadata().unwrap().len(), 0);
        index.space = floor;
        cancel.store(true, Ordering::Relaxed);
        assert!(index.record(b"cancelled").is_err());
        assert!(index.finish().is_err());
        assert_eq!(index.file.as_ref().unwrap().metadata().unwrap().len(), 0);
    }
    #[test]
    fn anonymous_scratch_child() {
        let Some(ready) = std::env::var_os("ORCH_TEST_EVENT_AUTH_READY") else {
            return;
        };
        let (_, extent) = indexed(b"synthetic");
        let metadata = extent.file.metadata().unwrap();
        assert_eq!(metadata.nlink(), 0);
        assert_eq!(metadata.mode() & 0o777, 0o600);
        std::fs::write(ready, b"ready").unwrap();
        loop {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    #[test]
    fn abrupt_death_leaves_no_event_metadata_file() {
        let root = tempfile::tempdir().unwrap();
        let ready = root.path().join("ready");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("HOME", root.path())
            .env("TMPDIR", root.path())
            .env("ORCH_TEST_EVENT_AUTH_READY", &ready)
            .args([
                "--exact",
                "import::preflight::event_auth::tests::anonymous_scratch_child",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !ready.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let observed = ready.exists();
        let _ = child.kill();
        child.wait().unwrap();
        assert!(observed, "scratch child did not create ready signal");
        let entries: Vec<_> = std::fs::read_dir(root.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(entries, vec![std::ffi::OsString::from("ready")]);
    }
    #[test]
    fn metadata_failure_after_a_verified_block_exposes_no_pending_bytes() {
        let bytes = vec![b'a'; BLOCK * 2];
        for truncate in [true, false] {
            let (_, extent) = indexed(&bytes);
            let file = extent.file.clone();
            let mut verified = Verified::new(Cursor::new(&bytes), extent).unwrap();
            let mut prefix = vec![0; BLOCK];
            verified.read_exact(&mut prefix).unwrap();
            assert_eq!(prefix, bytes[..BLOCK]);
            if truncate {
                file.set_len(RECORD).unwrap();
            } else {
                file.write_all_at(&[0xff], RECORD + 8).unwrap();
            }
            let mut pending = Vec::new();
            assert!(verified.read_to_end(&mut pending).is_err());
            assert!(pending.is_empty());
        }
    }
}
