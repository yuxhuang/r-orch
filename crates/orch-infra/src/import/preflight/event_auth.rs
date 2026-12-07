//! Fixed-block authentication for mutable JSONL sources. Only records, never
//! source bytes, are retained, and they stay in memory: one 40-byte record per
//! 64 KiB source block. No temporary file is created for events, so the single
//! scratch file the owner's escalation 15 permits stays the native Run planner's.
//!
//! The memory ledger does not exist at this head. The records grow by 40 bytes
//! per 64 KiB block of event source (about 0.06%) and live as long as the
//! prepared import; the selected-memory ledger of #633 must reserve them.
use sha2::{Digest, Sha256};
use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

const BLOCK: usize = 65_536;
const RECORD: u64 = 40;

fn invalid() -> io::Error {
    io::Error::other("event authentication failed")
}

pub(super) struct Index {
    records: Vec<u8>,
    /// The sealed records, shared with every extent. Nothing reads before it is set.
    seal: Arc<OnceLock<Vec<u8>>>,
    current_bytes: u64,
    cancel: Arc<AtomicBool>,
}
impl Index {
    pub(super) fn new(cancel: Arc<AtomicBool>) -> Self {
        Self {
            records: Vec::new(),
            seal: Arc::new(OnceLock::new()),
            current_bytes: 0,
            cancel,
        }
    }
    fn len(&self) -> u64 {
        self.records.len() as u64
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
        self.current_bytes = 0;
        Ok(self.len())
    }
    fn record(&mut self, block: &[u8]) -> io::Result<()> {
        if block.is_empty() || block.len() > BLOCK || self.seal.get().is_some() {
            return Err(invalid());
        }
        self.check_cancel()?;
        let bytes = self
            .current_bytes
            .checked_add(block.len() as u64)
            .ok_or_else(invalid)?;
        self.records
            .try_reserve(RECORD as usize)
            .map_err(|_| io::Error::other("event authentication records exceed memory"))?;
        self.records
            .extend_from_slice(&(block.len() as u64).to_be_bytes());
        self.records.extend_from_slice(&Sha256::digest(block));
        self.current_bytes = bytes;
        Ok(())
    }
    pub(super) fn extent(&self, start: u64, bytes: u64) -> io::Result<Extent> {
        let records = bytes.div_ceil(BLOCK as u64);
        if bytes != self.current_bytes
            || start.checked_add(records.checked_mul(RECORD).ok_or_else(invalid)?)
                != Some(self.len())
        {
            return Err(invalid());
        }
        Ok(Extent {
            seal: self.seal.clone(),
            start,
            bytes,
            end: self.len(),
        })
    }
    pub(super) fn finish(&mut self) -> io::Result<()> {
        self.check_cancel()?;
        self.seal
            .set(std::mem::take(&mut self.records))
            .map_err(|_| invalid())
    }
}

#[derive(Clone)]
pub(super) struct Extent {
    seal: Arc<OnceLock<Vec<u8>>>,
    start: u64,
    end: u64,
    bytes: u64,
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
        let total = extent.seal.get().ok_or_else(invalid)?.len() as u64;
        if extent.start > extent.end
            || extent.end > total
            || extent.end - extent.start
                != extent
                    .bytes
                    .div_ceil(BLOCK as u64)
                    .checked_mul(RECORD)
                    .ok_or_else(invalid)?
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
            let next = self.record.checked_add(RECORD).ok_or_else(invalid)?;
            if next > self.extent.end {
                return Err(invalid());
            }
            let record = self
                .extent
                .seal
                .get()
                .ok_or_else(invalid)?
                .get(self.record as usize..next as usize)
                .ok_or_else(invalid)?;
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

    fn indexed(bytes: &[u8]) -> (Index, Extent) {
        let mut index = Index::new(Arc::new(AtomicBool::new(false)));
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
            assert_eq!(
                index.seal.get().unwrap().len() as u64,
                (len as u64).div_ceil(BLOCK as u64) * RECORD
            );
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
    fn mismatched_and_unsealed_extents_refuse() {
        let bytes = vec![b'a'; BLOCK + 9];
        for case in 0..3 {
            let (_, mut extent) = indexed(&bytes);
            match case {
                0 => extent.bytes += BLOCK as u64,
                1 => extent.end += RECORD,
                _ => extent.start += RECORD,
            }
            assert!(Verified::new(Cursor::new(&bytes), extent).is_err());
        }
        let mut index = Index::new(Arc::new(AtomicBool::new(false)));
        let start = index.start().unwrap();
        let extent = index.extent(start, 0).unwrap();
        assert!(Verified::new(Cursor::new([]), extent).is_err());
    }

    #[test]
    fn multiple_extents_do_not_alias_and_no_record_is_added_after_seal() {
        let mut index = Index::new(Arc::new(AtomicBool::new(false)));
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
    fn cancellation_stops_metadata_growth() {
        let cancel = Arc::new(AtomicBool::new(false));
        let mut index = Index::new(cancel.clone());
        index.start().unwrap();
        cancel.store(true, Ordering::Relaxed);
        assert!(index.record(b"cancelled").is_err());
        assert!(index.finish().is_err());
        assert!(index.records.is_empty());
    }
    #[test]
    fn retained_records_are_forty_bytes_per_block_and_no_file_is_created() {
        // The only retained state is the in-memory record vector: one record per
        // block, none for an empty source, and no handle to any file.
        let bytes = vec![b'z'; 3 * BLOCK + 1];
        let (index, _) = indexed(&bytes);
        assert_eq!(index.seal.get().unwrap().len() as u64, 4 * RECORD);
        let (empty, _) = indexed(b"");
        assert!(empty.seal.get().unwrap().is_empty());
    }
}
