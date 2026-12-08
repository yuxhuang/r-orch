//! Fixed-block authentication for mutable JSONL sources. Only records, never
//! source bytes, are retained, and they stay in memory: one 40-byte record per
//! 64 KiB source block. No temporary file is created for events, so the single
//! scratch file the owner's escalation 15 permits stays the native Run planner's.
//!
//! The records grow by 40 bytes per 64 KiB block of event source (about 0.06%)
//! and live as long as the prepared import. The ledger is charged for the
//! allocation that holds them, not for the bytes used: the capacity doubles in
//! whole records, and each doubling reserves the entire new allocation while the
//! old one is still charged, since a buffer that moves holds both. Only then is the
//! old charge released, and the charge lives with the records.
use crate::import::memory::{Budget, Mechanism, Reservation};
use sha2::{Digest, Sha256};
use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

const BLOCK: usize = 65_536;
const RECORD: u64 = 40;
const MEMORY_REFUSED: &str = "event authentication records exceed memory";

fn invalid() -> io::Error {
    io::Error::other("event authentication failed")
}

/// The records and their reservation, which ends with the last extent.
pub(super) struct Sealed {
    records: Vec<u8>,
    _charge: Option<Reservation>,
}
pub(super) struct Index {
    records: Vec<u8>,
    /// The bytes of `records.capacity()`: the allocation, not its used length.
    charge: Option<Reservation>,
    budget: Budget,
    /// The sealed records, shared with every extent. Nothing reads before it is set.
    seal: Arc<OnceLock<Sealed>>,
    current_bytes: u64,
    cancel: Arc<AtomicBool>,
}
impl Index {
    pub(super) fn new(cancel: Arc<AtomicBool>, budget: Budget) -> Self {
        Self {
            records: Vec::new(),
            charge: None,
            budget,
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
        if self.records.len() == self.records.capacity() {
            self.grow()?;
        }
        self.records
            .extend_from_slice(&(block.len() as u64).to_be_bytes());
        self.records.extend_from_slice(&Sha256::digest(block));
        self.current_bytes = bytes;
        Ok(())
    }
    /// Replace the full allocation with one twice its size (one record at first).
    /// The new allocation is reserved before it exists, on top of the old one still
    /// held; a refusal is latched in the budget, where the check reads it back as a
    /// memory refusal, and leaves the records as they were. The old charge goes only
    /// after the old allocation has been freed.
    fn grow(&mut self) -> io::Result<()> {
        let size = (self.records.capacity() as u64)
            .checked_mul(2)
            .map(|doubled| doubled.max(RECORD))
            .ok_or_else(invalid)?;
        let mut held = self
            .budget
            .reserve(Mechanism::Orch, size)
            .map_err(io::Error::other)?;
        let mut grown = Vec::new();
        grown
            .try_reserve_exact(size as usize)
            .map_err(|_| io::Error::other(MEMORY_REFUSED))?;
        // The allocator may hand back more than was asked: charge what is held.
        let excess = (grown.capacity() as u64).saturating_sub(size);
        if excess > 0 {
            held.grow(excess).map_err(io::Error::other)?;
        }
        grown.extend_from_slice(&self.records);
        self.records = grown;
        self.charge = Some(held);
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
            .set(Sealed {
                records: std::mem::take(&mut self.records),
                _charge: self.charge.take(),
            })
            .map_err(|_| invalid())
    }
}

#[derive(Clone)]
pub(super) struct Extent {
    seal: Arc<OnceLock<Sealed>>,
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
        let total = extent.seal.get().ok_or_else(invalid)?.records.len() as u64;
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
                .records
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
        let mut index = Index::new(
            Arc::new(AtomicBool::new(false)),
            Budget::new(Default::default()),
        );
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
                index.seal.get().unwrap().records.len() as u64,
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
        let mut index = Index::new(
            Arc::new(AtomicBool::new(false)),
            Budget::new(Default::default()),
        );
        let start = index.start().unwrap();
        let extent = index.extent(start, 0).unwrap();
        assert!(Verified::new(Cursor::new([]), extent).is_err());
    }

    #[test]
    fn multiple_extents_do_not_alias_and_no_record_is_added_after_seal() {
        let mut index = Index::new(
            Arc::new(AtomicBool::new(false)),
            Budget::new(Default::default()),
        );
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
        let mut index = Index::new(cancel.clone(), Budget::new(Default::default()));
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
        assert_eq!(index.seal.get().unwrap().records.len() as u64, 4 * RECORD);
        let (empty, _) = indexed(b"");
        assert!(empty.seal.get().unwrap().records.is_empty());
    }
    /// Index `blocks` full blocks of one extent, returning the index and the extent.
    fn fill_blocks(budget: &Budget, blocks: usize) -> (Index, Extent) {
        let mut index = Index::new(Arc::new(AtomicBool::new(false)), budget.clone());
        let start = index.start().unwrap();
        let bytes = vec![b'q'; blocks * BLOCK];
        io::copy(&mut Recording::new(&bytes[..], &mut index), &mut io::sink()).unwrap();
        let extent = index.extent(start, bytes.len() as u64).unwrap();
        (index, extent)
    }
    fn limited(bytes: u64) -> Budget {
        Budget::new(bytes.to_string().parse::<MemoryLimit>().unwrap())
    }
    use crate::import::memory::MemoryLimit;

    #[test]
    fn the_ledger_holds_the_capacity_until_the_last_extent_drops() {
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let before = budget.remaining().unwrap();
        // Three records live in an allocation of four: the charge is the allocation.
        let (mut index, extent) = fill_blocks(&budget, 3);
        assert_eq!(index.records.len() as u64, 3 * RECORD);
        assert_eq!(index.records.capacity() as u64, 4 * RECORD);
        assert_eq!(budget.remaining().unwrap(), before - 4 * RECORD);
        index.finish().unwrap();
        drop(index);
        assert_eq!(budget.remaining().unwrap(), before - 4 * RECORD);
        drop(extent);
        assert_eq!(budget.remaining().unwrap(), before);
    }

    #[test]
    fn a_growth_that_moves_the_records_is_admitted_with_the_old_allocation_still_held() {
        // The capacity runs 1, 2, 4 records. A doubling to n records is admitted while
        // n/2 are still charged, so it peaks at 1.5 n; afterwards only n stay charged.
        for (blocks, peak, kept) in [(1, RECORD, RECORD), (2, 3 * RECORD, 2 * RECORD)]
            .into_iter()
            .chain([(3, 6 * RECORD, 4 * RECORD), (5, 12 * RECORD, 8 * RECORD)])
        {
            // Exactly the peak is admitted and settles at the capacity.
            let exact = limited(peak);
            let (index, extent) = fill_blocks(&exact, blocks);
            assert_eq!(exact.remaining().unwrap(), peak - kept, "{blocks} blocks");
            assert!(exact.failure().is_none());
            drop((index, extent));
            assert_eq!(exact.remaining().unwrap(), peak, "{blocks} blocks released");

            // One byte short is refused when the last doubling is reserved: the new
            // allocation was never made, the records that were stored stay, and the
            // refusal is the ledger's, with the byte count the doubling needed.
            let short = limited(peak - 1);
            let mut index = Index::new(Arc::new(AtomicBool::new(false)), short.clone());
            index.start().unwrap();
            let mut stored = 0;
            let mut refused = None;
            for _ in 0..blocks {
                match index.record(b"block") {
                    Ok(()) => stored += 1,
                    Err(error) => refused = Some(error),
                }
            }
            assert!(refused.is_some(), "{blocks} blocks");
            let failure = short.failure().expect("latched");
            assert_eq!(
                (failure.limit, failure.observed, failure.mechanism),
                (peak - 1, Some(peak), Mechanism::Orch)
            );
            assert_eq!(index.records.len() as u64, stored * RECORD);
            drop(index);
            assert_eq!(short.remaining().unwrap(), peak - 1, "nothing leaked");
        }
    }

    #[test]
    fn a_refusal_for_the_overlap_is_not_a_refusal_for_the_capacity() {
        // Two records are charged 80 bytes. Doubling to four needs 160 more while the
        // 80 are held: 240. A limit of 200 holds the new allocation alone but not
        // both, so the third record is refused though its capacity would fit.
        let budget = limited(200);
        let mut index = Index::new(Arc::new(AtomicBool::new(false)), budget.clone());
        index.start().unwrap();
        index.record(b"one").unwrap();
        index.record(b"two").unwrap();
        assert_eq!(budget.remaining().unwrap(), 200 - 2 * RECORD);
        assert!(index.record(b"three").is_err());
        assert_eq!(budget.failure().unwrap().observed, Some(240));
        assert_eq!(index.records.len() as u64, 2 * RECORD);
        assert_eq!(budget.remaining().unwrap(), 200 - 2 * RECORD);
    }

    #[test]
    fn records_within_the_capacity_cost_the_ledger_nothing_more() {
        // The third record opens room for a fourth: only the fifth block grows again.
        let budget = limited(6 * RECORD);
        let mut index = Index::new(Arc::new(AtomicBool::new(false)), budget.clone());
        index.start().unwrap();
        for _ in 0..4 {
            index.record(b"x").unwrap();
        }
        assert_eq!(budget.remaining().unwrap(), 2 * RECORD);
        assert!(
            index.record(b"x").is_err(),
            "the fifth block must double to 8"
        );
        assert_eq!(index.records.len() as u64, 4 * RECORD);
    }

    #[test]
    fn a_refused_reservation_stores_nothing_and_is_latched_in_the_budget() {
        // Two records fit in 80 bytes, but not the doubling to four behind them.
        let budget = limited(3 * RECORD);
        let mut index = Index::new(Arc::new(AtomicBool::new(false)), budget.clone());
        index.start().unwrap();
        index.record(b"one").unwrap();
        index.record(b"two").unwrap();
        assert!(index.record(b"three").is_err());
        assert!(budget.failure().is_some());
        assert_eq!(index.records.len() as u64, 2 * RECORD);
    }
}
