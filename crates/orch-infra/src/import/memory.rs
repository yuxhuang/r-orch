//! Shared, invocation-owned admission before controlled allocations.
//!
//! Charges are source-based working envelopes, not measurements of RSS or a
//! promise about a foreign allocator. Callers reserve before allocating and keep
//! guards through blocking work, SQL receipt drain, rendering and cleanup. No
//! ledger lock is held across I/O or await. Each invocation creates a fresh
//! budget, including resume; the choice is not authenticated source identity.
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    str::FromStr,
    sync::{Arc, Mutex},
};

/// A finite byte choice representable both by this host and SQLite.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryLimit(u64);
impl MemoryLimit {
    pub const DEFAULT: Self = Self(1_073_741_824);
    pub fn bytes(self) -> u64 {
        self.0
    }
}
impl Default for MemoryLimit {
    fn default() -> Self {
        Self::DEFAULT
    }
}
impl FromStr for MemoryLimit {
    type Err = &'static str;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        const ERROR: &str = "expected ASCII decimal bytes in 1..=9223372036854775807";
        if text.is_empty() {
            return Err(ERROR);
        }
        let mut value = 0u64;
        for digit in text.bytes() {
            if !digit.is_ascii_digit() {
                return Err(ERROR);
            }
            value = value
                .checked_mul(10)
                .and_then(|n| n.checked_add(u64::from(digit - b'0')))
                .ok_or(ERROR)?;
        }
        if value == 0 {
            return Err(ERROR);
        }
        i64::try_from(value).map_err(|_| ERROR)?;
        usize::try_from(value).map_err(|_| ERROR)?;
        Ok(Self(value))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mechanism {
    Fixed,
    Log,
    SqliteHeap,
    Metadata,
    Orch,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    PreWrite,
    PostWrite,
}

/// A path-free resource refusal. Unknown required bytes are never invented RSS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("import memory budget exhausted")]
pub struct MemoryFailure {
    pub limit: u64,
    pub observed: Option<u64>,
    pub mechanism: Mechanism,
}

#[derive(Debug, Default)]
struct Ledger {
    used: u64,
    // Retained for the entire invocation: a lower global readback cannot erase
    // pages allocated earlier under a larger cap. Count this global heap once,
    // regardless of the number of participating connections or contexts.
    heap: Option<u64>,
    failure: Option<MemoryFailure>,
}
#[derive(Debug, Clone)]
pub struct Budget {
    limit: MemoryLimit,
    state: Arc<Mutex<Ledger>>,
}
impl Budget {
    /// Constructs accounting only; the caller reserves its fixed/report/cleanup
    /// envelopes before inspecting source or destination state.
    pub fn new(limit: MemoryLimit) -> Self {
        Self {
            limit,
            state: Arc::new(Mutex::new(Ledger::default())),
        }
    }
    pub fn limit(&self) -> MemoryLimit {
        self.limit
    }
    pub fn remaining(&self) -> Result<u64, MemoryFailure> {
        let state = self
            .state
            .lock()
            .map_err(|_| self.error(Mechanism::Fixed, None))?;
        self.limit
            .bytes()
            .checked_sub(state.used)
            .ok_or_else(|| self.error(Mechanism::Fixed, None))
    }
    pub(crate) fn shares_ledger(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    pub fn reserve(&self, mechanism: Mechanism, bytes: u64) -> Result<Reservation, MemoryFailure> {
        self.charge(mechanism, bytes)?;
        Ok(Reservation {
            budget: self.clone(),
            bytes,
            mechanism,
        })
    }
    fn charge(&self, mechanism: Mechanism, bytes: u64) -> Result<(), MemoryFailure> {
        let mut state = self.state.lock().map_err(|_| self.error(mechanism, None))?;
        let required = state.used.checked_add(bytes);
        if let Some(required) = required.filter(|n| *n <= self.limit.bytes()) {
            state.used = required;
            Ok(())
        } else {
            let error = self.error(mechanism, required);
            state.failure.get_or_insert(error);
            Err(error)
        }
    }
    fn error(&self, mechanism: Mechanism, observed: Option<u64>) -> MemoryFailure {
        MemoryFailure {
            limit: self.limit.bytes(),
            observed,
            mechanism,
        }
    }
    /// First resource failure, retained even when a storage port erases a typed
    /// library error. A poisoned ledger supplies an unknown fixed-cost failure.
    pub fn failure(&self) -> Option<MemoryFailure> {
        match self.state.lock() {
            Ok(s) => s.failure,
            Err(_) => Some(self.error(Mechanism::Fixed, None)),
        }
    }
    pub fn opaque_heap_failure(&self) -> MemoryFailure {
        let error = self.error(Mechanism::SqliteHeap, None);
        if let Ok(mut state) = self.state.lock() {
            state.failure.get_or_insert(error);
        }
        error
    }
    /// Records checked arithmetic failure before the caller allocates.
    pub fn overflow(&self, mechanism: Mechanism) -> MemoryFailure {
        let error = self.error(mechanism, None);
        if let Ok(mut state) = self.state.lock() {
            state.failure.get_or_insert(error);
        }
        error
    }
    /// Reserve one invocation-wide SQLite heap. Retained until all budget
    /// owners drop; a later context may tighten but cannot release its history.
    pub fn sqlite_heap(&self, maximum: u64) -> Result<u64, MemoryFailure> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| self.error(Mechanism::SqliteHeap, None))?;
        if let Some(heap) = state.heap {
            return Ok(heap.min(maximum));
        }
        let remaining = self
            .limit
            .bytes()
            .checked_sub(state.used)
            .ok_or_else(|| self.error(Mechanism::SqliteHeap, None))?;
        let heap = maximum.min(remaining);
        if heap == 0 {
            let error = self.error(Mechanism::SqliteHeap, state.used.checked_add(1));
            state.failure.get_or_insert(error);
            return Err(error);
        }
        state.used = state
            .used
            .checked_add(heap)
            .ok_or_else(|| self.error(Mechanism::SqliteHeap, None))?;
        state.heap = Some(heap);
        Ok(heap)
    }
}

/// Non-cloneable ownership of one charge. `grow` reserves additional bytes
/// before in-place capacity growth. For a moving reallocation, reserve a second
/// guard for the entire new allocation, then drop the old guard only after the
/// old allocation is freed. Never assume realloc frees old storage first.
#[derive(Debug)]
pub struct Reservation {
    budget: Budget,
    bytes: u64,
    mechanism: Mechanism,
}
impl Reservation {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    /// Whether this charge is on `budget`'s ledger, for a consumer handed a
    /// reservation it must not accept from another invocation.
    pub fn belongs_to(&self, budget: &Budget) -> bool {
        Arc::ptr_eq(&self.budget.state, &budget.state)
    }
    /// Move `other`'s charge into this guard without touching the ledger, so a
    /// per-item guard can become part of the batch that now owns the item. Both
    /// guards must belong to one budget and one mechanism; otherwise `other` is
    /// handed back unchanged.
    pub fn absorb(&mut self, mut other: Reservation) -> Result<(), Reservation> {
        if !Arc::ptr_eq(&self.budget.state, &other.budget.state)
            || self.mechanism != other.mechanism
        {
            return Err(other);
        }
        match self.bytes.checked_add(other.bytes) {
            Some(total) => {
                self.bytes = total;
                other.bytes = 0;
                Ok(())
            }
            None => Err(other),
        }
    }
    /// Split `bytes` of this guard into one of its own. The ledger is unchanged:
    /// the total charged stays the same until either guard drops. `None` when
    /// this guard holds fewer bytes.
    pub fn split_off(&mut self, bytes: u64) -> Option<Reservation> {
        self.bytes = self.bytes.checked_sub(bytes)?;
        Some(Reservation {
            budget: self.budget.clone(),
            bytes,
            mechanism: self.mechanism,
        })
    }
    pub fn grow(&mut self, additional: u64) -> Result<(), MemoryFailure> {
        let total = self
            .bytes
            .checked_add(additional)
            .ok_or_else(|| self.budget.overflow(self.mechanism))?;
        self.budget.charge(self.mechanism, additional)?;
        self.bytes = total;
        Ok(())
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut state) = self.budget.state.lock() {
            if let Some(used) = state.used.checked_sub(self.bytes) {
                state.used = used;
            } else {
                state.failure = Some(self.budget.error(self.mechanism, None));
                state.used = self.budget.limit.bytes();
            }
        }
        // Poison stays poisoned; never recover capacity from an uncertain ledger.
    }
}

impl fmt::Display for MemoryLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn decimal_parser_checks_range_and_default() {
        assert_eq!(MemoryLimit::default().bytes(), 1_073_741_824);
        for (text, bytes) in [
            ("1", 1),
            ("00042", 42),
            ("9223372036854775807", i64::MAX as u64),
        ] {
            assert_eq!(text.parse::<MemoryLimit>().unwrap().bytes(), bytes);
        }
        for text in [
            "",
            "0",
            "000",
            "+1",
            "-1",
            " 1",
            "1 ",
            "1_000",
            "1GB",
            "1.0",
            "1e3",
            "١",
            "9223372036854775808",
            "18446744073709551616",
        ] {
            assert!(text.parse::<MemoryLimit>().is_err(), "{text}");
        }
    }
    fn budget(bytes: u64) -> Budget {
        Budget::new(bytes.to_string().parse().unwrap())
    }
    #[test]
    fn equality_fits_and_live_guards_share_capacity() {
        let b = budget(10);
        let a = b.reserve(Mechanism::Fixed, 4).unwrap();
        let c = b.clone().reserve(Mechanism::Orch, 6).unwrap();
        assert_eq!(b.remaining().unwrap(), 0);
        let error = b.reserve(Mechanism::Metadata, 1).unwrap_err();
        assert_eq!(
            error,
            MemoryFailure {
                limit: 10,
                observed: Some(11),
                mechanism: Mechanism::Metadata
            }
        );
        drop(a);
        assert_eq!(b.remaining().unwrap(), 4);
        drop(c);
        assert_eq!(b.remaining().unwrap(), 10);
    }
    #[test]
    fn the_sqlite_heap_is_charged_once_and_kept_for_the_whole_invocation() {
        let b = budget(100);
        assert_eq!(b.sqlite_heap(30).unwrap(), 30);
        assert_eq!(b.remaining().unwrap(), 70);
        // Later contexts share the one charge. A smaller cap does not return it
        // and a larger one cannot raise the heap above what is already retained.
        assert_eq!(b.clone().sqlite_heap(30).unwrap(), 30);
        assert_eq!(b.sqlite_heap(10).unwrap(), 10);
        assert_eq!(b.sqlite_heap(50).unwrap(), 30);
        assert_eq!(b.remaining().unwrap(), 70);
        // With nothing left the heap is refused, and the refusal is remembered.
        let full = budget(20);
        let _held = full.reserve(Mechanism::Orch, 20).unwrap();
        let error = full.sqlite_heap(5).unwrap_err();
        assert_eq!(error.mechanism, Mechanism::SqliteHeap);
        assert_eq!(full.failure(), Some(error));
        assert_eq!(full.remaining().unwrap(), 0);
    }
    #[test]
    fn growth_reserves_before_reallocation_and_drop_releases_exactly_once() {
        let b = budget(20);
        let old = b.reserve(Mechanism::Orch, 8).unwrap();
        // Both allocations coexist while a buffer moves: charge the new block
        // separately, release old only after copying and freeing it.
        assert!(b.reserve(Mechanism::Orch, 13).is_err());
        let mut new = b.reserve(Mechanism::Orch, 12).unwrap();
        drop(old);
        new.grow(8).unwrap();
        assert_eq!(b.remaining().unwrap(), 0);
        assert!(new.grow(u64::MAX).unwrap_err().observed.is_none());
        drop(new);
        assert_eq!(b.remaining().unwrap(), 20);
    }
    #[test]
    fn absorb_and_split_move_a_charge_without_changing_the_ledger() {
        let b = budget(10);
        let mut a = b.reserve(Mechanism::Orch, 3).unwrap();
        let c = b.reserve(Mechanism::Orch, 4).unwrap();
        a.absorb(c).unwrap();
        assert_eq!((a.bytes(), b.remaining().unwrap()), (7, 3));
        let part = a.split_off(5).unwrap();
        assert_eq!((a.bytes(), part.bytes(), b.remaining().unwrap()), (2, 5, 3));
        assert!(a.split_off(3).is_none());
        assert_eq!(a.bytes(), 2, "a refused split leaves the guard whole");
        drop(part);
        assert_eq!(b.remaining().unwrap(), 8);
        drop(a);
        assert_eq!(b.remaining().unwrap(), 10);
    }
    #[test]
    fn absorb_refuses_another_ledger_or_mechanism() {
        let (b, other) = (budget(10), budget(10));
        let mut a = b.reserve(Mechanism::Orch, 1).unwrap();
        let foreign = other.reserve(Mechanism::Orch, 2).unwrap();
        let foreign = a.absorb(foreign).unwrap_err();
        assert_eq!((a.bytes(), foreign.bytes()), (1, 2));
        let fixed = b.reserve(Mechanism::Fixed, 2).unwrap();
        let fixed = a.absorb(fixed).unwrap_err();
        drop((a, foreign, fixed));
        assert_eq!(
            (b.remaining().unwrap(), other.remaining().unwrap()),
            (10, 10)
        );
    }
    #[test]
    fn checked_required_overflow_is_unknown() {
        let b = budget(i64::MAX as u64);
        let _a = b.reserve(Mechanism::Fixed, 1).unwrap();
        assert_eq!(
            b.reserve(Mechanism::Orch, u64::MAX).unwrap_err().observed,
            None
        );
    }
    #[test]
    fn concurrent_guards_cannot_over_admit() {
        let b = budget(7);
        let barrier = std::sync::Barrier::new(8);
        std::thread::scope(|s| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        let result = b.reserve(Mechanism::Orch, 1);
                        barrier.wait();
                        result
                    })
                })
                .collect();
            let held: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            assert_eq!(held.iter().filter(|r| r.is_ok()).count(), 7);
            assert_eq!(b.remaining().unwrap(), 0);
        });
        assert_eq!(b.remaining().unwrap(), 7);
    }
    #[test]
    fn poisoned_ledger_fails_closed() {
        let b = budget(10);
        let _ = std::panic::catch_unwind(|| {
            let _held = b.state.lock().unwrap();
            panic!("synthetic");
        });
        assert_eq!(b.remaining().unwrap_err().observed, None);
        assert!(b.reserve(Mechanism::Fixed, 0).is_err());
    }
    #[test]
    fn opaque_heap_error_is_path_free_and_count_unknown() {
        let b = budget(100);
        let error = b.opaque_heap_failure();
        assert_eq!(
            error,
            MemoryFailure {
                limit: 100,
                observed: None,
                mechanism: Mechanism::SqliteHeap
            }
        );
        assert_eq!(error.to_string(), "import memory budget exhausted");
        assert_eq!(b.failure(), Some(error));
    }
}

/// Stable MSD byte order over borrowed keys. A proper prefix precedes its
/// extensions; equal keys retain input order. Each key/depth is visited only
/// a constant number of times, including long common prefixes. There are at
/// most 2N nontrivial ranges, each with 257 constant-sized buckets.
///
/// Scratch is two N-element usize vectors and at most N range triples
/// ([`Self::SCRATCH_BYTES_PER_KEY`] per key). Keys are never copied. Like the
/// comparison sort it replaces, this workspace is not reserved on its own: the
/// caller must already hold a charge of at least that much per key (see
/// `preflight::source`, whose per-entry admission asserts exactly this).
///
/// Library-first exemption: the binding import contract requires literal
/// linear byte work, stable ordering and no new dependency.
pub(crate) struct ByteRadix;

impl ByteRadix {
    /// Bytes of scratch per sorted key: `order` and `output` (one `usize` each)
    /// and, at most, one `(start, end, depth)` range per key.
    pub(crate) const SCRATCH_BYTES_PER_KEY: u64 = (5 * std::mem::size_of::<usize>()) as u64;

    /// `order[destination] = original index`, in stable byte order of the keys.
    pub(crate) fn order<T, F>(items: &[T], key: F) -> Vec<usize>
    where
        F: Fn(&T) -> &[u8],
    {
        let n = items.len();
        let mut order: Vec<_> = (0..n).collect();
        if n < 2 {
            return order;
        }
        let mut output = vec![0; n];
        // Pending ranges are disjoint and hold at least two members each, so
        // at most n / 2 are live at once and this never grows.
        let mut ranges = Vec::with_capacity(n);
        ranges.push((0, n, 0));
        while let Some((start, end, mut depth)) = ranges.pop() {
            let shortest = order[start..end]
                .iter()
                .map(|&i| key(&items[i]).len())
                .min()
                .expect("nonempty range");
            // Skip shared bytes before distributing. Unary common-prefix
            // ranges must not pay for 257 buckets at every byte.
            while depth < shortest {
                let byte = key(&items[order[start]])[depth];
                if order[start + 1..end]
                    .iter()
                    .any(|&i| key(&items[i])[depth] != byte)
                {
                    break;
                }
                depth += 1;
            }
            let bucket = |i: usize| key(&items[i]).get(depth).map_or(0, |b| usize::from(*b) + 1);
            let mut counts = [0; 257];
            for &i in &order[start..end] {
                counts[bucket(i)] += 1;
            }
            let mut offsets = [start; 257];
            for b in 1..257 {
                offsets[b] = offsets[b - 1] + counts[b - 1];
            }
            let mut next = offsets;
            for &i in &order[start..end] {
                let b = bucket(i);
                output[next[b]] = i;
                next[b] += 1;
            }
            order[start..end].copy_from_slice(&output[start..end]);
            // Bucket 0 holds the keys that ended here: equal, already in input order.
            for b in 1..257 {
                if counts[b] > 1 {
                    ranges.push((offsets[b], offsets[b] + counts[b], depth + 1));
                }
            }
        }
        order
    }

    /// Reorders `items` in place into the stable byte order of their keys.
    pub(crate) fn sort<T, F>(items: &mut [T], key: F)
    where
        F: Fn(&T) -> &[u8],
    {
        let order = Self::order(items, key);
        Self::permute(items, order);
    }

    /// Reorders `items` in place into the stable order of an unsigned key. Its
    /// big-endian bytes make integer order byte order, at most eight
    /// distributions. The eight key bytes per item are held beside the scratch.
    pub(crate) fn sort_by_u64<T, F>(items: &mut [T], key: F)
    where
        F: Fn(&T) -> u64,
    {
        let keys: Vec<_> = items.iter().map(|item| key(item).to_be_bytes()).collect();
        let order = Self::order(&keys, |k| k.as_slice());
        Self::permute(items, order);
    }

    fn permute<T>(items: &mut [T], mut order: Vec<usize>) {
        // order[destination] = original source. Walk each cycle once, using
        // the permutation itself as the visited set, without another buffer.
        for start in 0..order.len() {
            let mut current = start;
            while order[current] != start {
                let next = order[current];
                items.swap(current, next);
                order[current] = current;
                current = next;
            }
            order[current] = current;
        }
    }
}

mod catalogue_types {
    pub trait Sealed {}
    impl Sealed for usize {}
    impl Sealed for String {}
    impl Sealed for str {}
    impl Sealed for Vec<u8> {}
    impl Sealed for [u8] {}
    impl Sealed for (String, String) {}
    impl Sealed for (orch_core::store::EntityKind, String) {}
    impl Sealed for (String, Option<u64>) {}
    impl Sealed for (&str, &str) {}
    impl Sealed for (orch_core::store::EntityKind, &str) {}
    impl<T: Sealed + ?Sized> Sealed for &T {}
}
/// Injective, ordered symbols for the importer's distinct key spaces.
/// Component terminators are zero; source bytes are 1..=256, so embedded NULs
/// cannot collide with a component boundary. Entity ordinals match EntityKind.
pub trait CatalogueKey: catalogue_types::Sealed {
    fn symbols(&self) -> usize;
    fn symbol(&self, offset: usize) -> u16;
    fn owned_bytes(&self) -> usize;
}
impl CatalogueKey for String {
    fn symbols(&self) -> usize {
        self.len() + 1
    }
    fn symbol(&self, offset: usize) -> u16 {
        self.as_bytes().get(offset).map_or(0, |b| u16::from(*b) + 1)
    }
    fn owned_bytes(&self) -> usize {
        self.len()
    }
}
impl CatalogueKey for (String, String) {
    fn symbols(&self) -> usize {
        self.0.len() + self.1.len() + 2
    }
    fn symbol(&self, offset: usize) -> u16 {
        if offset <= self.0.len() {
            self.0.symbol(offset)
        } else {
            self.1.symbol(offset - self.0.len() - 1)
        }
    }
    fn owned_bytes(&self) -> usize {
        self.0.len() + self.1.len()
    }
}
impl CatalogueKey for (orch_core::store::EntityKind, String) {
    fn symbols(&self) -> usize {
        self.1.len() + 2
    }
    fn symbol(&self, offset: usize) -> u16 {
        use orch_core::store::EntityKind::*;
        if offset == 0 {
            match self.0 {
                Task => 1,
                Goal => 2,
                Agent => 3,
                Team => 4,
                Run => 5,
                Message => 6,
                Context => 7,
                Config => 8,
                Template => 9,
            }
        } else {
            self.1.symbol(offset - 1)
        }
    }
    fn owned_bytes(&self) -> usize {
        self.1.len()
    }
}
impl CatalogueKey for str {
    fn symbols(&self) -> usize {
        self.len() + 1
    }
    fn symbol(&self, offset: usize) -> u16 {
        self.as_bytes().get(offset).map_or(0, |b| u16::from(*b) + 1)
    }
    fn owned_bytes(&self) -> usize {
        self.len()
    }
}
/// Filesystem names and their folds, which need not be UTF-8.
impl CatalogueKey for Vec<u8> {
    fn symbols(&self) -> usize {
        self.len() + 1
    }
    fn symbol(&self, offset: usize) -> u16 {
        self.as_slice().symbol(offset)
    }
    fn owned_bytes(&self) -> usize {
        self.len()
    }
}
impl CatalogueKey for [u8] {
    fn symbols(&self) -> usize {
        self.len() + 1
    }
    fn symbol(&self, offset: usize) -> u16 {
        self.get(offset).map_or(0, |b| u16::from(*b) + 1)
    }
    fn owned_bytes(&self) -> usize {
        self.len()
    }
}
impl CatalogueKey for (&str, &str) {
    fn symbols(&self) -> usize {
        self.0.len() + self.1.len() + 2
    }
    fn symbol(&self, offset: usize) -> u16 {
        if offset <= self.0.len() {
            self.0.symbol(offset)
        } else {
            self.1.symbol(offset - self.0.len() - 1)
        }
    }
    fn owned_bytes(&self) -> usize {
        self.0.len() + self.1.len()
    }
}
impl CatalogueKey for (orch_core::store::EntityKind, &str) {
    fn symbols(&self) -> usize {
        self.1.len() + 2
    }
    fn symbol(&self, offset: usize) -> u16 {
        use orch_core::store::EntityKind::*;
        if offset == 0 {
            match self.0 {
                Task => 1,
                Goal => 2,
                Agent => 3,
                Team => 4,
                Run => 5,
                Message => 6,
                Context => 7,
                Config => 8,
                Template => 9,
            }
        } else {
            self.1.symbol(offset - 1)
        }
    }
    fn owned_bytes(&self) -> usize {
        self.1.len()
    }
}
impl<T: CatalogueKey + ?Sized> CatalogueKey for &T {
    fn symbols(&self) -> usize {
        (**self).symbols()
    }
    fn symbol(&self, offset: usize) -> u16 {
        (**self).symbol(offset)
    }
    fn owned_bytes(&self) -> usize {
        (**self).owned_bytes()
    }
}
/// Queries can borrow the same key space, never reinterpret another one.
pub trait CatalogueQuery<K>: CatalogueKey {}
impl<K: CatalogueKey> CatalogueQuery<K> for K {}
impl CatalogueQuery<String> for str {}
impl CatalogueQuery<Vec<u8>> for [u8] {}
impl CatalogueQuery<(String, String)> for (&str, &str) {}
impl CatalogueQuery<(orch_core::store::EntityKind, String)>
    for (orch_core::store::EntityKind, &str)
{
}
/// Borrowed producer views avoid constructing tuple/String keys before admission.
pub trait CatalogueInputKey: CatalogueKey {
    type Owned: CatalogueKey + Clone;
    fn copy_key(&self) -> Self::Owned;
}
impl<K: CatalogueKey + Clone> CatalogueInputKey for &K {
    type Owned = K;
    fn copy_key(&self) -> K {
        (*self).clone()
    }
}
impl CatalogueInputKey for &str {
    type Owned = String;
    fn copy_key(&self) -> String {
        (*self).to_owned()
    }
}
impl CatalogueInputKey for (&str, &str) {
    type Owned = (String, String);
    fn copy_key(&self) -> Self::Owned {
        (self.0.to_owned(), self.1.to_owned())
    }
}
impl CatalogueInputKey for (orch_core::store::EntityKind, &str) {
    type Owned = (orch_core::store::EntityKind, String);
    fn copy_key(&self) -> Self::Owned {
        (self.0, self.1.to_owned())
    }
}
pub trait CatalogueInputValue: catalogue_types::Sealed {
    type Owned: CatalogueValue;
    fn owned_bytes(&self) -> usize;
    fn copy_value(&self) -> Self::Owned;
}
impl<V: CatalogueValue> CatalogueInputValue for &V {
    type Owned = V;
    fn owned_bytes(&self) -> usize {
        CatalogueValue::owned_bytes(*self)
    }
    fn copy_value(&self) -> V {
        (*self).clone()
    }
}
impl CatalogueInputValue for &str {
    type Owned = String;
    fn owned_bytes(&self) -> usize {
        self.len()
    }
    fn copy_value(&self) -> String {
        (*self).to_owned()
    }
}
impl catalogue_types::Sealed for (&str, Option<u64>) {}
impl CatalogueInputValue for (&str, Option<u64>) {
    type Owned = (String, Option<u64>);
    fn owned_bytes(&self) -> usize {
        self.0.len()
    }
    fn copy_value(&self) -> Self::Owned {
        (self.0.to_owned(), self.1)
    }
}
/// Requested owned string bytes, separate from the Vec's inline element slots.
pub trait CatalogueValue: Clone + catalogue_types::Sealed {
    fn owned_bytes(&self) -> usize;
}
impl CatalogueValue for usize {
    fn owned_bytes(&self) -> usize {
        0
    }
}
impl CatalogueInputValue for usize {
    type Owned = usize;
    fn owned_bytes(&self) -> usize {
        0
    }
    fn copy_value(&self) -> usize {
        *self
    }
}
impl CatalogueValue for String {
    fn owned_bytes(&self) -> usize {
        self.len()
    }
}
impl CatalogueValue for (String, Option<u64>) {
    fn owned_bytes(&self) -> usize {
        self.0.len()
    }
}
const ABSENT: usize = usize::MAX;
#[derive(Debug, Clone, Copy)]
struct CatalogueNode {
    key: usize,
    start: usize,
    end: usize,
    parent: usize,
    child: usize,
    next: usize,
    value: usize,
}
impl CatalogueNode {
    fn root() -> Self {
        Self {
            key: ABSENT,
            start: 0,
            end: 0,
            parent: ABSENT,
            child: ABSENT,
            next: ABSENT,
            value: ABSENT,
        }
    }
}
/// Deterministic compressed byte trie. Edges refer into owned keys instead of
/// allocating a node per byte. There are at most 2N+1 nodes. Sibling lists have
/// at most 257 members; traversal never compares a previously consumed prefix.
///
/// Compatibility construction is unselected, like the legacy storage wrappers.
/// Selected importers use AdmittedCatalogue::build *before* cloning producers.
/// Library-first exemption: the binding import contract requires literal linear
/// byte work and forbids new dependencies; the existing planner uses the same
/// deterministic byte-order principle. No hash-performance assumption is used.
#[derive(Debug, Clone)]
pub struct Catalogue<K, V> {
    entries: Vec<(K, V)>,
    nodes: Vec<CatalogueNode>,
    work: u64,
}
impl<K: CatalogueKey, V> Default for Catalogue<K, V> {
    fn default() -> Self {
        Self::new()
    }
}
impl<K: CatalogueKey, V> Catalogue<K, V> {
    pub fn new() -> Self {
        Self {
            entries: Vec::new(),
            nodes: Vec::new(),
            work: 0,
        }
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    /// Allocate exactly for `additional` more keys: their entry slots and the
    /// at most `2N + 1` nodes, so no list moves while they are inserted.
    pub(crate) fn reserve(&mut self, additional: usize) {
        if additional == 0 {
            return;
        }
        self.entries.reserve_exact(additional);
        let nodes = (self.entries.len() + additional) * 2 + 1;
        self.nodes.reserve_exact(nodes - self.nodes.len());
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    fn find<Q: CatalogueKey + ?Sized>(&self, key: &Q) -> Option<usize> {
        let mut parent = 0;
        let mut depth = 0;
        if self.nodes.is_empty() {
            return None;
        }
        loop {
            let mut node = self.nodes[parent].child;
            while node != ABSENT {
                let edge = self.nodes[node];
                let symbol = self.entries[edge.key].0.symbol(edge.start);
                if symbol >= key.symbol(depth) {
                    break;
                }
                node = edge.next;
            }
            if node == ABSENT {
                return None;
            }
            let edge = self.nodes[node];
            for offset in edge.start..edge.end {
                if depth == key.symbols()
                    || self.entries[edge.key].0.symbol(offset) != key.symbol(depth)
                {
                    return None;
                }
                depth += 1;
            }
            if depth == key.symbols() {
                return (edge.value != ABSENT).then_some(edge.value);
            }
            parent = node;
        }
    }
    pub fn get(&self, key: &K) -> Option<&V> {
        self.get_key(key)
    }
    pub fn get_key<Q: CatalogueQuery<K> + ?Sized>(&self, key: &Q) -> Option<&V> {
        self.find(key).map(|i| &self.entries[i].1)
    }
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.get_mut_key(key)
    }
    pub fn get_mut_key<Q: CatalogueQuery<K> + ?Sized>(&mut self, key: &Q) -> Option<&mut V> {
        self.find(key).map(|i| &mut self.entries[i].1)
    }
    pub fn contains_key(&self, key: &K) -> bool {
        self.find(key).is_some()
    }
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        if self.nodes.is_empty() {
            self.nodes.push(CatalogueNode::root());
        }
        let mut parent = 0;
        let mut depth = 0;
        loop {
            let mut previous = ABSENT;
            let mut node = self.nodes[parent].child;
            while node != ABSENT {
                let edge = self.nodes[node];
                self.work += 1;
                if self.entries[edge.key].0.symbol(edge.start) >= key.symbol(depth) {
                    break;
                }
                previous = node;
                node = edge.next;
            }
            if node == ABSENT
                || self.entries[self.nodes[node].key]
                    .0
                    .symbol(self.nodes[node].start)
                    != key.symbol(depth)
            {
                let index = self.entries.len();
                let leaf = self.nodes.len();
                self.nodes.push(CatalogueNode {
                    key: index,
                    start: depth,
                    end: key.symbols(),
                    parent,
                    child: ABSENT,
                    next: node,
                    value: index,
                });
                if previous == ABSENT {
                    self.nodes[parent].child = leaf;
                } else {
                    self.nodes[previous].next = leaf;
                }
                self.entries.push((key, value));
                return None;
            }
            let edge = self.nodes[node];
            let mut common = 0;
            while edge.start + common < edge.end && depth + common < key.symbols() {
                self.work += 1;
                if self.entries[edge.key].0.symbol(edge.start + common)
                    != key.symbol(depth + common)
                {
                    break;
                }
                common += 1;
            }
            if edge.start + common < edge.end {
                // Split an edge once. Descendants retain their original key
                // slices; only immediate parent links change (at most 257).
                let suffix = self.nodes.len();
                self.nodes.push(CatalogueNode {
                    start: edge.start + common,
                    parent: node,
                    next: ABSENT,
                    ..edge
                });
                let mut child = edge.child;
                while child != ABSENT {
                    self.nodes[child].parent = suffix;
                    child = self.nodes[child].next;
                }
                let index = self.entries.len();
                let leaf = self.nodes.len();
                self.nodes.push(CatalogueNode {
                    key: index,
                    start: depth + common,
                    end: key.symbols(),
                    parent: node,
                    child: ABSENT,
                    next: ABSENT,
                    value: index,
                });
                let first = if key.symbol(depth + common)
                    < self.entries[edge.key].0.symbol(edge.start + common)
                {
                    self.nodes[leaf].next = suffix;
                    leaf
                } else {
                    self.nodes[suffix].next = leaf;
                    suffix
                };
                self.nodes[node] = CatalogueNode {
                    end: edge.start + common,
                    child: first,
                    value: ABSENT,
                    ..edge
                };
                self.entries.push((key, value));
                return None;
            }
            depth += common;
            if depth == key.symbols() {
                return Some(std::mem::replace(&mut self.entries[edge.value].1, value));
            }
            parent = node;
        }
    }
    pub fn iter(&self) -> CatalogueIter<'_, K, V> {
        CatalogueIter {
            catalogue: self,
            next: self.nodes.first().map_or(ABSENT, |n| n.child),
        }
    }
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(k, _)| k)
    }
    /// Compatibility mutation, outside selected inventory ownership. Canonicalize
    /// by trie traversal, then rebuild in linear byte work; no comparison sort.
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        let order: Vec<_> = self
            .iter()
            .map(|(k, _)| self.find(k).expect("owned key"))
            .collect();
        let mut at: Vec<_> = (0..self.len()).collect();
        let mut location = at.clone();
        for (target, original) in order.into_iter().enumerate() {
            let source = location[original];
            self.entries.swap(target, source);
            at.swap(target, source);
            location[at[target]] = target;
            location[at[source]] = source;
        }
        let entries = std::mem::take(&mut self.entries);
        self.nodes.clear();
        for (k, v) in entries {
            self.insert(k, v);
        }
        self.entries.iter_mut().map(|(_, v)| v)
    }
}
#[derive(Clone)]
pub struct CatalogueIter<'a, K, V> {
    catalogue: &'a Catalogue<K, V>,
    next: usize,
}
impl<'a, K, V> Iterator for CatalogueIter<'a, K, V> {
    type Item = (&'a K, &'a V);
    fn next(&mut self) -> Option<Self::Item> {
        if self.next == ABSENT {
            return None;
        }
        while self.catalogue.nodes[self.next].child != ABSENT {
            self.next = self.catalogue.nodes[self.next].child;
        }
        let leaf = self.next;
        let index = self.catalogue.nodes[leaf].value;
        while self.catalogue.nodes[self.next].next == ABSENT {
            self.next = self.catalogue.nodes[self.next].parent;
            if self.next == 0 {
                self.next = ABSENT;
                break;
            }
        }
        if self.next != ABSENT {
            self.next = self.catalogue.nodes[self.next].next;
        }
        let (k, v) = &self.catalogue.entries[index];
        Some((k, v))
    }
}
impl<K: CatalogueKey, V> FromIterator<(K, V)> for Catalogue<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let mut result = Self::new();
        for (k, v) in iter {
            result.insert(k, v);
        }
        result
    }
}
impl<K: CatalogueKey, V, const N: usize> From<[(K, V); N]> for Catalogue<K, V> {
    fn from(entries: [(K, V); N]) -> Self {
        entries.into_iter().collect()
    }
}
impl<K: CatalogueKey, V> std::ops::Index<&K> for Catalogue<K, V> {
    type Output = V;
    fn index(&self, key: &K) -> &V {
        self.get(key).expect("catalogue key absent")
    }
}
impl<'a, K: CatalogueKey, V> IntoIterator for &'a Catalogue<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = CatalogueIter<'a, K, V>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
impl<K: CatalogueKey, V> IntoIterator for Catalogue<K, V> {
    type Item = (K, V);
    type IntoIter = std::vec::IntoIter<(K, V)>;
    fn into_iter(mut self) -> Self::IntoIter {
        // The default map compatibility API is outside selected catalogues.
        // Reorder in linear byte work before moving out the original entries.
        let _ = self.values_mut();
        self.entries.into_iter()
    }
}
#[derive(Debug, thiserror::Error)]
pub enum CatalogueError {
    #[error(transparent)]
    Memory(#[from] MemoryFailure),
    #[error("duplicate authenticated inventory key")]
    Duplicate,
    #[error("invalid authenticated inventory key")]
    InvalidKey,
}
#[derive(Debug)]
struct AdmittedEntries<K, V> {
    catalogue: Catalogue<K, V>,
    _reservation: Reservation,
}
/// Immutable selected inventory. Clones share both the owned records and their
/// charge. No mutation/COW API can allocate behind the shared reservation.
#[derive(Debug)]
pub struct AdmittedCatalogue<K, V> {
    entries: Arc<AdmittedEntries<K, V>>,
}
impl<K, V> Clone for AdmittedCatalogue<K, V> {
    fn clone(&self) -> Self {
        Self {
            entries: self.entries.clone(),
        }
    }
}
impl<K: CatalogueKey + Clone, V: CatalogueValue> AdmittedCatalogue<K, V> {
    pub fn working_bytes(count: u64, key_bytes: u64, value_bytes: u64) -> Option<u64> {
        let nodes = count.checked_mul(2)?.checked_add(1)?;
        (std::mem::size_of::<AdmittedEntries<K, V>>() as u64)
            .checked_add(2 * std::mem::size_of::<usize>() as u64)?
            .checked_add(count.checked_mul(std::mem::size_of::<(K, V)>() as u64)?)?
            .checked_add(nodes.checked_mul(std::mem::size_of::<CatalogueNode>() as u64)?)?
            .checked_add(key_bytes)?
            .checked_add(value_bytes)
    }
    /// Two bounded producer visits: measure borrowed records, reserve all live
    /// capacities, then clone. The iterator must replay the same immutable
    /// records; every allocation and its owner remain charged until last clone.
    pub fn build<'a, I>(budget: &Budget, entries: I) -> Result<Self, CatalogueError>
    where
        K: 'a,
        V: 'a,
        I: Iterator<Item = (&'a K, &'a V)> + Clone,
    {
        Self::build_projected(budget, entries)
    }
    /// Source fields are borrowed until the full capacity/byte reservation is
    /// acquired. Both traversals and every produced key byte are bounded.
    pub fn build_projected<I, Q, R>(budget: &Budget, entries: I) -> Result<Self, CatalogueError>
    where
        I: Iterator<Item = (Q, R)> + Clone,
        Q: CatalogueInputKey<Owned = K>,
        R: CatalogueInputValue<Owned = V>,
    {
        let overflow = || budget.overflow(Mechanism::Orch);
        let mut count = 0u64;
        let mut keys = 0u64;
        let mut values = 0u64;
        for (k, v) in entries.clone() {
            count = count.checked_add(1).ok_or_else(overflow)?;
            keys = keys
                .checked_add(k.owned_bytes() as u64)
                .ok_or_else(overflow)?;
            values = values
                .checked_add(v.owned_bytes() as u64)
                .ok_or_else(overflow)?;
        }
        let bytes = Self::working_bytes(count, keys, values).ok_or_else(overflow)?;
        let reservation = budget.reserve(Mechanism::Orch, bytes)?;
        let count = usize::try_from(count).map_err(|_| overflow())?;
        let capacity = count
            .checked_mul(2)
            .and_then(|n| n.checked_add(1))
            .ok_or_else(overflow)?;
        let mut catalogue = Catalogue {
            entries: Vec::with_capacity(count),
            nodes: Vec::with_capacity(capacity),
            work: 0,
        };
        for (k, v) in entries {
            // Verify the replay before cloning, including current string sizes.
            // An inconsistent custom iterator is refused before its next clone.
            if catalogue.len() == count
                || k.owned_bytes() as u64 > keys
                || v.owned_bytes() as u64 > values
            {
                return Err(overflow().into());
            }
            keys -= k.owned_bytes() as u64;
            values -= v.owned_bytes() as u64;
            if catalogue.insert(k.copy_key(), v.copy_value()).is_some() {
                return Err(CatalogueError::Duplicate);
            }
        }
        if catalogue.len() != count || keys != 0 || values != 0 {
            return Err(overflow().into());
        }
        Ok(Self {
            entries: Arc::new(AdmittedEntries {
                catalogue,
                _reservation: reservation,
            }),
        })
    }
    pub fn get(&self, key: &K) -> Option<&V> {
        self.get_key(key)
    }
    pub fn get_key<Q: CatalogueQuery<K> + ?Sized>(&self, key: &Q) -> Option<&V> {
        self.entries.catalogue.get_key(key)
    }
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }
    pub fn len(&self) -> usize {
        self.entries.catalogue.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.catalogue.is_empty()
    }
    pub fn iter(&self) -> CatalogueIter<'_, K, V> {
        self.entries.catalogue.iter()
    }
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.iter().map(|(k, _)| k)
    }
    pub(crate) fn uses_budget(&self, budget: &Budget) -> bool {
        Arc::ptr_eq(&self.entries._reservation.budget.state, &budget.state)
    }
    pub(crate) fn as_catalogue(&self) -> &Catalogue<K, V> {
        &self.entries.catalogue
    }
    #[cfg(test)]
    fn work(&self) -> u64 {
        self.entries.catalogue.work
    }
    #[cfg(test)]
    fn node_count(&self) -> usize {
        self.entries.catalogue.nodes.len()
    }
}

#[cfg(test)]
mod catalogue_tests {
    use super::*;
    #[test]
    fn catalogue_admits_before_cloning_and_retains_shared_owners() {
        let entries = [("a".to_owned(), "x".to_owned())];
        let required = AdmittedCatalogue::<String, String>::working_bytes(1, 1, 1).unwrap();
        let b = Budget::new(required.to_string().parse().unwrap());
        let c = AdmittedCatalogue::build(&b, entries.iter().map(|(k, v)| (k, v))).unwrap();
        assert_eq!(b.remaining().unwrap(), 0);
        let clone = c.clone();
        drop(c);
        assert_eq!(b.remaining().unwrap(), 0);
        assert_eq!(clone.get_key("a"), Some(&"x".into()));
        drop(clone);
        assert_eq!(b.remaining().unwrap(), required);
        let small = Budget::new((required - 1).to_string().parse().unwrap());
        assert!(matches!(
            AdmittedCatalogue::build(&small, entries.iter().map(|(k, v)| (k, v))),
            Err(CatalogueError::Memory(_))
        ));
        assert!(AdmittedCatalogue::<String, String>::working_bytes(u64::MAX, 0, 0).is_none());
    }
    #[test]
    fn catalogue_keeps_byte_identity_order_and_rejects_duplicates() {
        let entries = [
            ("a\0".to_owned(), "1".to_owned()),
            ("a".into(), "2".into()),
            ("".into(), "3".into()),
            ("é".into(), "4".into()),
        ];
        let b = Budget::new(MemoryLimit::DEFAULT);
        let c = AdmittedCatalogue::build(&b, entries.iter().map(|(k, v)| (k, v))).unwrap();
        assert_eq!(
            c.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>(),
            ["", "a", "a\0", "é"]
        );
        assert_eq!(c.get_key("missing"), None);
        assert!(matches!(
            AdmittedCatalogue::build(
                &b,
                entries.iter().chain(entries.iter()).map(|(k, v)| (k, v))
            ),
            Err(CatalogueError::Duplicate)
        ));
        let pairs = [
            (("a".to_owned(), "b\0c".to_owned()), "x".to_owned()),
            (("a\0b".to_owned(), "c".to_owned()), "y".to_owned()),
        ];
        let p = AdmittedCatalogue::build(&b, pairs.iter().map(|(k, v)| (k, v))).unwrap();
        assert_eq!(p.len(), 2);
        for (k, v) in &pairs {
            assert_eq!(p.get(k), Some(v));
        }
    }
    #[test]
    fn projected_catalogues_preserve_family_rank_and_attachment_bytes() {
        use orch_core::store::EntityKind::*;
        let source = [
            ((Task, "id"), ("a", Some(2))),
            ((Agent, "id"), ("b", Some(1))),
            ((Task, "id\0"), ("c", Some(3))),
        ];
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let c = AdmittedCatalogue::build_projected(&budget, source.into_iter()).unwrap();
        assert_eq!(c.get_key(&(Task, "id")), Some(&("a".to_owned(), Some(2))));
        assert_eq!(c.get_key(&(Agent, "id")), Some(&("b".to_owned(), Some(1))));
        assert_eq!(c.get_key(&(Goal, "id")), None);
        assert_eq!(
            c.keys().map(|k| k.0).collect::<Vec<_>>(),
            [Task, Task, Agent]
        );
        let events =
            AdmittedCatalogue::build_projected(&budget, [("run", "hash")].into_iter()).unwrap();
        assert_eq!(events.get_key("run"), Some(&"hash".to_owned()));
        let attachments = AdmittedCatalogue::build_projected(
            &budget,
            [(("task", "file\0name"), "hash")].into_iter(),
        )
        .unwrap();
        assert_eq!(
            attachments.get_key(&("task", "file\0name")),
            Some(&"hash".to_owned())
        );
        assert_eq!(attachments.get_key(&("task", "file")), None);
    }
    #[test]
    fn compatibility_catalogue_matches_order_and_mutation_without_comparison_sort() {
        let pairs = [("z", "1"), ("a\0", "2"), ("a", "3"), ("", "4"), ("z", "5")];
        let mut c: Catalogue<_, _> = pairs
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        assert_eq!(c.len(), 4);
        assert_eq!(c.insert("a".into(), "6".into()), Some("3".into()));
        assert_eq!(
            c.values_mut().map(|v| v.clone()).collect::<Vec<_>>(),
            ["4", "6", "2", "5"]
        );
        assert_eq!(
            c.clone().into_iter().collect::<Vec<_>>(),
            [
                ("".into(), "4".into()),
                ("a".into(), "6".into()),
                ("a\0".into(), "2".into()),
                ("z".into(), "5".into())
            ]
        );
        for (key, value) in c.iter() {
            assert_eq!(c.get(key), Some(value));
        }
    }
    #[test]
    fn catalogue_refusal_drops_partial_records_and_preserves_other_live_charges() {
        let budget = Budget::new(MemoryLimit::DEFAULT);
        let held = budget.reserve(Mechanism::Fixed, 23).unwrap();
        let before = budget.remaining().unwrap();
        let duplicate = [("x", "one"), ("x", "two")];
        assert!(matches!(
            AdmittedCatalogue::build_projected(&budget, duplicate.into_iter()),
            Err(CatalogueError::Duplicate)
        ));
        assert_eq!(budget.remaining().unwrap(), before);
        let empty = AdmittedCatalogue::<String, String>::build_projected(
            &budget,
            std::iter::empty::<(&str, &str)>(),
        )
        .unwrap();
        assert!(empty.is_empty());
        let shared = budget.clone();
        assert!(empty.uses_budget(&shared));
        assert!(!empty.uses_budget(&Budget::new(MemoryLimit::DEFAULT)));
        drop(empty);
        assert_eq!(budget.remaining().unwrap(), before);
        drop(held);
        assert_eq!(budget.remaining().unwrap(), MemoryLimit::DEFAULT.bytes());
    }
    #[test]
    fn catalogue_long_prefix_and_reverse_input_have_bounded_visits() {
        let entries: Vec<_> = (0..1000)
            .rev()
            .map(|n| (format!("{}{:04}", "p".repeat(4096), n), "h".to_owned()))
            .collect();
        let b = Budget::new(MemoryLimit::DEFAULT);
        let c = AdmittedCatalogue::build(&b, entries.iter().map(|(k, v)| (k, v))).unwrap();
        let bytes: usize = entries.iter().map(|(k, _)| k.len() + 1).sum();
        assert!(c.work() <= 258 * bytes as u64);
        assert!(c.node_count() <= 2 * entries.len() + 1);
        for (k, v) in &entries {
            assert_eq!(c.get(k), Some(v));
        }
    }
}

#[cfg(test)]
mod byte_radix_tests {
    use super::*;
    use std::cell::Cell;

    #[test]
    fn radix_matches_stable_byte_order_on_exhaustive_small_keys() {
        let mut keys = vec![Vec::new()];
        for a in [0, 1, 127, 255] {
            keys.push(vec![a]);
            for b in [0, 1, 127, 255] {
                keys.push(vec![a, b]);
            }
        }
        keys.extend([
            b"a-b.json".to_vec(),
            b"a.json".to_vec(),
            "é".as_bytes().to_vec(),
        ]);
        keys.reverse();
        keys.extend(keys.clone());
        let mut expected: Vec<_> = (0..keys.len()).collect();
        expected.sort_by_key(|&i| &keys[i]);
        assert_eq!(ByteRadix::order(&keys, Vec::as_slice), expected);
        let mut items: Vec<_> = keys.into_iter().enumerate().collect();
        let mut sorted = items.clone();
        sorted.sort_by(|a, b| a.1.cmp(&b.1));
        ByteRadix::sort(&mut items, |item| item.1.as_slice());
        assert_eq!(items, sorted, "equal keys keep input order");
        assert!(ByteRadix::order::<Vec<u8>, _>(&[], Vec::as_slice).is_empty());
        assert_eq!(ByteRadix::order(&[vec![255]], Vec::as_slice), [0]);
    }

    #[test]
    fn radix_key_visits_are_linear_in_key_bytes_for_long_common_prefixes() {
        for prefix in [0, 200, 2000] {
            let mut previous = None;
            for n in [1000usize, 2000, 4000] {
                let keys: Vec<_> = (0..n)
                    .rev()
                    .map(|i| {
                        let mut key = vec![b'p'; prefix];
                        key.extend_from_slice(&i.to_be_bytes());
                        key
                    })
                    .collect();
                let visits = Cell::new(0usize);
                let order = ByteRadix::order(&keys, |k| {
                    visits.set(visits.get() + 1);
                    k.as_slice()
                });
                assert_eq!(order, (0..n).rev().collect::<Vec<_>>());
                let bytes: usize = keys.iter().map(Vec::len).sum();
                assert!(
                    visits.get() <= bytes + 8 * n,
                    "n={n} prefix={prefix}: {} visits for {bytes} bytes",
                    visits.get()
                );
                // Doubling the input must at most (about) double the work.
                if let Some(before) = previous {
                    assert!(
                        visits.get() * 10 <= before * 21,
                        "n={n} prefix={prefix}: {} visits after {before}",
                        visits.get()
                    );
                }
                previous = Some(visits.get());
            }
        }
        let same = vec![vec![7; 4096]; 1000];
        assert_eq!(
            ByteRadix::order(&same, Vec::as_slice),
            (0..1000).collect::<Vec<_>>()
        );
    }

    #[test]
    fn radix_orders_unsigned_keys_and_keeps_equal_ones_in_input_order() {
        let values = [u64::MAX, 256, 0, 255, 1 << 56, 1, 256, 0, u64::MAX - 1, 257];
        let mut items: Vec<_> = values.into_iter().zip(0usize..).collect();
        let mut expected = items.clone();
        expected.sort_by_key(|item| item.0);
        ByteRadix::sort_by_u64(&mut items, |item| item.0);
        assert_eq!(items, expected);
        let mut none: [u64; 0] = [];
        ByteRadix::sort_by_u64(&mut none, |v| *v);
    }

    #[test]
    fn byte_name_catalogue_matches_exact_bytes_and_does_not_move_once_reserved() {
        let names: [&[u8]; 7] = [b"", b"a", b"a\0", b"a\0b", b"ab", b"\xff", b"\xff\xfe"];
        let mut catalogue: Catalogue<Vec<u8>, usize> = Catalogue::new();
        catalogue.reserve(names.len());
        let capacity = (catalogue.entries.capacity(), catalogue.nodes.capacity());
        for (i, name) in names.iter().enumerate().rev() {
            assert_eq!(catalogue.insert(name.to_vec(), i), None);
        }
        assert_eq!(
            (catalogue.entries.capacity(), catalogue.nodes.capacity()),
            capacity
        );
        assert_eq!(
            catalogue.keys().map(Vec::as_slice).collect::<Vec<_>>(),
            names
        );
        for (i, name) in names.iter().enumerate() {
            assert_eq!(catalogue.get_key(*name), Some(&i));
            *catalogue.get_mut_key(*name).unwrap() += 1;
            assert_eq!(catalogue.get(&name.to_vec()), Some(&(i + 1)));
        }
        for absent in [&b"b"[..], b"a\0c", b"abc", b"\xfe", &[b'a'; 65_536]] {
            assert_eq!(catalogue.get_key(absent), None);
            assert!(catalogue.get_mut_key(absent).is_none());
        }
    }

    #[test]
    fn radix_scratch_is_two_index_vectors_and_at_most_one_range_per_key() {
        assert_eq!(
            ByteRadix::SCRATCH_BYTES_PER_KEY,
            (std::mem::size_of::<usize>() * 2 + std::mem::size_of::<(usize, usize, usize)>())
                as u64
        );
    }

    /// R116, "Linear in orch code only": no entry-sized comparison sort or ordered
    /// catalogue returns to these files unnoticed. Each retained line is bounded by
    /// a constant or by the operator's flags, never by the source.
    #[test]
    fn linear_import_files_keep_only_their_bounded_comparison_work() {
        const ORDERED: [&str; 8] = [
            ".sort(",
            ".sort_by",
            ".sort_unstable",
            "BTreeMap<",
            "BTreeMap::",
            "BTreeSet<",
            "BTreeSet::",
            "BinaryHeap",
        ];
        for (name, source, retained) in [
            ("memory.rs", include_str!("memory.rs"), &[][..]),
            ("run_plan.rs", include_str!("run_plan.rs"), &[]),
            (
                "preflight/check.rs",
                include_str!("preflight/check.rs"),
                &[],
            ),
            (
                "preflight/compatibility.rs",
                include_str!("preflight/compatibility.rs"),
                // At most `REPORT_LIMIT` + 1 positions.
                &["order: BTreeMap<u64, String>,", "order: BTreeMap::new(),"],
            ),
            (
                "completion.rs",
                include_str!("completion.rs"),
                // At most one row for each of the six legacy paths.
                &[
                    "paths.sort();",
                    "files.sort_by(|a, b| a.path.cmp(&b.path));",
                    "wanted.sort_by(|a, b| a.path.cmp(&b.path));",
                ],
            ),
            (
                "preflight.rs",
                include_str!("preflight.rs"),
                // The operator's flags, then at most six legacy pins.
                &[
                    "pub assume_stopped: BTreeSet<String>,",
                    "assume_stopped: BTreeSet::new(),",
                    "legacy_pins.sort_by(|a, b| a.path.cmp(&b.path));",
                ],
            ),
        ] {
            // Inline test modules are not the importer. rustfmt closes each one
            // with the only kind of line that is a bare brace in the first column.
            let (mut in_tests, mut after_cfg_test) = (false, false);
            let mut found = Vec::new();
            for line in source.lines() {
                if in_tests {
                    in_tests = line != "}";
                    continue;
                }
                in_tests = after_cfg_test && line.contains("mod ") && line.ends_with('{');
                after_cfg_test = line == "#[cfg(test)]";
                let code = line.trim();
                if !code.starts_with("//") && ORDERED.iter().any(|token| code.contains(token)) {
                    found.push(code);
                }
            }
            assert!(!in_tests, "{name}: an inline test module was not closed");
            assert_eq!(found, retained, "{name}");
        }
    }
}
