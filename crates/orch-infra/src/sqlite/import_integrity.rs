//! Read-only completion walks on the caller's selecting transaction. Native
//! readers remain the authority for decode, projections and chunk structure.
use super::{FailureSource, FailureState, agent_team_run, cctg, retry_message, task_sql};
use crate::sqlite::statement_cache::CompiledQuery as _;
use crate::{
    blob::DiskBlobStore,
    data_dir::confined::ConfinedDir,
    import::memory::{Budget, Mechanism, Reservation},
};
use rusqlite::{OptionalExtension, Transaction, params};

/// The actual hydration owner's checked envelope, shared by prediction and
/// the physical walk. An empty referenced object still needs whole-get overlap.
pub fn hydration_working_bytes(extent: u64, has_object: bool) -> Option<u64> {
    extent
        .checked_mul(128)?
        .checked_add(1024 * 1024)?
        .checked_add(if has_object {
            4 * (crate::blob::MAX_BLOB_BYTES + 1)
        } else {
            0
        })
}

// Prediction uses this only for the readers whose actual entry requires a
// live same-ledger lease. Other simultaneous allocations retain their bounds.
fn without_physical_window(bytes: u64, object: bool) -> Option<u64> {
    bytes.checked_sub(if object {
        crate::sqlite::ImportReadWindow::bytes()?
    } else {
        0
    })
}

/// Constant-space census of a serialized value's scalar bytes and structure.
/// A quote or byte outside a string is a structural unit; escape state carries
/// across sink writes and blob chunks. This is deliberately not a JSON parser:
/// strict native decoding remains authoritative. Invalid tokens overcount rather
/// than eliminating the delimiter that precedes each allocated node.
/// No maintained crate supplies this allocation-free serialization sink.
#[derive(Default)]
pub(crate) struct EncodingSize {
    bytes: u64,
    structure: u64,
    texts: u64,
    string: bool,
    escape: bool,
}
impl std::io::Write for EncodingSize {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let overflow = || std::io::Error::other("import size overflow");
        self.bytes = self
            .bytes
            .checked_add(u64::try_from(bytes.len()).map_err(|_| overflow())?)
            .ok_or_else(overflow)?;
        for &byte in bytes {
            if !self.string && byte == b'"' {
                self.texts = self.texts.checked_add(1).ok_or_else(overflow)?;
            }
            if !self.string || (byte == b'"' && !self.escape) {
                self.structure = self.structure.checked_add(1).ok_or_else(overflow)?;
            }
            if self.escape {
                self.escape = false;
            } else if self.string && byte == b'\\' {
                self.escape = true;
            } else if byte == b'"' {
                self.string = !self.string;
            }
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl EncodingSize {
    pub(super) fn bytes(&self) -> u64 {
        self.bytes
    }

    pub(super) fn structure(&self) -> u64 {
        self.structure
    }

    pub(crate) fn inline_flat(&self) -> bool {
        self.bytes
            .checked_mul(2)
            .and_then(|n| n.checked_add(256))
            .is_some_and(|n| n <= crate::blob::INLINE_TEXT_MAX_BYTES as u64)
    }

    pub(crate) fn of(value: &impl serde::Serialize) -> Option<Self> {
        let mut size = Self::default();
        serde_json::to_writer(&mut size, value).ok()?;
        Some(size)
    }
    fn references(&self, n: u64) -> Option<u64> {
        // At most one initial chunk per long text, plus bytes/MAX additional
        // chunks; the root stream adds another bytes/MAX and one final chunk.
        // Counting keys as potential text slots only overcounts. Prompt adds
        // one even when empty. Checked scalar lengths need no per-byte nodes.
        n.checked_div(crate::blob::INLINE_TEXT_MAX_BYTES as u64)?
            .min(self.texts)
            .checked_add(n.checked_mul(2)?.checked_div(crate::blob::MAX_BLOB_BYTES)?)?
            .checked_add(3)
    }
    fn codec(&self, physical: u64, own_window: bool) -> Option<u64> {
        // agent_team_run::{encode,decode} and task_format::codec retain typed
        // input, JSON value, strict/preflight clone, projected/decoded values,
        // serialization/reconstruction buffers and their moving old buffers.
        // Sixteen scalar copies dominate these (<12) overlapping copies.
        // Eight structural representations at 256 bytes/unit dominate Value
        // slots, index tables, BTree slots, locator strings and moving vectors.
        // Physical SQL plan cells repeat keys independently of JSON scalar size.
        let scalar = self.bytes.checked_add(128)?;
        // Whole-get corruption can grow a blob to MAX+1 independently of its
        // registered scalar size. That read overlaps the retained input and
        // at most eight scalar copies, not the later successful decode trees.
        let copies = scalar.checked_mul(16)?.max(
            scalar
                .checked_mul(8)?
                .checked_add(hydration_working_bytes(0, own_window)?)?,
        );
        copies
            .checked_add(self.structure.checked_mul(2048)?)?
            .checked_add(physical)?
            .checked_add(65_536)
    }
}

// NativeSql::rows + detail reconstruction/strict Value + validation clone +
// decoded typed value/projection own at most eight copies of physical extent.
// The extent already includes native cells, declared detail and registered
// scalar objects. Eight 256-byte structural slots cover map/Vec/BTree growth;
// 1024 per SQL row covers its scalar headers and ref/plan row vectors.
fn measured_hydration_bytes(extent: u64, structure: u64, rows: u64, object: bool) -> Option<u64> {
    extent
        .checked_mul(8)?
        .checked_add(structure.checked_mul(2048)?)?
        .checked_add(rows.checked_mul(1024)?)?
        .checked_add(hydration_working_bytes(0, object)?)
}

/// Frozen maxima over authenticated typed values, not source JSON (whose
/// ignored members never become physical rows). No values or source bytes are
/// retained here. The caller retains the codec reservation through worker drain.
#[derive(Clone, Copy, Default)]
pub(crate) struct ImportAdmission {
    pub(crate) objects: bool,
    pub(crate) codec: u64,
    pub(crate) hydration: u64,
    pub(crate) staging: u64,
}
impl ImportAdmission {
    pub(crate) fn observe<T: serde::Serialize>(
        &mut self,
        value: &T,
        memberships: u64,
        identity_bytes: u64,
        prompt: bool,
        budget: &Budget,
    ) -> std::result::Result<(), crate::import::memory::MemoryFailure> {
        let size = EncodingSize::of(value).ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        self.objects |= prompt || !size.inline_flat();
        // Entity's fixed wrapper, and recovery's cancelled status/error, add
        // fewer than 128 bytes. This also covers tuple-vs-Template member names.
        let n = size
            .bytes
            .checked_add(128)
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let codec = if prompt {
            size.codec(0, false)
        } else {
            super::import_working_bytes(n)
        }
        .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        // Canonical typed JSON bounds original text bytes. Agent environment's
        // map-to-pairs representation and the mandatory Run prompt tag make the
        // stored detail <= 2*n+256. Long-text tags otherwise replace >=65537
        // bytes with <256 bytes. Counting native projections, inline detail,
        // declared detail length, membership text and registered object bytes
        // together needs <= 9*n+768. Every physical reference adds a locator
        // (<256 bytes), key, project (<=63), hash and decimal integer cells.
        // Chunking at 64MiB yields <= 3*n/65536+4 reference rows, including the
        // detail stream and a zero-byte prompt. Membership counts are measured
        // from the typed Task/Team, rather than bounded by source byte length.
        let key = identity_bytes.min(crate::blob::INLINE_TEXT_MAX_BYTES as u64);
        let extent = (|| {
            let refs = n
                .checked_div(crate::blob::INLINE_TEXT_MAX_BYTES as u64)?
                .checked_mul(3)?
                .checked_add(4)?;
            n.checked_mul(9)?
                .checked_add(65_536)?
                .checked_add(memberships.checked_mul(key.checked_add(191)?)?)?
                .checked_add(refs.checked_mul(key.checked_add(551)?)?)
        })()
        .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let hydration = if prompt {
            self.observe_measured(&size, n, memberships, key, true, budget)?
        } else {
            hydration_working_bytes(
                extent,
                n.checked_mul(2)
                    .and_then(|n| n.checked_add(256))
                    .is_none_or(|n| n > crate::blob::INLINE_TEXT_MAX_BYTES as u64),
            )
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?
        };
        // The compiled Task plan repeats keys/projects in physical rows. Its
        // byte copies are bounded by extent in addition to the owner's existing
        // per-serialized-byte slots/tree allowance.
        let projection = if prompt {
            n.checked_mul(3).and_then(|n| n.checked_add(65_536))
        } else {
            Some(extent)
        }
        .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let codec = codec
            .checked_add(projection)
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        self.codec = self.codec.max(codec);
        let object = prompt
            || n.checked_mul(2)
                .and_then(|n| n.checked_add(256))
                .is_none_or(|n| n > crate::blob::INLINE_TEXT_MAX_BYTES as u64);
        self.hydration = self.hydration.max(
            without_physical_window(hydration, object)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?,
        );
        Ok(())
    }
    /// A config row: the generic observation for everything the import holds live
    /// (the codec and whether any object exists), and the physical extent of the row
    /// for the completion hydration.
    ///
    /// The generic extent counts every byte nine times, because a Task's or Run's
    /// native projections, inline detail, declared detail length and membership text
    /// all repeat its text. A config row has two texts and no members, so it repeats
    /// each text at most as often as its own physical row does, below. A million
    /// character value therefore costs `128 * ~1 MB` in the walk (the reader's
    /// envelope is `extent * 128`), not `128 * 9 MB`; the multiplier and the codec
    /// reservation are the same as for every other family.
    pub(crate) fn observe_config(
        &mut self,
        row: &orch_core::store::ConfigEntry,
        budget: &Budget,
    ) -> std::result::Result<(), crate::import::memory::MemoryFailure> {
        let overflow = || budget.overflow(Mechanism::Orch);
        let mut generic = Self::default();
        generic.observe(row, 0, row.key.len() as u64, false, budget)?;
        self.objects |= generic.objects;
        self.codec = self.codec.max(generic.codec);
        let size = EncodingSize::of(row).ok_or_else(overflow)?;
        let n = size.bytes.checked_add(128).ok_or_else(overflow)?;
        let extent = config_extent(row).ok_or_else(overflow)?;
        let object = n
            .checked_mul(2)
            .and_then(|n| n.checked_add(256))
            .is_none_or(|n| n > crate::blob::INLINE_TEXT_MAX_BYTES as u64);
        let hydration = hydration_working_bytes(extent, object)
            .and_then(|bytes| without_physical_window(bytes, object))
            .ok_or_else(overflow)?;
        self.hydration = self.hydration.max(hydration);
        Ok(())
    }

    // For Run/Task only: typed JSON bounds scalar text; replacing long strings
    // by tags cannot increase detail by more than 256 per reference. Native
    // projections + root detail + declared root length + scalar objects need
    // at most 4*n (Run's scalar root/projections are smaller). Member SQL rows
    // and locators repeat project/key separately. A tag uses <128 census units.
    fn observe_measured(
        &self,
        size: &EncodingSize,
        n: u64,
        members: u64,
        key: u64,
        prompt: bool,
        budget: &Budget,
    ) -> std::result::Result<u64, crate::import::memory::MemoryFailure> {
        (|| {
            let refs = size.references(n)?;
            let extent = n
                .checked_mul(if prompt { 3 } else { 4 })?
                .checked_add(65_536)?
                .checked_add(members.checked_mul(key.checked_add(191)?)?)?
                .checked_add(refs.checked_mul(key.checked_add(551)?)?)?;
            measured_hydration_bytes(
                extent,
                size.structure.checked_add(refs.checked_mul(128)?)?,
                members.checked_add(refs)?.checked_add(2)?,
                prompt || n > crate::blob::INLINE_TEXT_MAX_BYTES as u64,
            )
        })()
        .ok_or_else(|| budget.overflow(Mechanism::Orch))
    }

    /// The Run encoder replaces every long schema text and every prompt with
    /// a tag before serializing the root. Count those two distinct owners:
    /// reconstructed scalar objects, and the smaller encoded root. In the
    /// physical census the root is counted twice (detail cell/declared bytes,
    /// or declared bytes/root chunks); a scalar object is counted once.
    /// Keep the reader's eight-copy envelope, including read_stored's first
    /// decoded Run while get performs its independent decode and projections.
    pub(crate) fn observe_run(
        &mut self,
        run: &orch_domain::Run,
        budget: &Budget,
    ) -> std::result::Result<(), crate::import::memory::MemoryFailure> {
        let overflow = || budget.overflow(Mechanism::Orch);
        let size = EncodingSize::of(run).ok_or_else(overflow)?;
        let mut root = size.bytes.checked_add(128).ok_or_else(overflow)?;
        let mut objects = 0u64;
        for (text, prompt) in [
            (Some(run.id.as_str()), false),
            (Some(run.task_id.as_str()), false),
            (Some(run.agent_id.as_str()), false),
            (Some(run.started_at.as_str()), false),
            (Some(run.workspace_path.as_str()), false),
            (run.finished_at.as_deref(), false),
            (run.error.as_deref(), false),
            (Some(run.prompt.as_str()), true),
        ] {
            let Some(text) = text else { continue };
            if prompt || text.len() > crate::blob::INLINE_TEXT_MAX_BYTES {
                let encoded = EncodingSize::of(&text).ok_or_else(overflow)?;
                root = root
                    .checked_sub(encoded.bytes)
                    .and_then(|n| n.checked_add(256))
                    .ok_or_else(overflow)?;
                objects = objects
                    .checked_add(text.len() as u64)
                    .ok_or_else(overflow)?;
            }
        }
        let refs = size.references(size.bytes).ok_or_else(overflow)?;
        let key = (run.id.len() as u64).min(crate::blob::INLINE_TEXT_MAX_BYTES as u64);
        // Native Run has five quartets, bounded status/error-kind/hash words,
        // and <=64KiB local JSON. Sixteen inline slots plus 64KiB metadata
        // dominate these cells even when every projected text is inline.
        // Reference cells repeat the stored key, project, locator and hash.
        let extent = objects
            .checked_add(root.checked_mul(2).ok_or_else(overflow)?)
            .and_then(|n| n.checked_add(17 * 65_536))
            .and_then(|n| n.checked_add(refs.checked_mul(key.checked_add(551)?)?))
            .ok_or_else(overflow)?;
        let hydration = measured_hydration_bytes(
            extent,
            size.structure
                .checked_add(refs.checked_mul(128).ok_or_else(overflow)?)
                .ok_or_else(overflow)?,
            refs.checked_add(2).ok_or_else(overflow)?,
            false,
        )
        .ok_or_else(overflow)?;
        // Preserve the existing independent codec bound. Only replace the
        // prediction's duplicated scalar extent; enforcement uses the same
        // measured_hydration_bytes over the selecting transaction's census.
        let mut measured = Self::default();
        measured.observe(run, 0, run.id.len() as u64, true, budget)?;
        self.objects = true;
        self.codec = self.codec.max(measured.codec);
        self.hydration = self.hydration.max(hydration);
        Ok(())
    }

    pub(crate) fn observe_task(
        &mut self,
        task: &orch_domain::Task,
        budget: &Budget,
    ) -> std::result::Result<(), crate::import::memory::MemoryFailure> {
        self.objects = true;
        let codec = task_codec_bytes_with_window(task, false)
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let size = EncodingSize::of(task).ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let members = task_members(task).ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let hydration = self.observe_measured(
            &size,
            size.bytes
                .checked_add(128)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?,
            members,
            task.id.len() as u64,
            false,
            budget,
        )?;
        self.codec = self.codec.max(codec);
        self.staging = self.staging.max(codec);
        let object = size
            .bytes
            .checked_add(128)
            .is_none_or(|n| n > crate::blob::INLINE_TEXT_MAX_BYTES as u64);
        self.hydration = self.hydration.max(
            without_physical_window(hydration, object)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?,
        );
        Ok(())
    }
}

/// The bytes of one stored config row that the completion walk's extent adds up
/// (`verify_with_window`: the `project_config` row, its `entity_details` row, its
/// `entity_blob_refs` rows, the declared detail length, and the registered object
/// sizes), bounded from the typed row. Each text is either inline (at most
/// `INLINE_TEXT_MAX_BYTES`) and then in its native cell and in the detail, or an
/// object of its own size beside a tag below 256 bytes in the detail. The detail is
/// itself inline or an object, and its length is also declared once. An object is
/// one reference row for each `MAX_BLOB_BYTES` chunk, and every reference row repeats
/// the key.
fn config_extent(row: &orch_core::store::ConfigEntry) -> Option<u64> {
    const NATIVE_FIXED: u64 = 384; // ids, counters, hashes and digit counts of the native row
    const DETAIL_FIXED: u64 = 192;
    const REF_FIXED: u64 = 192;
    const TAG: u64 = 256;
    const WRAPPER: u64 = 32; // `{"key":,"value":}` is 17
    let inline = crate::blob::INLINE_TEXT_MAX_BYTES as u64;
    // (native cell, text in the detail, object)
    let slot = |text: &str, hashed_cell: u64| -> Option<(u64, u64, u64)> {
        let raw = text.len() as u64;
        if raw > inline {
            Some((hashed_cell, TAG, raw))
        } else {
            Some((raw, EncodingSize::of(&text)?.bytes, 0))
        }
    };
    // A key beyond the inline limit is stored as its 64-byte hash in the key cell
    // and in every `entity_key`; a long value leaves its cell empty.
    let (key_cell, key_detail, key_object) = slot(&row.key, 64)?;
    let (value_cell, value_detail, value_object) = slot(&row.value, 0)?;
    let detail = key_detail.checked_add(value_detail)?.checked_add(WRAPPER)?;
    let detail_object = if detail > inline { detail } else { 0 };
    let objects = key_object
        .checked_add(value_object)?
        .checked_add(detail_object)?;
    let streams =
        u64::from(key_object > 0) + u64::from(value_object > 0) + u64::from(detail_object > 0);
    let refs = streams.checked_add(objects / crate::blob::MAX_BLOB_BYTES)?;
    NATIVE_FIXED
        .checked_add(key_cell)?
        .checked_add(value_cell)?
        .checked_add(DETAIL_FIXED)?
        .checked_add(key_cell)?
        .checked_add(refs.checked_mul(REF_FIXED.checked_add(key_cell)?)?)?
        // the detail as an inline cell or an object, and as the declared length
        .checked_add(detail.checked_mul(2)?)?
        .checked_add(key_object)?
        .checked_add(value_object)
}

fn task_members(task: &orch_domain::Task) -> Option<u64> {
    u64::try_from(task.labels.len())
        .ok()?
        .checked_add(u64::try_from(task.depends_on.len()).ok()?)?
        .checked_add(u64::try_from(task.scope.as_ref().map_or(0, Vec::len)).ok()?)
}
/// Shared by preflight prediction and actual staged Task retention.
pub(crate) fn task_codec_bytes(task: &orch_domain::Task) -> Option<u64> {
    task_codec_bytes_with_window(task, true)
}
pub(crate) fn task_codec_bytes_with_window(
    task: &orch_domain::Task,
    own_window: bool,
) -> Option<u64> {
    let size = EncodingSize::of(task)?;
    let refs = size.references(size.bytes)?;
    let physical = size
        .bytes
        .checked_mul(4)?
        .checked_add(65_536)?
        .checked_add(task_members(task)?.checked_mul((task.id.len() as u64).checked_add(191)?)?)?
        .checked_add(refs.checked_mul((task.id.len() as u64).checked_add(551)?)?)?;
    size.codec(physical, own_window)
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn damaged<T>() -> Result<T> {
    Err("invalid native import destination".into())
}

// Fields drop in declaration order, including on early return or SQL error.
// A retained value must be destroyed before its reservation is released.
struct Charged<T> {
    value: T,
    _charge: Reservation,
}

// Two fixed-capacity arrays and a 256-entry counter table. Reserve before
// either allocation, including counters and allocator/Vec overhead. Fields
// destroy both arrays before the selected-ledger reservation on every exit.
struct Positions {
    values: Vec<u64>,
    scratch: Vec<u64>,
    _charge: Reservation,
}
impl Positions {
    fn new(count: usize, budget: &Budget) -> Result<Self> {
        let bytes = u64::try_from(count)?
            .checked_mul(32)
            .and_then(|n| n.checked_add(4096))
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let charge = budget.reserve(Mechanism::Orch, bytes)?;
        let mut values = Vec::new();
        let mut scratch = Vec::new();
        values
            .try_reserve_exact(count)
            .map_err(|_| budget.overflow(Mechanism::Orch))?;
        scratch
            .try_reserve_exact(count)
            .map_err(|_| budget.overflow(Mechanism::Orch))?;
        scratch.resize(count, 0);
        Ok(Self {
            values,
            scratch,
            _charge: charge,
        })
    }
    fn push(&mut self, position: i64) -> Result<()> {
        // Count and walk share one read-only transaction; refuse rather than
        // permitting an unreserved growth if that invariant ever changes.
        if self.values.len() == self.scratch.len() {
            return damaged();
        }
        self.values.push(position as u64);
        Ok(())
    }
    fn verify(&mut self) -> Result<()> {
        if self.values.len() != self.scratch.len() {
            return damaged();
        }
        // Unsigned bit order is sufficient for equality; the native walk
        // independently computes the signed maximum for counter floors.
        for shift in (0..64).step_by(8) {
            let mut offsets = [0usize; 256];
            for &value in &self.values {
                offsets[((value >> shift) & 255) as usize] += 1;
            }
            let mut next = 0;
            for offset in &mut offsets {
                let count = *offset;
                *offset = next;
                next += count;
            }
            for &value in &self.values {
                let offset = &mut offsets[((value >> shift) & 255) as usize];
                self.scratch[*offset] = value;
                *offset += 1;
            }
            std::mem::swap(&mut self.values, &mut self.scratch);
        }
        if self.values.windows(2).any(|pair| pair[0] == pair[1]) {
            return damaged();
        }
        Ok(())
    }
}

fn check_event_kind(kind: &str) -> Result<()> {
    // The production parser compares six static names without allocating.
    // Refuse before decode_one can include a stored kind in a diagnostic.
    if kind.parse::<orch_domain::RunEventType>().is_err() {
        return damaged();
    }
    Ok(())
}

// Identifier strings come only from a bounded schema inventory and are quoted.
// The invocation's fixed reservation covers these SQL/metadata strings. SQLite
// cells and query preparation are covered separately by its shared heap charge.
struct Measure {
    sql: String,
}
impl Measure {
    fn new(tx: &Transaction<'_>, table: &str, predicate: &str) -> Result<Self> {
        let mut statement = tx.compiled_prepare(&format!("PRAGMA table_info({table})"))?;
        let mut rows = statement.query([])?;
        let mut sql = String::from("SELECT ");
        let mut count = 0;
        while let Some(row) = rows.next()? {
            let name = row.get_ref(1)?.as_str()?;
            if name.len() > 128 || count == 128 {
                return damaged();
            }
            if count != 0 {
                sql.push(',');
            }
            sql.push_str("coalesce(length(CAST(\"");
            for c in name.chars() {
                if c == '"' {
                    sql.push('"');
                }
                sql.push(c);
            }
            sql.push_str("\" AS BLOB)),0)");
            count += 1;
        }
        if count == 0 {
            return damaged();
        }
        sql.push_str(&format!(
            " FROM {table} WHERE project_id=?1 AND {predicate}"
        ));
        Ok(Self { sql })
    }
    fn bytes(
        &self,
        tx: &Transaction<'_>,
        project: &str,
        key: &str,
        form: i64,
        family: &str,
        budget: &Budget,
    ) -> Result<(u64, u64)> {
        let mut statement = tx.compiled_prepare(&self.sql)?;
        // Numbered placeholders allow the same bound identity in every query.
        statement.raw_bind_parameter(1, project)?;
        if statement.parameter_count() >= 2 {
            statement.raw_bind_parameter(2, key)?;
        }
        if statement.parameter_count() >= 3 {
            statement.raw_bind_parameter(3, form)?;
        }
        if statement.parameter_count() >= 4 {
            statement.raw_bind_parameter(4, family)?;
        }
        let count = statement.column_count();
        let mut rows = statement.raw_query();
        let mut bytes = 0u64;
        let mut count_rows = 0u64;
        while let Some(row) = rows.next()? {
            #[cfg(test)]
            COUNTS.with(|c| {
                let (a, b, d) = c.get();
                c.set((a, b + 1, d));
            });
            count_rows = count_rows
                .checked_add(1)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            bytes = bytes
                .checked_add(8)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            for i in 0..count {
                let size = u64::try_from(row.get::<_, i64>(i)?)?;
                bytes = bytes
                    .checked_add(size)
                    .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            }
        }
        Ok((bytes, count_rows))
    }
}

// This is the actual reader reservation, not an alternate decoder. Reserve its
// whole-get window *before* inspecting root objects, including zero-size prompt
// references. Census root JSON only: punctuation inside an indirect scalar is
// text and must not masquerade as structural multiplicity. Keep escape state
// across root chunks. A shape or extent we cannot prove uses the old envelope.
#[allow(
    clippy::too_many_arguments,
    reason = "one physical row's selecting transaction and measured envelope"
)]
fn reserve_hydration(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    project: &str,
    key: &str,
    form: i64,
    family: &str,
    extent: u64,
    rows: u64,
    object: bool,
    budget: &Budget,
    window: Option<&super::storage::ImportReadLease<'_>>,
) -> Result<Reservation> {
    use std::io::Write;
    let credit = if object {
        window.map(|w| w.credit(budget)).transpose()?.unwrap_or(0)
    } else {
        0
    };
    let base = hydration_working_bytes(0, object)
        .and_then(|n| n.checked_sub(credit))
        .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
    let mut charge = budget.reserve(Mechanism::Orch, base)?;
    let census = (|| -> Result<Option<EncodingSize>> {
        if !matches!(family, "task" | "run") {
            return Ok(None);
        }
        let query = if family == "task" {
            "SELECT format,detail,detail_bytes FROM task_details WHERE project_id=?1 AND task_id=?2"
        } else {
            "SELECT format,detail,detail_bytes FROM entity_details WHERE project_id=?1 AND entity_key=?2 AND key_form=?3 AND family=?4"
        };
        let mut stmt = tx.prepare(query)?;
        stmt.raw_bind_parameter(1, project)?;
        stmt.raw_bind_parameter(2, key)?;
        if family != "task" {
            stmt.raw_bind_parameter(3, form)?;
            stmt.raw_bind_parameter(4, family)?;
        }
        let mut found = stmt.raw_query();
        let Some(row) = found.next()? else {
            return Ok(None);
        };
        if row.get::<_, i64>(0)? != 1 {
            return Ok(None);
        }
        let declared = u64::try_from(row.get::<_, i64>(2)?)?;
        let mut size = EncodingSize::default();
        match row.get_ref(1)? {
            rusqlite::types::ValueRef::Text(bytes)
                if bytes.len() <= crate::blob::INLINE_TEXT_MAX_BYTES =>
            {
                size.write_all(bytes)?
            }
            rusqlite::types::ValueRef::Null => {
                let query = if family == "task" {
                    "SELECT sha256,size FROM task_blob_refs WHERE project_id=?1 AND task_id=?2 AND locator='' ORDER BY ordinal"
                } else {
                    "SELECT sha256,size FROM entity_blob_refs WHERE project_id=?1 AND entity_key=?2 AND key_form=?3 AND family=?4 AND locator='' ORDER BY ordinal"
                };
                let mut stmt = tx.prepare(query)?;
                stmt.raw_bind_parameter(1, project)?;
                stmt.raw_bind_parameter(2, key)?;
                if family != "task" {
                    stmt.raw_bind_parameter(3, form)?;
                    stmt.raw_bind_parameter(4, family)?;
                }
                let mut refs = stmt.raw_query();
                while let Some(row) = refs.next()? {
                    // BlobStore's bounded, hash-checked whole get may allocate
                    // MAX+1 even for a corrupt registered size of zero.
                    let hash = row.get_ref(0)?.as_str()?.parse::<crate::blob::BlobHash>()?;
                    let bytes = disk.get(&hash)?;
                    if bytes.len() as u64 != u64::try_from(row.get::<_, i64>(1)?)? {
                        return Ok(None);
                    }
                    size.write_all(&bytes)?;
                }
            }
            _ => return Ok(None),
        }
        if size.bytes != declared || size.bytes > extent {
            return Ok(None);
        }
        Ok(Some(size))
    })()?;
    let bytes = match census {
        Some(size) => measured_hydration_bytes(extent, size.structure, rows, object),
        None => hydration_working_bytes(extent, object),
    }
    .and_then(|n| n.checked_sub(credit))
    .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
    let extra = budget.reserve(
        Mechanism::Orch,
        bytes
            .checked_sub(base)
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?,
    )?;
    charge
        .absorb(extra)
        .map_err(|_| "hydration ledger mismatch")?;
    Ok(charge)
}

pub fn verify(
    tx: &Transaction<'_>,
    root: &ConfinedDir,
    project: &str,
    budget: &Budget,
) -> Result<()> {
    verify_with_window(tx, root, project, budget, None)
}

pub(crate) fn verify_with_window(
    tx: &Transaction<'_>,
    root: &ConfinedDir,
    project: &str,
    budget: &Budget,
    window: Option<&super::storage::ImportReadLease<'_>>,
) -> Result<()> {
    if let Some(window) = window {
        window.credit(budget)?;
        window.check_objects(tx, project)?;
    }

    #[cfg(test)]
    COUNTS.with(|c| {
        let (a, b, d) = c.get();
        c.set((a + 1, b, d));
    });
    let disk = DiskBlobStore::open_read_only(root)?;
    // Walk every native row; checking only details would miss native rows whose
    // payload disappeared. Reverse edges below catch unowned details/refs.
    for (family, table, key, form) in [
        ("task", "tasks", "id", "0"),
        ("agent", "agents", "id", "id_form"),
        ("team", "teams", "id", "id_form"),
        ("run", "runs", "id", "id_form"),
        ("context", "context_entries", "key", "key_form"),
        ("config", "project_config", "key", "key_form"),
        ("template", "templates", "name", "name_form"),
        ("goal", "goals", "id", "id_form"),
        ("message", "messages", "id", "id_form"),
        ("retry", "retry_queue", "task_id", "0"),
    ] {
        let native = Measure::new(tx, table, &format!("{key}=?2 AND {form}=?3"))?;
        let (detail, refs) = match family {
            "task" => (
                Some(Measure::new(tx, "task_details", "task_id=?2")?),
                Some(Measure::new(tx, "task_blob_refs", "task_id=?2")?),
            ),
            "retry" => (
                None,
                Some(Measure::new(tx, "retry_blob_refs", "task_id=?2")?),
            ),
            _ => (
                Some(Measure::new(
                    tx,
                    "entity_details",
                    "family=?4 AND key_form=?3 AND entity_key=?2",
                )?),
                Some(Measure::new(
                    tx,
                    "entity_blob_refs",
                    "family=?4 AND key_form=?3 AND entity_key=?2",
                )?),
            ),
        };
        let extra: Vec<_> = match family {
            "task" => ["task_dependencies", "task_labels", "task_scopes"]
                .into_iter()
                .map(|t| Measure::new(tx, t, "task_id=?2"))
                .collect::<Result<_>>()?,
            "team" => ["team_members", "team_tasks"]
                .into_iter()
                .map(|t| Measure::new(tx, t, "team_id=?2 AND team_id_form=?3"))
                .collect::<Result<_>>()?,
            _ => Vec::new(),
        };
        // Fixed-width radix passes avoid a new expected-linear hash site.
        // Retry has no position invariant and needs no traversal storage.
        let mut positions = if family == "retry" {
            None
        } else {
            let count: i64 = tx.query_row(
                &format!("SELECT count(*) FROM {table} WHERE project_id=?1"),
                [project],
                |r| r.get(0),
            )?;
            Some(Positions::new(usize::try_from(count)?, budget)?)
        };
        let position = if family == "retry" { "0" } else { "position" };
        let mut max_position = None::<i64>;
        let mut statement = tx.compiled_prepare(&format!(
            "SELECT {key},{form},{position} FROM {table} WHERE project_id=?1"
        ))?;
        let mut rows = statement.query([project])?;
        while let Some(row) = rows.next()? {
            #[cfg(test)]
            COUNTS.with(|c| {
                let (a, b, d) = c.get();
                c.set((a, b, d + 1));
            });
            let stored = row.get_ref(0)?.as_str()?;
            let form = row.get(1)?;
            if family != "retry" {
                let position: i64 = row.get(2)?;
                positions
                    .as_mut()
                    .ok_or("missing position owner")?
                    .push(position)?;
                max_position = Some(max_position.map_or(position, |last| last.max(position)));
            }
            let (mut extent, mut physical_rows) =
                native.bytes(tx, project, stored, form, family, budget)?;
            for measure in detail.iter().chain(refs.iter()).chain(extra.iter()) {
                let (bytes, rows) = measure.bytes(tx, project, stored, form, family, budget)?;
                extent = extent
                    .checked_add(bytes)
                    .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
                physical_rows = physical_rows
                    .checked_add(rows)
                    .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            }
            // Include declared reconstructed bytes before production codecs can
            // allocate. Their scalar metadata and borrowed cells stay in SQLite.
            let (query, is_task) = match family {
                "task" => (
                    Some(
                        "SELECT detail_bytes FROM task_details WHERE project_id=?1 AND task_id=?2",
                    ),
                    true,
                ),
                "retry" => (None, false),
                _ => (
                    Some(
                        "SELECT detail_bytes FROM entity_details WHERE project_id=?1 AND entity_key=?2 AND key_form=?3 AND family=?4",
                    ),
                    false,
                ),
            };
            if let Some(query) = query {
                let declared: i64 = if is_task {
                    tx.compiled_row(query, params![project, stored], |r| r.get(0))?
                } else {
                    tx.compiled_row(query, params![project, stored, form, family], |r| r.get(0))?
                };
                extent = extent
                    .checked_add(u64::try_from(declared)?)
                    .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            }
            let query = match family {
                "task" => {
                    "SELECT count(*),coalesce(sum(size),0) FROM task_blob_refs WHERE project_id=?1 AND task_id=?2"
                }
                "retry" => {
                    "SELECT count(*),coalesce(sum(size),0) FROM retry_blob_refs WHERE project_id=?1 AND task_id=?2"
                }
                _ => {
                    "SELECT count(*),coalesce(sum(size),0) FROM entity_blob_refs WHERE project_id=?1 AND entity_key=?2 AND key_form=?3 AND family=?4"
                }
            };
            let (object_count, objects): (i64, i64) = if matches!(family, "task" | "retry") {
                tx.compiled_row(query, params![project, stored], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?
            } else {
                tx.compiled_row(query, params![project, stored, form, family], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?
            };
            extent = extent
                .checked_add(u64::try_from(objects)?)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            let _charge = reserve_hydration(
                tx,
                &disk,
                project,
                stored,
                form,
                family,
                extent,
                physical_rows,
                object_count > 0,
                budget,
                window,
            )?;
            // Drop the returned value before its charge, even on cancellation.
            let result =
                (|| -> Result<()> {
                    let record =
                        match family {
                            "task" => (task_sql::TaskSql {
                                tx,
                                project,
                                disk: &disk,
                                state: FailureState::new(),
                                source: FailureSource::Artifact,
                            })
                            .import_strict(stored)?,
                            "agent" | "team" | "run" => {
                                let native_family = match family {
                                    "agent" => agent_team_run::Family::Agent,
                                    "team" => agent_team_run::Family::Team,
                                    _ => agent_team_run::Family::Run,
                                };
                                Some(
                                    agent_team_run::NativeSql::new(tx, &disk, project, 0)
                                        .read_stored(native_family, form, stored)?,
                                )
                            }
                            "message" => retry_message::MessageReader::new(tx, project, &disk)
                                .read(form, stored)?,
                            "retry" => {
                                if retry_message::RetryReader::new(tx, project, &disk)
                                    .read_retry(stored)?
                                    .is_none()
                                {
                                    return damaged();
                                }
                                return Ok(());
                            }
                            _ => {
                                let native_family = match family {
                                    "context" => cctg::Family::Context,
                                    "config" => cctg::Family::Config,
                                    "template" => cctg::Family::Template,
                                    _ => cctg::Family::Goal,
                                };
                                cctg::NativeSql::new(tx, &disk, project, None, 0).row(
                                    native_family,
                                    form,
                                    stored,
                                )?
                            }
                        };
                    if record.is_none() {
                        return damaged();
                    }
                    Ok(())
                })();
            if let Err(error) = result {
                observe_memory(budget, error.as_ref());
                drop(error); // Error strings can own an ID: drop under the charge.
                return damaged();
            }
        }
        if let Some(positions) = positions.as_mut() {
            positions.verify()?;
            // Same floor as the native writers: never reconstruct a missing or
            // lagging watermark from current rows, and accept a larger one.
            let counter: Option<i64> = tx
                .compiled_row(
                    "SELECT value FROM counters WHERE project_id=?1 AND name=?2",
                    params![project, format!("position:{family}")],
                    |r| r.get(0),
                )
                .optional()?;
            let last = counter.unwrap_or(0);
            if last < 0 || max_position.is_some_and(|value| value > last) {
                return damaged();
            }
        }
    }
    events(tx, project, &disk, budget, window)?;
    reverse(tx, project)?;
    manifest_formats(tx, project)
}

// Import manifests are retained provenance, not live native foreign keys:
// ordinary creates have none and ordinary deletes retain them. Validate their
// byte-format contract without rejecting valid post-import native changes.
fn manifest_formats(tx: &Transaction<'_>, project: &str) -> Result<()> {
    let mut stmt=tx.compiled_prepare("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity IN ('task','agent','team','run','context','config','template','goal','message')")?;
    let mut rows = stmt.query([project])?;
    while let Some(row) = rows.next()? {
        let hash = row.get_ref(0)?.as_str()?;
        if hash.len() != 64 || hash.parse::<crate::blob::BlobHash>().is_err() {
            return damaged();
        }
    }
    owner_statements(tx, project)
}

// An owner's statement (R119) is judged by what the import itself retained: the
// `state.json` it recovered from and its recovery proof for that run. The Run may
// since have changed or gone. Nothing else says who was named, so a statement
// that is absent altogether cannot be missed.
fn owner_statements(tx: &Transaction<'_>, project: &str) -> Result<()> {
    let unexplained: bool = tx.compiled_row("SELECT EXISTS(SELECT 1 FROM import_manifest s WHERE s.project_id=?1 AND s.entity='assume_stopped' AND (s.imported_at<=0 OR NOT EXISTS(SELECT 1 FROM import_manifest p WHERE p.project_id=s.project_id AND p.entity='state' AND p.entity_id='state.json' AND p.source_sha256=s.source_sha256) OR NOT EXISTS(SELECT 1 FROM import_manifest r WHERE r.project_id=s.project_id AND r.entity='state_run' AND r.entity_id=s.entity_id)))", [project], |r| r.get(0))?;
    if unexplained {
        return damaged();
    }
    Ok(())
}

fn reverse(tx: &Transaction<'_>, project: &str) -> Result<()> {
    for (table, key) in [
        ("task_details", "task_id"),
        ("task_blob_refs", "task_id"),
        ("task_dependencies", "task_id"),
        ("task_labels", "task_id"),
        ("task_scopes", "task_id"),
        ("task_attachments", "task_id"),
    ] {
        let query = format!(
            "SELECT EXISTS(SELECT 1 FROM {table} r WHERE r.project_id=?1 AND NOT EXISTS(SELECT 1 FROM tasks n WHERE n.project_id=r.project_id AND n.id=r.{key}))"
        );
        if tx.query_row(&query, [project], |r| r.get::<_, bool>(0))? {
            return damaged();
        }
    }
    for (family, table, key) in [
        ("agent", "agents", "id"),
        ("team", "teams", "id"),
        ("run", "runs", "id"),
        ("context", "context_entries", "key"),
        ("config", "project_config", "key"),
        ("template", "templates", "name"),
        ("goal", "goals", "id"),
        ("message", "messages", "id"),
    ] {
        for child in ["entity_details", "entity_blob_refs"] {
            let query = format!(
                "SELECT EXISTS(SELECT 1 FROM {child} r WHERE r.project_id=?1 AND r.family=?2 AND NOT EXISTS(SELECT 1 FROM {table} n WHERE n.project_id=r.project_id AND n.{key}_form=r.key_form AND n.{key}=r.entity_key))"
            );
            if tx.query_row(&query, params![project, family], |r| r.get::<_, bool>(0))? {
                return damaged();
            }
        }
    }
    for query in [
        "SELECT EXISTS(SELECT 1 FROM retry_blob_refs r WHERE r.project_id=?1 AND NOT EXISTS(SELECT 1 FROM retry_queue n WHERE n.project_id=r.project_id AND n.task_id=r.task_id))",
        "SELECT EXISTS(SELECT 1 FROM team_members r WHERE r.project_id=?1 AND NOT EXISTS(SELECT 1 FROM teams n WHERE n.project_id=r.project_id AND n.id_form=r.team_id_form AND n.id=r.team_id))",
        "SELECT EXISTS(SELECT 1 FROM team_tasks r WHERE r.project_id=?1 AND NOT EXISTS(SELECT 1 FROM teams n WHERE n.project_id=r.project_id AND n.id_form=r.team_id_form AND n.id=r.team_id))",
    ] {
        if tx.compiled_row(query, [project], |r| r.get::<_, bool>(0))? {
            return damaged();
        }
    }
    Ok(())
}

// Event rows use their production payload and type decoder. Scalar SQL measures
// the potential blob before any Rust decoder/clone or whole-object read.
fn events(
    tx: &Transaction<'_>,
    project: &str,
    disk: &DiskBlobStore,
    budget: &Budget,
    window: Option<&super::storage::ImportReadLease<'_>>,
) -> Result<()> {
    let mut stmt=tx.compiled_prepare("SELECT e.run_id,e.seq,e.at,e.type,e.payload,length(CAST(e.payload AS BLOB)),coalesce(b.size,0),b.sha256 IS NOT NULL FROM run_events e LEFT JOIN blobs b ON b.project_id=e.project_id AND b.sha256=CASE WHEN json_valid(e.payload) THEN json_extract(e.payload,'$[1]') END WHERE e.project_id=?1 ORDER BY e.run_id,e.seq")?;
    let mut rows = stmt.query([project])?;
    while let Some(row) = rows.next()? {
        let kind = row.get_ref(3)?.as_str()?;
        check_event_kind(kind)?;
        let size = u64::try_from(row.get::<_, i64>(5)?)?;
        let object = u64::try_from(row.get::<_, i64>(6)?)?;
        let has_object = row.get::<_, bool>(7)?;
        let bytes = size
            .checked_add(object)
            .and_then(|extent| hydration_working_bytes(extent, has_object))
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let credit = if has_object {
            window.map(|w| w.credit(budget)).transpose()?.unwrap_or(0)
        } else {
            0
        };
        let bytes = bytes
            .checked_sub(credit)
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let _charge = budget.reserve(Mechanism::Orch, bytes)?;
        let decoded = super::events::decode_one(
            tx,
            project,
            Some(disk),
            row.get(1)?,
            kind,
            row.get_ref(4)?.as_str()?,
        );
        let event = match decoded {
            Ok(event) => event,
            Err(error) => {
                observe_memory(budget, &error);
                drop(error);
                return damaged();
            }
        };
        if event.seq == 0 || row.get::<_, i64>(2)? != super::events::event_at(&event.event) {
            return damaged();
        }
    }
    // Merge the two primary-key cursors without a UNION sort or retaining
    // the event inventory. Each row is visited once and each run key is held
    // only until the next run, charged before cloning.
    let mut event_stmt = tx.compiled_prepare(
        "SELECT run_id,seq FROM run_events WHERE project_id=?1 ORDER BY run_id,seq",
    )?;
    let mut gap_stmt=tx.compiled_prepare("SELECT run_id,after_seq,dropped FROM run_event_gaps WHERE project_id=?1 ORDER BY run_id,after_seq")?;
    let mut event_rows = event_stmt.query([project])?;
    let mut gap_rows = gap_stmt.query([project])?;
    let mut event = event_rows.next()?;
    let mut gap = gap_rows.next()?;
    let mut run: Option<Charged<String>> = None;
    let mut last = 0i64;
    while event.is_some() || gap.is_some() {
        let take_event = match (event, gap) {
            (Some(e), Some(g)) => {
                (e.get_ref(0)?.as_str()?, e.get::<_, i64>(1)?)
                    < (
                        g.get_ref(0)?.as_str()?,
                        g.get::<_, i64>(1)?.checked_add(1).ok_or("invalid gap")?,
                    )
            }
            (Some(_), None) => true,
            _ => false,
        };
        let (id, first, end) = if take_event {
            let e = event.ok_or("event absent")?;
            let seq = e.get::<_, i64>(1)?;
            (e.get_ref(0)?.as_str()?, seq, seq)
        } else {
            let g = gap.ok_or("gap absent")?;
            let after = g.get::<_, i64>(1)?;
            let dropped = g.get::<_, i64>(2)?;
            if after < 0 || dropped <= 0 {
                return damaged();
            }
            (
                g.get_ref(0)?.as_str()?,
                after.checked_add(1).ok_or("invalid gap")?,
                after.checked_add(dropped).ok_or("invalid gap")?,
            )
        };
        if run.as_ref().is_none_or(|run| id != run.value) {
            let held = budget.reserve(Mechanism::Orch, id.len() as u64)?;
            // Both keys stay charged during replacement. The old owner drops
            // its String before its charge on every path out of this function.
            run = Some(Charged {
                value: id.to_owned(),
                _charge: held,
            });
            last = 0;
        }
        if last.checked_add(1) != Some(first) || end < first {
            return damaged();
        }
        last = end;
        if take_event {
            event = event_rows.next()?;
        } else {
            gap = gap_rows.next()?;
        }
    }
    drop(run);
    Ok(())
}

pub(crate) fn observe_memory(budget: &Budget, error: &(dyn std::error::Error + 'static)) {
    let mut cause = Some(error);
    while let Some(error) = cause {
        // Transparent wrappers forward the inner error's source, which may
        // skip rusqlite::Error itself. Inspect our typed boundary variants as
        // well as the ordinary source chain; never parse a diagnostic string.
        let sql = if let Some(sql) = error.downcast_ref::<rusqlite::Error>() {
            Some(sql)
        } else if let Some(super::SqliteError::Sql(sql)) =
            error.downcast_ref::<super::SqliteError>()
        {
            Some(sql)
        } else if let Some(agent_team_run::NativeError::Sql(sql)) =
            error.downcast_ref::<agent_team_run::NativeError>()
        {
            Some(sql)
        } else if let Some(cctg::NativeError::Sql(sql)) = error.downcast_ref::<cctg::NativeError>()
        {
            Some(sql)
        } else if let Some(super::events::EventsError::Sql(sql)) =
            error.downcast_ref::<super::events::EventsError>()
        {
            Some(sql)
        } else {
            None
        };
        if sql.is_some_and(|sql| sql.sqlite_error_code() == Some(rusqlite::ErrorCode::OutOfMemory))
        {
            budget.opaque_heap_failure();
        }
        cause = error.source();
    }
}

#[cfg(test)]
thread_local! { static COUNTS:std::cell::Cell<(u64,u64,u64)>=const {std::cell::Cell::new((0,0,0))}; }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::{migrations, task_sql::writes::TaskWrite};
    use orch_core::store::{ConfigEntry, Entity, Principal};
    #[test]
    fn typed_admission_covers_the_real_task_and_config_hydration() {
        for bytes in [0, 65_536, 65_537, 1_048_576] {
            let (_temp, data) = crate::sqlite::test_data();
            let disk = DiskBlobStore::open(data.root()).unwrap();
            let mut conn = connection();
            let tx = conn.transaction().unwrap();
            let principal = Principal::Owner {
                identity: "test".into(),
            };
            let mut task = orch_core::test_support::make_task();
            task.id = "i".repeat(240);
            task.description = "x".repeat(bytes);
            task.labels = (0..256).map(|i| format!("label-{i}")).collect();
            task.scope = Some(vec!["s".repeat(65_537)]);
            let mut admission = ImportAdmission::default();
            let budget = Budget::new(Default::default());
            admission
                .observe(
                    &task,
                    (task.labels.len() + task.scope.as_ref().unwrap().len()) as u64,
                    task.id.len() as u64,
                    false,
                    &budget,
                )
                .unwrap();
            let record = TaskWrite::new(task_sql(&tx, &disk), &principal)
                .create(task)
                .unwrap();
            pin(&tx, "task", record.entity.id());
            let config = ConfigEntry {
                key: "k".repeat(65_537),
                value: "\"\\\0".repeat(bytes / 4),
            };
            admission.observe_config(&config, &budget).unwrap();
            let record = cctg::NativeSql::new(&tx, &disk, "p", Some(&principal), 0)
                .create(Entity::Config(config))
                .unwrap();
            pin(&tx, "config", record.entity.id());
            // The real walk retains positions beside each physical hydration.
            let limit = (admission.hydration
                + crate::sqlite::ImportReadWindow::bytes().unwrap()
                + 4096
                + 2 * 32)
                .to_string()
                .parse()
                .unwrap();
            let selected = Budget::new(limit);
            let before = selected.remaining().unwrap();
            {
                let window = crate::sqlite::ImportReadWindow::new(&selected).unwrap();
                let lease = window.borrow(&selected).unwrap();
                verify_with_window(&tx, data.root(), "p", &selected, Some(&lease)).unwrap();
            }
            assert_eq!(selected.remaining().unwrap(), before);
            assert_eq!(selected.failure(), None);
        }
    }

    /// The least limit under which the real walk of one stored config row succeeds, with
    /// a lease on the read window as the completion has it, to the byte.
    fn least_walk_limit(key: &str, value: &str) -> (u64, ImportAdmission) {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        let principal = Principal::Owner {
            identity: "test".into(),
        };
        let config = ConfigEntry {
            key: key.into(),
            value: value.into(),
        };
        let mut admission = ImportAdmission::default();
        admission
            .observe_config(&config, &Budget::new(Default::default()))
            .unwrap();
        let record = cctg::NativeSql::new(&tx, &disk, "p", Some(&principal), 0)
            .create(Entity::Config(config))
            .unwrap();
        pin(&tx, "config", record.entity.id());
        let walks = |limit: u64| {
            let selected = Budget::new(limit.to_string().parse().unwrap());
            let Ok(window) = crate::sqlite::ImportReadWindow::new(&selected) else {
                return false;
            };
            let Ok(lease) = window.borrow(&selected) else {
                return false;
            };
            verify_with_window(&tx, data.root(), "p", &selected, Some(&lease)).is_ok()
        };
        let (mut refused, mut admitted) = (0, 8 << 30);
        assert!(walks(admitted));
        while admitted - refused > 1 {
            let middle = refused + (admitted - refused) / 2;
            if walks(middle) {
                admitted = middle;
            } else {
                refused = middle;
            }
        }
        (admitted, admission)
    }

    /// The prediction of a config row's completion hydration is the real walk's
    /// reservation plus a constant, not nine times the text beside it: the walk
    /// reserves `128 * extent`, and a stored config row holds each text about once.
    /// Covers inline and object texts, escape-heavy text (six times its length in the
    /// detail) and keys beyond the inline limit.
    #[test]
    fn config_admission_covers_the_physical_row_without_the_nine_fold_extent() {
        let escaped = |n: usize| "\"\\\0".repeat(n / 4);
        let cases: Vec<(String, String)> = vec![
            ("k".into(), "v".into()),
            ("prompt.template".into(), "\"x\"".into()),
            ("k".repeat(65_536), "v".repeat(65_536)),
            ("k".into(), escaped(65_536)),
            ("k".repeat(65_536), escaped(65_536)),
            ("k".repeat(65_537), "v".into()),
            ("k".repeat(65_537), "v".repeat(65_537)),
            ("k".into(), "x".repeat(65_537)),
            (
                "prompt.template".into(),
                format!("\"{}\"", "x".repeat(1_000_000)),
            ),
            ("prompt.template".into(), escaped(1_000_000)),
            ("k".repeat(200_000), "v".repeat(1_000_000)),
        ];
        for (key, value) in cases {
            let (least, admission) = least_walk_limit(&key, &value);
            let window = crate::sqlite::ImportReadWindow::bytes().unwrap();
            // One position array of one row beside the hydration, as the existing walk test
            // allows for.
            let predicted = admission.hydration + window + 4096 + 32;
            assert!(
                least <= predicted,
                "key {} value {}: the walk needs {least}, the prediction holds {predicted}",
                key.len(),
                value.len()
            );
            // Measured 65,280 to 147,072 bytes over the walk in every case. The nine-fold
            // extent was about 770 MB over it for the million-character value, so a
            // quarter of a MiB cannot hide a text counted again.
            let slack = 256 << 10;
            assert!(
                predicted - least <= slack,
                "key {} value {}: the prediction {predicted} is {} over the walk's {least}",
                key.len(),
                value.len(),
                predicted - least
            );
        }
    }

    #[test]
    fn authenticated_long_run_scalars_fit_beside_the_reader_window() {
        let run: orch_domain::Run = serde_json::from_value(serde_json::json!({
            "id": "run_long", "task_id": "task", "agent_id": "agent",
            "attempt": 0, "status": "succeeded", "started_at": "x".repeat(12 * 1024 * 1024),
            "workspace_path": "/never/open", "prompt": ""
        }))
        .unwrap();
        let budget = Budget::new(Default::default());
        let mut admission = ImportAdmission::default();
        admission.observe_run(&run, &budget).unwrap();
        // Caller custody is additional. This is the original default ledger,
        // neither a reduced scalar nor a raised memory limit.
        let _caller = budget.reserve(Mechanism::Orch, 418 * 1024 * 1024).unwrap();
        let window = crate::sqlite::ImportReadWindow::new(&budget).unwrap();
        let _codec = budget.reserve(Mechanism::Orch, admission.codec).unwrap();
        // The reader's envelope excludes the window; a lease charges it beside the
        // reader, so the prediction holds both.
        let held = window.hold().unwrap();
        let reader = budget
            .reserve(Mechanism::Orch, admission.hydration)
            .unwrap();
        drop(reader);
        drop(held);
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        let record = agent_team_run::NativeSql::new(&tx, &disk, "p", 0)
            .create(Entity::Run(Box::new(run)))
            .unwrap();
        pin(&tx, "run", record.entity.id());
        drop(record);
        let lease = window.borrow(&budget).unwrap();
        verify_with_window(&tx, data.root(), "p", &budget, Some(&lease)).unwrap();
        assert!(budget.failure().is_none());
    }

    #[test]
    fn zero_object_native_reader_refuses_overlaps_and_unwinds_on_its_ledger() {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        let run: orch_domain::Run = serde_json::from_value(serde_json::json!({
            "id":"run_empty", "task_id":"task_missing", "agent_id":"agent_missing",
            "attempt":0, "status":"succeeded", "started_at":"opaque",
            "workspace_path":"/never/open", "prompt":""
        }))
        .unwrap();
        agent_team_run::NativeSql::new(&tx, &disk, "p", 0)
            .create(Entity::Run(Box::new(run)))
            .unwrap();
        assert_eq!(tx.query_row("SELECT count(*) FROM entity_blob_refs WHERE family='run' AND locator='/prompt' AND size=0", [], |r| r.get::<_, i64>(0)).unwrap(),1);
        // A real native read with one physical charge fits here; a second
        // independent window would refuse. The lease never replaces scalar,
        // structural, per-row or position reservations. Naming the window charges
        // nothing: only a live lease holds its capacity.
        for unwind in [false, true] {
            let budget = Budget::new("419430400".parse().unwrap());
            let baseline = budget.remaining().unwrap();
            let window = crate::sqlite::ImportReadWindow::new(&budget).unwrap();
            assert_eq!(budget.remaining().unwrap(), baseline);
            let charged = baseline - crate::sqlite::ImportReadWindow::bytes().unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let lease = window.borrow(&budget).unwrap();
                assert_eq!(budget.remaining().unwrap(), charged);
                assert!(
                    window.borrow(&budget).is_err(),
                    "nested borrow must refuse, never deadlock"
                );
                assert!(window.borrow(&Budget::new(Default::default())).is_err());
                verify_with_window(&tx, data.root(), "p", &budget, Some(&lease)).unwrap();
                assert_eq!(budget.remaining().unwrap(), charged);
                if unwind {
                    panic!("synthetic exclusive reader unwind");
                }
            }));
            assert_eq!(result.is_err(), unwind);
            assert_eq!(budget.remaining().unwrap(), baseline);
            // Panic poisoning must not prevent a later reader making progress.
            {
                let lease = window.borrow(&budget).unwrap();
                verify_with_window(&tx, data.root(), "p", &budget, Some(&lease)).unwrap();
                tx.execute("UPDATE runs SET status='failed' WHERE id='run_empty'", [])
                    .unwrap();
                assert!(verify_with_window(&tx, data.root(), "p", &budget, Some(&lease)).is_err());
                tx.execute(
                    "UPDATE runs SET status='succeeded' WHERE id='run_empty'",
                    [],
                )
                .unwrap();
                assert_eq!(budget.remaining().unwrap(), charged);
            }
            assert_eq!(budget.remaining().unwrap(), baseline);
            assert!(budget.failure().is_none());
            drop(window);
            assert_eq!(budget.remaining().unwrap(), baseline);
        }
        // Corruption and an oversized physical object must fail under the same
        // live capacity, return the exclusive permission, and allow later progress.
        let hash = crate::blob::BlobHash::of(b"").to_string();
        let path = data
            .database_path()
            .parent()
            .unwrap()
            .join("blobs/sha256")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(&hash);
        for oversized in [false, true] {
            let budget = Budget::new(Default::default());
            let window = crate::sqlite::ImportReadWindow::new(&budget).unwrap();
            let baseline = budget.remaining().unwrap();
            {
                let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
                if oversized {
                    file.set_len(crate::blob::MAX_BLOB_BYTES + 1).unwrap();
                } else {
                    std::fs::write(&path, b"corrupt").unwrap();
                }
            }
            {
                let lease = window.borrow(&budget).unwrap();
                assert!(verify_with_window(&tx, data.root(), "p", &budget, Some(&lease)).is_err());
            }
            assert_eq!(budget.remaining().unwrap(), baseline);
            std::fs::write(&path, b"").unwrap();
            let lease = window.borrow(&budget).unwrap();
            verify_with_window(&tx, data.root(), "p", &budget, Some(&lease)).unwrap();
            assert_eq!(
                budget.remaining().unwrap(),
                baseline - crate::sqlite::ImportReadWindow::bytes().unwrap()
            );
            drop(lease);
            assert_eq!(budget.remaining().unwrap(), baseline);
        }
        let selected = Budget::new("419430400".parse().unwrap());
        let baseline = selected.remaining().unwrap();
        {
            let _competing = selected
                .reserve(Mechanism::Orch, 256 * 1024 * 1024)
                .unwrap();
            assert!(verify(&tx, data.root(), "p", &selected).is_err());
            assert!(selected.failure().is_some());
        }
        assert_eq!(selected.remaining().unwrap(), baseline);
        for unwind in [false, true] {
            let budget = Budget::new(Default::default());
            let baseline = budget.remaining().unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _competing = budget.reserve(Mechanism::Orch, 17).unwrap();
                // Actual production owner, same selecting transaction and actual
                // referenced zero-byte object, followed by the native reader.
                let held = reserve_hydration(
                    &tx,
                    &disk,
                    "p",
                    "run_empty",
                    0,
                    "run",
                    65536,
                    3,
                    true,
                    &budget,
                    None,
                )
                .unwrap();
                let record = agent_team_run::NativeSql::new(&tx, &disk, "p", 0)
                    .read_stored(agent_team_run::Family::Run, 0, "run_empty")
                    .unwrap();
                assert!(held.bytes() >= hydration_working_bytes(0, true).unwrap());
                assert!(held.belongs_to(&budget));
                assert_eq!(budget.remaining().unwrap(), baseline - 17 - held.bytes());
                assert!(matches!(record.entity, Entity::Run(ref run) if run.prompt.is_empty()));
                if unwind {
                    panic!("synthetic native reader unwind");
                }
                drop(record);
                drop(held);
                assert_eq!(budget.remaining().unwrap(), baseline - 17);
            }));
            assert_eq!(result.is_err(), unwind);
            assert_eq!(budget.remaining().unwrap(), baseline);
        }
    }

    #[test]
    fn census_tracks_escaped_scalars_across_every_chunk_boundary() {
        use std::io::Write;
        let text =
            serde_json::to_vec(&serde_json::json!({"x": "\\\"[]{}:,", "y": [0, true, null]}))
                .unwrap();
        let mut whole = EncodingSize::default();
        whole.write_all(&text).unwrap();
        for split in 0..=text.len() {
            let mut parts = EncodingSize::default();
            parts.write_all(&text[..split]).unwrap();
            parts.write_all(&text[split..]).unwrap();
            assert_eq!(
                (
                    parts.bytes,
                    parts.structure,
                    parts.texts,
                    parts.string,
                    parts.escape
                ),
                (
                    whole.bytes,
                    whole.structure,
                    whole.texts,
                    whole.string,
                    whole.escape
                )
            );
        }
        let scalar = EncodingSize::of(&"x".repeat(1024 * 1024)).unwrap();
        assert_eq!(scalar.structure, 2);
        let dense = EncodingSize::of(&vec![""; 1024]).unwrap();
        assert!(dense.structure > 3000);
        assert!(measured_hydration_bytes(u64::MAX, 0, 0, false).is_none());
        assert!(measured_hydration_bytes(0, u64::MAX, 0, false).is_none());
        assert!(measured_hydration_bytes(0, 0, u64::MAX, false).is_none());
    }

    #[test]
    fn hydration_prediction_keeps_the_object_overlap_and_checked_overflow() {
        assert_eq!(hydration_working_bytes(0, false), Some(1024 * 1024));
        assert_eq!(
            hydration_working_bytes(0, true),
            Some(1024 * 1024 + 4 * (crate::blob::MAX_BLOB_BYTES + 1))
        );
        assert_eq!(hydration_working_bytes(u64::MAX, false), None);
        let before_fixed_overflow = u64::MAX / 128;
        assert_eq!(hydration_working_bytes(before_fixed_overflow, false), None);
        assert_eq!(
            hydration_working_bytes((u64::MAX - 1024 * 1024) / 128, true),
            None
        );
    }

    #[test]
    fn borrowed_event_kinds_accept_finite_names_and_refuse_unknown() {
        for kind in [
            "agent_output",
            "file_changed",
            "command_run",
            "tool_call",
            "error",
            "done",
        ] {
            check_event_kind(kind).unwrap();
        }
        let error = check_event_kind("unknown").unwrap_err();
        assert_eq!(error.to_string(), "invalid native import destination");
    }

    #[test]
    fn charged_run_owner_keeps_reservation_through_value_drop() {
        struct Value<'a> {
            budget: &'a Budget,
            expected: u64,
            dropped: &'a std::cell::Cell<bool>,
        }
        impl Drop for Value<'_> {
            fn drop(&mut self) {
                assert_eq!(self.budget.remaining().unwrap(), self.expected);
                self.dropped.set(true);
            }
        }
        for refuse in [false, true] {
            let budget = Budget::new(Default::default());
            let before = budget.remaining().unwrap();
            let dropped = std::cell::Cell::new(false);
            let result: Result<()> = (|| {
                let _owner = Charged {
                    _charge: budget.reserve(Mechanism::Orch, 7)?,
                    value: Value {
                        budget: &budget,
                        expected: before - 7,
                        dropped: &dropped,
                    },
                };
                if refuse {
                    return damaged();
                }
                Ok(())
            })();
            assert_eq!(result.is_err(), refuse);
            assert!(dropped.get());
            assert_eq!(budget.remaining().unwrap(), before);
        }
    }

    #[test]
    fn position_radix_traversal_checks_all_bytes_and_releases_storage() {
        let budget = Budget::new(Default::default());
        let before = budget.remaining().unwrap();
        for values in [vec![], vec![3, -1, 0, 256, 65_536, i64::MIN, i64::MAX]] {
            let mut positions = Positions::new(values.len(), &budget).unwrap();
            for value in values {
                positions.push(value).unwrap();
            }
            positions.verify().unwrap();
            drop(positions);
            assert_eq!(budget.remaining().unwrap(), before);
        }
        // A separated duplicate in each byte lane requires that radix pass;
        // a comparison of only low bytes cannot satisfy these cases.
        for shift in (0..64).step_by(8) {
            let value = (1u64 << shift) as i64;
            let mut positions = Positions::new(3, &budget).unwrap();
            for value in [value, 0, value] {
                positions.push(value).unwrap();
            }
            assert!(positions.verify().is_err());
            drop(positions);
            assert_eq!(budget.remaining().unwrap(), before);
        }
        let mut positions = Positions::new(0, &budget).unwrap();
        assert!(positions.push(1).is_err());
        drop(positions);
        assert_eq!(budget.remaining().unwrap(), before);
    }

    fn connection() -> rusqlite::Connection {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            migrations::INITIAL_SCHEMA,
            migrations::ATTENTION_FACTS,
            migrations::TASK_FORMAT,
            migrations::AGENT_TEAM_RUN,
            migrations::CONTEXT_CONFIG_TEMPLATE_GOAL,
            migrations::MESSAGE_FORMAT,
            migrations::RETRY_OCCURRENCES,
        ] {
            c.execute_batch(sql).unwrap();
        }
        c
    }
    fn pin(tx: &Transaction<'_>, family: &str, id: &str) {
        tx.execute("INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) VALUES('p',?1,?2,?3,0)",params![family,id,"a".repeat(64)]).unwrap();
    }
    fn task_sql<'a, 'c>(
        tx: &'a Transaction<'c>,
        disk: &'a DiskBlobStore,
    ) -> task_sql::TaskSql<'a, 'c> {
        task_sql::TaskSql {
            tx,
            project: "p",
            disk,
            state: FailureState::new(),
            source: FailureSource::Artifact,
        }
    }
    #[test]
    fn native_completion_work_and_cold_visits_scale_linearly() {
        for count in [64u64, 128, 256] {
            let (_temp, data) = crate::sqlite::test_data();
            let disk = DiskBlobStore::open(data.root()).unwrap();
            let mut conn = connection();
            let tx = conn.transaction().unwrap();
            let principal = Principal::Owner {
                identity: "test".into(),
            };
            let mut writer = TaskWrite::new(task_sql(&tx, &disk), &principal);
            for i in 0..count {
                let mut task = orch_core::test_support::make_task();
                task.id = format!("task-{i:06}");
                task.description = "synthetic".into();
                task.labels = vec!["alpha".into(), "beta".into()];
                task.depends_on = vec!["missing-is-valid".into()];
                let record = writer.create(task).unwrap();
                pin(&tx, "task", record.entity.id());
            }
            let budget = Budget::new(Default::default());
            let before = budget.remaining().unwrap();
            COUNTS.with(|c| c.set((0, 0, 0)));
            verify(&tx, data.root(), "p", &budget).unwrap();
            let measured = COUNTS.with(|c| c.get());
            assert_eq!(measured, (1, 5 * count, count));
            assert_eq!(
                budget.remaining().unwrap(),
                before,
                "every successful row releases its owners"
            );
            tx.execute("UPDATE tasks SET title='damage' WHERE id='task-000000'", [])
                .unwrap();
            assert!(verify(&tx, data.root(), "p", &budget).is_err());
            assert_eq!(
                budget.remaining().unwrap(),
                before,
                "refusal releases decoded owners"
            );
        }
    }
    #[test]
    fn native_creation_and_deletion_do_not_turn_provenance_into_live_references() {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        let principal = Principal::Owner {
            identity: "test".into(),
        };
        let task = orch_core::test_support::make_task();
        let id = task.id.clone();
        let mut writer = TaskWrite::new(task_sql(&tx, &disk), &principal);
        writer.create(task).unwrap();
        let budget = Budget::new(Default::default());
        let before = budget.remaining().unwrap();
        // Ordinary post-import creates carry no import provenance.
        let created = verify(&tx, data.root(), "p", &budget).is_ok();
        pin(&tx, "task", &id);
        writer.delete(&id, orch_core::store::Revision::ONE).unwrap();
        assert_eq!(
            tx.compiled_row("SELECT count(*) FROM import_manifest", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        let deleted = verify(&tx, data.root(), "p", &budget).is_ok();
        assert_eq!([created, deleted], [true, true]);
        assert_eq!(budget.remaining().unwrap(), before);
    }
    #[test]
    fn sqlite_heap_refusals_survive_transparent_native_error_wrappers() {
        const CHILD: &str = "ORCH_TEST_NATIVE_SQLITE_MEMORY_CHILD";
        const TEST: &str = "sqlite::import_integrity::tests::sqlite_heap_refusals_survive_transparent_native_error_wrappers";
        let Some(marker) = std::env::var_os(CHILD).map(std::path::PathBuf::from) else {
            let temp = tempfile::tempdir().unwrap();
            let marker = temp.path().join("passed");
            let child = crate::process::gate::with_spawn_gate(|| {
                std::process::Command::new(std::env::current_exe().unwrap())
                    .env_clear()
                    .env(CHILD, &marker)
                    .env("HOME", temp.path())
                    .env("TMPDIR", temp.path())
                    .args(["--exact", TEST, "--nocapture"])
                    .stdout(std::process::Stdio::piped())
                    .stderr(std::process::Stdio::piped())
                    .spawn()
            })
            .unwrap();
            let output = child.wait_with_output().unwrap();
            assert!(output.status.success(), "{output:?}");
            assert_eq!(std::fs::read(&marker).unwrap(), b"passed");
            return;
        };
        // The cap only lowers and affects the entire process. Keep this actual
        // safe-built-in NOMEM probe in a fresh child, never the parent suite.
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "hard_heap_limit", 1_048_576i64)
            .unwrap();
        let oom = || {
            let error = conn
                .compiled_row("SELECT hex(zeroblob(10000000))", [], |r| {
                    r.get::<_, String>(0)
                })
                .unwrap_err();
            assert_eq!(
                error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::OutOfMemory)
            );
            error
        };
        let errors: Vec<Box<dyn std::error::Error>> = vec![
            Box::new(oom()),
            Box::new(crate::sqlite::SqliteError::Sql(oom())),
            Box::new(agent_team_run::NativeError::Sql(oom())),
            Box::new(cctg::NativeError::Sql(oom())),
            Box::new(crate::sqlite::events::EventsError::Sql(oom())),
        ];
        for (index, error) in errors.into_iter().enumerate() {
            let budget = Budget::new(Default::default());
            observe_memory(&budget, error.as_ref());
            let failure = budget
                .failure()
                .unwrap_or_else(|| panic!("lost SQLite NOMEM through wrapper {index}"));
            assert_eq!(failure.mechanism, Mechanism::SqliteHeap);
            assert_eq!(failure.observed, None);
        }
        // Last: this lowers the cap to its floor for the rest of the child.
        crate::import::completion::classification_tests::sqlite_nomem_is_a_memory_failure_at_both_sites();
        std::fs::write(marker, b"passed").unwrap();
    }
    #[test]
    fn duplicate_native_positions_are_refused_with_quick_check_ok() {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        let principal = Principal::Owner {
            identity: "test".into(),
        };
        let mut writer = TaskWrite::new(task_sql(&tx, &disk), &principal);
        for id in ["first", "second"] {
            let mut task = orch_core::test_support::make_task();
            task.id = id.into();
            let record = writer.create(task).unwrap();
            pin(&tx, "task", record.entity.id());
        }
        tx.execute("UPDATE tasks SET position=1", []).unwrap();
        assert_eq!(
            tx.compiled_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        let budget = Budget::new(Default::default());
        let before = budget.remaining().unwrap();
        assert!(verify(&tx, data.root(), "p", &budget).is_err());
        assert_eq!(budget.remaining().unwrap(), before);
    }
    #[test]
    fn strict_decode_rejects_a_hash_correct_payload_with_invalid_native_types() {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        let principal = Principal::Owner {
            identity: "test".into(),
        };
        let record = TaskWrite::new(task_sql(&tx, &disk), &principal)
            .create(orch_core::test_support::make_task())
            .unwrap();
        pin(&tx, "task", record.entity.id());
        let text: String = tx
            .compiled_row("SELECT detail FROM task_details", [], |r| r.get(0))
            .unwrap();
        let mut value: serde_json::Value = serde_json::from_str(&text).unwrap();
        value["priority"] = serde_json::json!("invalid");
        let changed = serde_json::to_string(&value).unwrap();
        let hash = crate::blob::BlobHash::of(changed.as_bytes()).to_string();
        tx.execute(
            "UPDATE task_details SET detail=?1,detail_bytes=?2,detail_sha256=?3",
            params![changed, changed.len() as i64, hash],
        )
        .unwrap();
        assert_eq!(
            tx.compiled_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        let budget = Budget::new(Default::default());
        let before = budget.remaining().unwrap();
        assert!(verify(&tx, data.root(), "p", &budget).is_err());
        assert_eq!(budget.remaining().unwrap(), before);
    }
    #[test]
    fn form_one_keys_and_chunk_manifests_use_native_readers_and_release_the_ledger() {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = connection();
        let tx = conn.transaction().unwrap();
        let principal = Principal::Owner {
            identity: "test".into(),
        };
        let mut writer = cctg::NativeSql::new(&tx, &disk, "p", Some(&principal), 0);
        let record = writer
            .create(Entity::Config(ConfigEntry {
                key: "k".repeat(65_537),
                value: "v".repeat(65_537),
            }))
            .unwrap();
        pin(&tx, "config", record.entity.id());
        let budget = Budget::new(Default::default());
        let before = budget.remaining().unwrap();
        verify(&tx, data.root(), "p", &budget).unwrap();
        assert_eq!(budget.remaining().unwrap(), before);
        tx.execute(
            "UPDATE entity_blob_refs SET ordinal=ordinal+1 WHERE locator='/value'",
            [],
        )
        .unwrap();
        assert!(verify(&tx, data.root(), "p", &budget).is_err());
        assert_eq!(budget.remaining().unwrap(), before);
    }
}
