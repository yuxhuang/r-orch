//! Read-only completion walks on the caller's selecting transaction. Native
//! readers remain the authority for decode, projections and chunk structure.
use super::{FailureSource, FailureState, agent_team_run, cctg, retry_message, task_sql};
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

/// Frozen maxima over authenticated typed values, not source JSON (whose
/// ignored members never become physical rows). No values or source bytes are
/// retained here. The caller retains the codec reservation through worker drain.
#[derive(Clone, Copy, Default)]
pub(crate) struct ImportAdmission {
    pub(crate) codec: u64,
    pub(crate) hydration: u64,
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
        struct Count(u64);
        impl std::io::Write for Count {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 = self
                    .0
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(|| std::io::Error::other("import size overflow"))?;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut count = Count(0);
        serde_json::to_writer(&mut count, value).map_err(|_| budget.overflow(Mechanism::Orch))?;
        // Entity's fixed wrapper, and recovery's cancelled status/error, add
        // fewer than 128 bytes. This also covers tuple-vs-Template member names.
        let n = count
            .0
            .checked_add(128)
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        let codec =
            super::import_working_bytes(n).ok_or_else(|| budget.overflow(Mechanism::Orch))?;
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
        let hydration = hydration_working_bytes(
            extent,
            prompt
                || n.checked_mul(2)
                    .and_then(|n| n.checked_add(256))
                    .is_none_or(|n| n > crate::blob::INLINE_TEXT_MAX_BYTES as u64),
        )
        .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        // The compiled Task plan repeats keys/projects in physical rows. Its
        // byte copies are bounded by extent in addition to the owner's existing
        // per-serialized-byte slots/tree allowance.
        let codec = codec
            .checked_add(extent)
            .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
        self.codec = self.codec.max(codec);
        self.hydration = self.hydration.max(hydration);
        Ok(())
    }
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
        let mut statement = tx.prepare(&format!("PRAGMA table_info({table})"))?;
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
    ) -> Result<u64> {
        let mut statement = tx.prepare(&self.sql)?;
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
        while let Some(row) = rows.next()? {
            #[cfg(test)]
            COUNTS.with(|c| {
                let (a, b, d) = c.get();
                c.set((a, b + 1, d));
            });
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
        Ok(bytes)
    }
}

pub fn verify(
    tx: &Transaction<'_>,
    root: &ConfinedDir,
    project: &str,
    budget: &Budget,
) -> Result<()> {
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
        let mut statement = tx.prepare(&format!(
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
            let mut extent = native.bytes(tx, project, stored, form, family, budget)?;
            for measure in detail.iter().chain(refs.iter()).chain(extra.iter()) {
                extent = extent
                    .checked_add(measure.bytes(tx, project, stored, form, family, budget)?)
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
                    tx.query_row(query, params![project, stored], |r| r.get(0))?
                } else {
                    tx.query_row(query, params![project, stored, form, family], |r| r.get(0))?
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
                tx.query_row(query, params![project, stored], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?
            } else {
                tx.query_row(query, params![project, stored, form, family], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?
            };
            extent = extent
                .checked_add(u64::try_from(objects)?)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            // The same 128-byte envelope per encoded byte used by the staged
            // importer covers overlapping JSON trees, SQL values, memberships,
            // traversal nodes, projections and the final typed value. A corrupt
            // physical object can exceed its registration: whole-get reads at
            // most MAX_BLOB_BYTES+1, including a moving Vec reallocation.
            // A zero-byte Run prompt is still a referenced object, not absence.
            let bytes = hydration_working_bytes(extent, object_count > 0)
                .ok_or_else(|| budget.overflow(Mechanism::Orch))?;
            let _charge = budget.reserve(Mechanism::Orch, bytes)?;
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
                .query_row(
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
    events(tx, project, &disk, budget)?;
    reverse(tx, project)?;
    manifest_formats(tx, project)
}

// Import manifests are retained provenance, not live native foreign keys:
// ordinary creates have none and ordinary deletes retain them. Validate their
// byte-format contract without rejecting valid post-import native changes.
fn manifest_formats(tx: &Transaction<'_>, project: &str) -> Result<()> {
    let mut stmt=tx.prepare("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity IN ('task','agent','team','run','context','config','template','goal','message')")?;
    let mut rows = stmt.query([project])?;
    while let Some(row) = rows.next()? {
        let hash = row.get_ref(0)?.as_str()?;
        if hash.len() != 64 || hash.parse::<crate::blob::BlobHash>().is_err() {
            return damaged();
        }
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
        if tx.query_row(query, [project], |r| r.get::<_, bool>(0))? {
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
) -> Result<()> {
    let mut stmt=tx.prepare("SELECT e.run_id,e.seq,e.at,e.type,e.payload,length(CAST(e.payload AS BLOB)),coalesce(b.size,0),b.sha256 IS NOT NULL FROM run_events e LEFT JOIN blobs b ON b.project_id=e.project_id AND b.sha256=CASE WHEN json_valid(e.payload) THEN json_extract(e.payload,'$[1]') END WHERE e.project_id=?1 ORDER BY e.run_id,e.seq")?;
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
    let mut event_stmt =
        tx.prepare("SELECT run_id,seq FROM run_events WHERE project_id=?1 ORDER BY run_id,seq")?;
    let mut gap_stmt=tx.prepare("SELECT run_id,after_seq,dropped FROM run_event_gaps WHERE project_id=?1 ORDER BY run_id,after_seq")?;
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

fn observe_memory(budget: &Budget, error: &(dyn std::error::Error + 'static)) {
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
            admission
                .observe(&config, 0, config.key.len() as u64, false, &budget)
                .unwrap();
            let record = cctg::NativeSql::new(&tx, &disk, "p", Some(&principal), 0)
                .create(Entity::Config(config))
                .unwrap();
            pin(&tx, "config", record.entity.id());
            // The real walk retains positions beside each physical hydration.
            let limit = (admission.hydration + 4096 + 2 * 32)
                .to_string()
                .parse()
                .unwrap();
            let selected = Budget::new(limit);
            let before = selected.remaining().unwrap();
            verify(&tx, data.root(), "p", &selected).unwrap();
            assert_eq!(selected.remaining().unwrap(), before);
            assert_eq!(selected.failure(), None);
        }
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
            tx.query_row("SELECT count(*) FROM import_manifest", [], |r| r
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
                .query_row("SELECT hex(zeroblob(10000000))", [], |r| {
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
            tx.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))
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
            .query_row("SELECT detail FROM task_details", [], |r| r.get(0))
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
            tx.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))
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
