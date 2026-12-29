//! Read the unindexed names of a bounded set of blob hashes. A new reference
//! in events, prompts or attachments registers its blob in the same writer
//! unit. Callers still have to recheck registrations and indexed references
//! in the transaction that acts on this observation.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use rusqlite::{OptionalExtension, Transaction, params};

use super::{BlobHash, Result, SqliteError};
use crate::sqlite::retry_message::RetryReader;

pub(in crate::sqlite) const WINDOW: usize = 4096;
const LATE_ALLOWANCE: u64 = 1_048_576;

/// Fixed round end and exclusive last committed registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::sqlite) struct Round {
    pub(in crate::sqlite) through: i64,
    pub(in crate::sqlite) after: i64,
}

#[derive(Clone, Copy)]
pub(in crate::sqlite) struct Candidate {
    pub(in crate::sqlite) id: i64,
    pub(in crate::sqlite) hash: BlobHash,
}

/// The writer records registration changes to exact rowids in the window.
/// Bits survive rollback conservatively. The page's own changes are muted.
pub(in crate::sqlite) struct Note {
    ids: Arc<Vec<Candidate>>,
    bits: [AtomicU64; WINDOW / 64],
    muted: AtomicBool,
}

impl Note {
    pub(in crate::sqlite) fn new(ids: Arc<Vec<Candidate>>) -> Self {
        Self {
            ids,
            bits: std::array::from_fn(|_| AtomicU64::new(0)),
            muted: AtomicBool::new(false),
        }
    }

    pub(in crate::sqlite) fn observe(&self, id: i64) {
        if !self.muted.load(Ordering::Relaxed)
            && let Ok(index) = self.ids.binary_search_by_key(&id, |candidate| candidate.id)
        {
            self.bits[index / 64].fetch_or(1 << (index % 64), Ordering::Relaxed);
        }
    }

    pub(in crate::sqlite) fn noted(&self, index: usize) -> bool {
        self.bits[index / 64].load(Ordering::Relaxed) & (1 << (index % 64)) != 0
    }

    pub(in crate::sqlite) fn mute(&self) -> Muted<'_> {
        self.muted.store(true, Ordering::Relaxed);
        Muted(self)
    }
}

pub(in crate::sqlite) struct Muted<'a>(&'a Note);

impl Drop for Muted<'_> {
    fn drop(&mut self) {
        self.0.muted.store(false, Ordering::Relaxed);
    }
}

pub(in crate::sqlite) enum Pick {
    Ceiling,
    Deferred,
    End,
    Window {
        through: i64,
        candidates: Vec<Candidate>,
    },
}

/// Pick registrations in rowid order. The table-wide guard and the pick
/// share the pinned snapshot. A continuing round uses its original high
/// water even after normal registrations raise the current maximum.
pub(in crate::sqlite) fn pick(
    tx: &Transaction<'_>,
    project: &str,
    round: Option<Round>,
    limit: usize,
) -> Result<Pick> {
    let mut candidates = Vec::new();
    if candidates.try_reserve_exact(WINDOW).is_err() {
        return Ok(Pick::Deferred);
    }
    let maximum: Option<i64> =
        tx.query_row("SELECT max(rowid) FROM blobs", [], |row| row.get(0))?;
    if saturated("blobs", maximum) {
        return Ok(Pick::Ceiling);
    }
    let Some(through) = round.map(|round| round.through).or(maximum) else {
        return Ok(Pick::End);
    };
    let from = match round {
        None => i64::MIN,
        Some(round) if round.after < through => round.after + 1,
        Some(_) => return Ok(Pick::End),
    };
    let mut statement = tx.prepare_cached(
        "SELECT rowid, CASE WHEN octet_length(sha256)=64 THEN sha256 END
         FROM blobs NOT INDEXED
         WHERE project_id=?1 AND rowid>=?2 AND rowid<=?3
         ORDER BY rowid LIMIT ?4",
    )?;
    let mut rows = statement.query(params![project, from, through, limit.min(WINDOW) as i64])?;
    while let Some(row) = rows.next()? {
        let hash = row
            .get::<_, String>(1)?
            .parse()
            .map_err(|_| SqliteError::Unrepresentable("invalid blob registration hash".into()))?;
        candidates.push(Candidate {
            id: row.get(0)?,
            hash,
        });
    }
    if candidates.is_empty() {
        Ok(Pick::End)
    } else {
        Ok(Pick::Window {
            through,
            candidates,
        })
    }
}

pub(in crate::sqlite) fn blobs_ceiling(tx: &Transaction<'_>) -> Result<bool> {
    let maximum = tx.query_row("SELECT max(rowid) FROM blobs", [], |row| row.get(0))?;
    Ok(saturated("blobs", maximum))
}

/// At the ceiling SQLite can allocate a new row below the previous maximum.
fn saturated(table: &'static str, maximum: Option<i64>) -> bool {
    if maximum == Some(i64::MAX) {
        tracing::warn!(
            table,
            "blob naming deferred because the SQLite rowid ceiling is occupied"
        );
        return true;
    }
    false
}

#[derive(Clone, Copy)]
pub(in crate::sqlite) struct Ends {
    pub(in crate::sqlite) version: i64,
    runs: Option<i64>,
    attachments: Option<i64>,
    retries: Option<i64>,
}

impl Ends {
    pub(in crate::sqlite) fn sample(tx: &rusqlite::Connection) -> Result<Option<Self>> {
        let ends = tx.query_row(
            "SELECT (SELECT data_version FROM pragma_data_version),
                    (SELECT max(rowid) FROM runs),
                    (SELECT max(rowid) FROM task_attachments),
                    (SELECT max(rowid) FROM retry_queue)",
            [],
            |row| {
                Ok(Self {
                    version: row.get(0)?,
                    runs: row.get(1)?,
                    attachments: row.get(2)?,
                    retries: row.get(3)?,
                })
            },
        )?;
        if saturated("runs", ends.runs)
            || saturated("task_attachments", ends.attachments)
            || saturated("retry_queue", ends.retries)
        {
            return Ok(None);
        }
        Ok(Some(ends))
    }

    pub(in crate::sqlite) fn still_valid(&self, tx: &Transaction<'_>) -> Result<bool> {
        Ok(
            tx.pragma_query_value(None, "data_version", |row| row.get::<_, i64>(0))?
                == self.version,
        )
    }
}

#[derive(Default)]
struct Events {
    run: Option<Run>,
}

struct Run {
    project: String,
    id: String,
    through: i64,
    after: Option<i64>,
    late: bool,
}

impl Events {
    fn next_run(&self, tx: &Transaction<'_>, end: Option<i64>) -> Result<Option<Run>> {
        let read =
            |row: &rusqlite::Row<'_>| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?));
        let key = match &self.run {
            Some(run) => tx
                .prepare_cached(
                    "SELECT project_id,run_id FROM run_events
                     WHERE (project_id,run_id)>(?1,?2)
                     ORDER BY project_id,run_id LIMIT 1",
                )?
                .query_row(params![run.project, run.id], read)
                .optional()?,
            None => tx
                .prepare_cached(
                    "SELECT project_id,run_id FROM run_events ORDER BY project_id,run_id LIMIT 1",
                )?
                .query_row([], read)
                .optional()?,
        };
        let Some((project, id)) = key else {
            return Ok(None);
        };
        let (through, late) = tx
            .prepare_cached(
                "SELECT (SELECT max(seq) FROM run_events WHERE project_id=?1 AND run_id=?2),
                        EXISTS (SELECT 1 FROM runs WHERE project_id=?1 AND id_form=0
                                AND id=?2 AND (?3 IS NULL OR rowid>?3))",
            )?
            .query_row(params![project, id, end], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?;
        Ok(Some(Run {
            project,
            id,
            through,
            after: None,
            late,
        }))
    }
}

enum Position {
    Events(Events),
    Prompts(Option<i64>),
    Attachments(Option<i64>),
    Retries(Option<i64>),
    Complete,
}

/// The observation and its consumer share a single copy of the candidates.
pub(in crate::sqlite) enum Candidates {
    Rows(Arc<Vec<Candidate>>),
    Adoption {
        hashes: Arc<Vec<BlobHash>>,
        start: usize,
    },
}

impl Candidates {
    fn len(&self) -> usize {
        match self {
            Self::Rows(rows) => rows.len(),
            Self::Adoption { hashes, start } => hashes.len() - start,
        }
    }

    fn hash(&self, index: usize) -> &BlobHash {
        match self {
            Self::Rows(rows) => &rows[index].hash,
            Self::Adoption { hashes, start } => &hashes[start + index],
        }
    }
}

pub(in crate::sqlite) struct Prepared {
    candidates: Candidates,
    by_hash: Vec<u16>,
}

impl Prepared {
    pub(in crate::sqlite) fn new(candidates: Candidates) -> Option<Self> {
        Self::reserve(candidates, WINDOW)
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn refuse_allocation(candidates: Candidates) -> Option<Self> {
        Self::reserve(candidates, usize::MAX)
    }

    fn reserve(candidates: Candidates, capacity: usize) -> Option<Self> {
        if candidates.len() > WINDOW {
            return None;
        }
        let mut by_hash = Vec::new();
        by_hash.try_reserve_exact(capacity).ok()?;
        // Preserve the insertion order of equal keys and avoid the sort's
        // additional, infallible scratch allocation.
        for index in 0..candidates.len() as u16 {
            let hash = candidates.hash(index as usize).as_bytes();
            let pos = by_hash.partition_point(|&i| candidates.hash(i as usize).as_bytes() <= hash);
            by_hash.insert(pos, index);
        }
        Some(Self {
            candidates,
            by_hash,
        })
    }

    pub(in crate::sqlite) fn start(self, starts_at: Ends) -> Check {
        Check {
            starts_at,
            candidates: self.candidates,
            by_hash: self.by_hash,
            seen: [0; WINDOW / 64],
            act: [0; WINDOW / 64],
            selected: 0,
            position: Position::Events(Events::default()),
            old: 0,
            late: 0,
            warned: false,
            late_allowance: LATE_ALLOWANCE,
            #[cfg(test)]
            expire_after: None,
        }
    }
}

pub(in crate::sqlite) struct Check {
    starts_at: Ends,
    candidates: Candidates,
    by_hash: Vec<u16>,
    seen: [u64; WINDOW / 64],
    act: [u64; WINDOW / 64],
    selected: usize,
    position: Position,
    old: u64,
    late: u64,
    warned: bool,
    late_allowance: u64,
    #[cfg(test)]
    expire_after: Option<u64>,
}

impl Check {
    #[cfg(test)]
    pub(in crate::sqlite) fn new(starts_at: Ends, candidates: Arc<Vec<Candidate>>) -> Option<Self> {
        Self::allocate(starts_at, Candidates::Rows(candidates))
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn allocate(starts_at: Ends, candidates: Candidates) -> Option<Self> {
        Some(Prepared::new(candidates)?.start(starts_at))
    }

    /// Only a completed observation may answer a naming decision.
    pub(in crate::sqlite) fn named(&self, hash: &BlobHash) -> Option<bool> {
        if !matches!(self.position, Position::Complete) {
            return None;
        }
        hash_index(&self.candidates, &self.by_hash, hash)
            .map(|i| (self.seen[i / 64] & (1 << (i % 64))) != 0)
    }

    #[cfg(test)]
    pub(in crate::sqlite) fn event_steps_for_test(&self) -> (u64, u64) {
        (self.old, self.late)
    }

    pub(in crate::sqlite) fn still_valid(&self, tx: &Transaction<'_>) -> Result<bool> {
        self.starts_at.still_valid(tx)
    }

    /// Recognize where a page might change a mark. A subsequent writer
    /// always judges the current row under its own reservation.
    pub(in crate::sqlite) fn select_actions(
        &mut self,
        tx: &Transaction<'_>,
        project: &str,
        cutoff: i64,
    ) -> Result<()> {
        let mut mark = tx.prepare_cached(
            "SELECT unreferenced_since FROM blobs WHERE project_id=?1 AND sha256=?2 AND rowid=?3",
        )?;
        let Candidates::Rows(candidates) = &self.candidates else {
            return Err(SqliteError::Unrepresentable(
                "missing retirement row IDs".into(),
            ));
        };
        while let Some(candidate) = candidates.get(self.selected) {
            let hash = candidate.hash.to_string();
            let mark: Option<Option<i64>> = mark
                .query_row(params![project, hash, candidate.id], |row| row.get(0))
                .optional()?;
            if let Some(mark) = mark {
                let seen = self.named(&candidate.hash).ok_or_else(|| {
                    SqliteError::Unrepresentable("incomplete blob naming observation".into())
                })?;
                let indexed = indexed(tx, std::slice::from_ref(&hash), cutoff)?;
                let act = if seen || indexed[0].named {
                    mark.is_some()
                } else {
                    mark.is_none_or(|since| since < 0 || (since <= cutoff && indexed[0].all_aged))
                };
                if act {
                    self.act[self.selected / 64] |= 1 << (self.selected % 64);
                }
            }
            self.selected += 1;
        }
        Ok(())
    }

    pub(in crate::sqlite) fn acts(&self, index: usize) -> bool {
        self.act[index / 64] & (1 << (index % 64)) != 0
    }

    /// Continue from the last validated key. An interrupted SQL statement
    /// never advances past the row it failed to read or validate. The owner
    /// renews only on R127 retirement and discards the check on other errors.
    pub(in crate::sqlite) fn read(&mut self, tx: &Transaction<'_>) -> Result<()> {
        loop {
            match &mut self.position {
                Position::Events(events) => {
                    if let Some(run) = &mut events.run {
                        let mut statement = tx.prepare_cached(
                            "SELECT seq,
                                    CASE WHEN substr(ltrim(payload,char(9,10,13,32)),1,1)='['
                                         THEN CASE WHEN NOT json_valid(payload) THEN ''
                                                   WHEN json_array_length(payload)=2
                                                    AND json_extract(payload,'$[0]') IS 'orch.event.blob.v1'
                                                    AND json_type(payload,'$[1]')='text'
                                                    AND octet_length(json_extract(payload,'$[1]'))=64
                                                   THEN json_extract(payload,'$[1]') ELSE '' END END
                             FROM run_events
                             WHERE project_id=?1 AND run_id=?2 AND seq>=?3 AND seq<=?4
                             ORDER BY seq",
                        )?;
                        let from = run.after.and_then(|last| last.checked_add(1));
                        if run.after.is_none() || from.is_some() {
                            let mut rows = statement.query(params![
                                run.project,
                                run.id,
                                from.unwrap_or(i64::MIN),
                                run.through
                            ])?;
                            while let Some(row) = rows.next()? {
                                let seq = row.get(0)?;
                                if let Some(reference) = row.get::<_, Option<String>>(1)? {
                                    let hash = reference.parse().map_err(|_| {
                                        SqliteError::EventCorrupt(
                                            "invalid event blob reference".into(),
                                        )
                                    })?;
                                    see(&self.candidates, &self.by_hash, &mut self.seen, &hash);
                                }
                                run.after = Some(seq);
                                counted(
                                    run.late,
                                    &mut self.old,
                                    &mut self.late,
                                    self.late_allowance,
                                    &mut self.warned,
                                );
                                #[cfg(test)]
                                expire_at(self.old, self.late, &mut self.expire_after)?;
                            }
                        }
                    }
                    let Some(run) = events.next_run(tx, self.starts_at.runs)? else {
                        self.position = Position::Prompts(None);
                        continue;
                    };
                    counted(
                        run.late,
                        &mut self.old,
                        &mut self.late,
                        self.late_allowance,
                        &mut self.warned,
                    );
                    events.run = Some(run);
                    #[cfg(test)]
                    expire_at(self.old, self.late, &mut self.expire_after)?;
                }
                Position::Prompts(after) => {
                    if let Some(through) = self.starts_at.runs {
                        let mut statement = tx.prepare_cached(
                            "SELECT rowid,prompt_sha256 FROM runs
                             WHERE rowid>=?1 AND rowid<=?2 ORDER BY rowid",
                        )?;
                        read_hashes(
                            &mut statement,
                            after,
                            through,
                            (&self.candidates, &self.by_hash),
                            &mut self.seen,
                        )?;
                    }
                    self.position = Position::Attachments(None);
                }
                Position::Attachments(after) => {
                    if let Some(through) = self.starts_at.attachments {
                        let mut statement = tx.prepare_cached(
                            "SELECT rowid,sha256 FROM task_attachments
                             WHERE rowid>=?1 AND rowid<=?2 ORDER BY rowid",
                        )?;
                        read_hashes(
                            &mut statement,
                            after,
                            through,
                            (&self.candidates, &self.by_hash),
                            &mut self.seen,
                        )?;
                    }
                    self.position = Position::Retries(None);
                }
                Position::Retries(after) => {
                    if let Some(through) = self.starts_at.retries {
                        let mut statement = tx.prepare_cached(
                            "SELECT rowid FROM retry_queue
                             WHERE rowid>=?1 AND rowid<=?2 ORDER BY rowid",
                        )?;
                        let from = after.and_then(|last| last.checked_add(1));
                        if after.is_none() || from.is_some() {
                            let mut rows =
                                statement.query(params![from.unwrap_or(i64::MIN), through])?;
                            while let Some(row) = rows.next()? {
                                let id = row.get(0)?;
                                RetryReader::check_copy_row(tx, id)?;
                                *after = Some(id);
                            }
                        }
                    }
                    self.position = Position::Complete;
                }
                Position::Complete => return Ok(()),
            }
        }
    }
}

fn read_hashes(
    statement: &mut rusqlite::Statement<'_>,
    after: &mut Option<i64>,
    through: i64,
    (candidates, by_hash): (&Candidates, &[u16]),
    seen: &mut [u64],
) -> Result<()> {
    let from = after.and_then(|last| last.checked_add(1));
    if after.is_some() && from.is_none() {
        return Ok(());
    }
    let mut rows = statement.query(params![from.unwrap_or(i64::MIN), through])?;
    while let Some(row) = rows.next()? {
        let id = row.get(0)?;
        if let Some(hash) = row.get::<_, Option<String>>(1)? {
            let hash = hash
                .parse()
                .map_err(|_| SqliteError::EventCorrupt("invalid blob naming hash".into()))?;
            see(candidates, by_hash, seen, &hash);
        }
        *after = Some(id);
    }
    Ok(())
}

fn hash_index(candidates: &Candidates, by_hash: &[u16], hash: &BlobHash) -> Option<usize> {
    by_hash
        .binary_search_by_key(hash.as_bytes(), |&i| {
            *candidates.hash(i as usize).as_bytes()
        })
        .ok()
}

fn see(candidates: &Candidates, by_hash: &[u16], seen: &mut [u64], hash: &BlobHash) {
    if let Some(i) = hash_index(candidates, by_hash, hash) {
        seen[i / 64] |= 1 << (i % 64);
    }
}

fn counted(is_late: bool, old: &mut u64, late: &mut u64, allowance: u64, warned: &mut bool) {
    if is_late {
        *late = late.saturating_add(1);
    } else {
        *old = old.saturating_add(1);
    }
    if !*warned && *late > old.saturating_add(allowance) {
        *warned = true;
        tracing::warn!(
            old = *old,
            late = *late,
            "new runs are delaying completion of the blob naming walk"
        );
    }
}

#[cfg(test)]
fn expire_at(old: u64, late: u64, after: &mut Option<u64>) -> Result<()> {
    if after.is_some_and(|limit| old.saturating_add(late) >= limit) {
        *after = None;
        return Err(SqliteError::SnapshotExpired);
    }
    Ok(())
}

pub(in crate::sqlite) struct Indexed {
    pub(in crate::sqlite) registered: bool,
    pub(in crate::sqlite) named: bool,
    pub(in crate::sqlite) all_aged: bool,
}

pub(in crate::sqlite) fn indexed(
    tx: &Transaction<'_>,
    hashes: &[String],
    cutoff: i64,
) -> Result<Vec<Indexed>> {
    let mut states: Vec<_> = hashes
        .iter()
        .map(|_| Indexed {
            registered: false,
            named: false,
            all_aged: true,
        })
        .collect();
    if hashes.is_empty() {
        return Ok(states);
    }
    // Include project keys in the naming tables even if a damaged database
    // has no corresponding projects-table row. All four seeks use the
    // leading project column, as do the hash probes.
    let mut first_project = tx.prepare_cached(
        "SELECT min(next) FROM (
             SELECT (SELECT min(project_id) FROM blobs) AS next
             UNION ALL SELECT (SELECT min(project_id) FROM task_blob_refs)
             UNION ALL SELECT (SELECT min(project_id) FROM entity_blob_refs)
             UNION ALL SELECT (SELECT min(project_id) FROM retry_blob_refs)
         )",
    )?;
    let mut next_project = tx.prepare_cached(
        "SELECT min(next) FROM (
             SELECT (SELECT min(project_id) FROM blobs WHERE project_id>?1) AS next
             UNION ALL SELECT (SELECT min(project_id) FROM task_blob_refs WHERE project_id>?1)
             UNION ALL SELECT (SELECT min(project_id) FROM entity_blob_refs WHERE project_id>?1)
             UNION ALL SELECT (SELECT min(project_id) FROM retry_blob_refs WHERE project_id>?1)
         )",
    )?;
    let mut lookup = tx.prepare_cached(
        "SELECT b.rowid IS NOT NULL,
                EXISTS(SELECT 1 FROM task_blob_refs WHERE project_id=?1 AND sha256=?2)
                OR EXISTS(SELECT 1 FROM entity_blob_refs WHERE project_id=?1 AND sha256=?2)
                OR EXISTS(SELECT 1 FROM retry_blob_refs WHERE project_id=?1 AND sha256=?2),
                b.rowid IS NULL OR coalesce(b.unreferenced_since BETWEEN 0 AND ?3, false)
           FROM (SELECT 1) LEFT JOIN blobs AS b ON b.project_id=?1 AND b.sha256=?2",
    )?;
    let mut after = None::<String>;
    loop {
        let project: Option<String> = match after.as_ref() {
            Some(after) => next_project.query_row([after], |row| row.get(0))?,
            None => first_project.query_row([], |row| row.get(0))?,
        };
        let Some(project) = project else {
            return Ok(states);
        };
        for (hash, state) in hashes.iter().zip(&mut states) {
            let (registered, named, aged): (bool, bool, bool) = lookup
                .query_row(params![project, hash, cutoff], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?;
            state.registered |= registered;
            state.named |= named;
            state.all_aged &= aged;
        }
        after = Some(project);
    }
}

#[cfg(test)]
mod tests;
