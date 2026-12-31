//! One row per task in `retry_queue`, replaced whole, read by deadline and then
//! task id as bytes. Rows are project-local: another project's row is absent.

use orch_core::store::Caller;
use orch_core::store::attention::DiagnosticClass;
use orch_core::store::retries::{Retry, RetryCursor, RetryPage, check_limit};
use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::text::{self, Objects, Stored};
use super::{corrupt, reference_error, text_error};
use crate::blob::{BlobReferences, DiskBlobStore};
use crate::sqlite::{Result, SqliteError};

mod verify;

#[cfg(test)]
thread_local! {
    pub(in crate::sqlite) static COPY_READ_FAULT: std::cell::Cell<Option<(bool, i32)>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn copy_read_fault(chunk: bool) -> rusqlite::Result<()> {
    if let Some((at_chunk, code)) = COPY_READ_FAULT.get()
        && at_chunk == chunk
    {
        COPY_READ_FAULT.set(None);
        return Err(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(code),
            None,
        ));
    }
    Ok(())
}
#[allow(
    unused_imports,
    reason = "internal retry verification awaits the db verify consumer"
)]
pub(in crate::sqlite) use verify::{RetryFinding, RetryVerifyStop, TaskName};

const CHUNKS: &str = "SELECT r.ordinal,
    CASE WHEN octet_length(r.sha256)>64 THEN '' ELSE r.sha256 END,
    r.size,b.size,CASE WHEN octet_length(b.storage_location)>4 THEN '' ELSE b.storage_location END
    FROM retry_blob_refs r LEFT JOIN blobs b ON b.project_id=r.project_id AND b.sha256=r.sha256
    WHERE r.project_id=?1 AND r.task_id=?2 ORDER BY r.ordinal LIMIT ?3";

/// `admit` is asked for each row the cursor yields, before any of it is read,
/// so that a malformed or surplus row costs what a healthy one does. Its error
/// ends the walk. The end of the cursor is not a row.
fn next_chunk(
    rows: &mut rusqlite::Rows<'_>,
    ordinal: &mut u64,
    bytes: u64,
    split: u64,
    deferred: &mut Option<&'static str>,
    admit: &mut impl FnMut() -> Result<()>,
) -> Result<Option<text::Chunk>> {
    let count = bytes.div_ceil(split);
    let Some(row) = rows.next()? else {
        if *ordinal != count {
            return Err(corrupt("chunk count"));
        }
        return match deferred.take() {
            Some(detail) => Err(corrupt(detail)),
            None => Ok(None),
        };
    };
    admit()?;
    if row.get::<_, i64>(0)? != *ordinal as i64 {
        return Err(corrupt("chunk order"));
    }
    // Count precedes size arithmetic, including the extra lookahead occurrence.
    if *ordinal >= count {
        return Err(corrupt("chunk count"));
    }
    let size = row.get::<_, i64>(2)?;
    let hash: String = row.get(1)?;
    // Keep the first size/hash/registration refusal until cardinality is known.
    // A changed header count must report count, even when it also changes the
    // expected tail size. Native cursor errors still escape immediately.
    let registered_size = row.get::<_, Option<i64>>(3)?;
    let location = row.get::<_, Option<String>>(4)?;
    let detail = if u64::try_from(size).ok() != Some((bytes - *ordinal * split).min(split)) {
        Some("chunk size")
    } else if hash.parse::<crate::blob::BlobHash>().is_err() {
        Some("chunk hash syntax")
    } else if registered_size != Some(size) || location.as_deref() != Some("disk") {
        Some("blob registration")
    } else {
        None
    };
    if deferred.is_none() {
        *deferred = detail;
    }
    *ordinal += 1;
    Ok(Some(text::Chunk {
        sha256: hash,
        size: size as u64,
    }))
}

/// The most stored bytes a point read gives the inline decoder. The largest
/// inline document the writer makes is 393,235 bytes (65,536 NUL bytes, six
/// each once escaped, and the wrapper).
const INLINE_PROOF_BYTES: i64 = 393_280;

/// The version a document names, whatever else it holds.
#[derive(serde::Deserialize)]
struct Version {
    v: u64,
}

/// A document naming a version this binary does not read may have any shape, so
/// failing to decode it demonstrates no defect.
fn names_an_unread_version(document: &str) -> bool {
    document.trim_start().starts_with('{')
        && serde_json::from_str::<Version>(document).is_ok_and(|found| !matches!(found.v, 1 | 2))
}

/// What the stored document alone proves. No object is opened.
fn unproved(stored: Option<Vec<u8>>, length: Option<i64>) -> Option<DiagnosticClass> {
    let Some(bytes) = stored else {
        // No value at all is a defect. A long one was not fetched.
        return Some(match length {
            Some(_) => DiagnosticClass::UnverifiedBudget,
            None => DiagnosticClass::Damaged,
        });
    };
    let Ok(document) = std::str::from_utf8(&bytes) else {
        return Some(DiagnosticClass::Damaged);
    };
    match text::parse(document) {
        Ok(Stored::Inline(_)) => None,
        Ok(Stored::Blob(_)) => Some(DiagnosticClass::UnverifiedExternal),
        Err(text::TextError::Corrupt("format version")) => {
            Some(DiagnosticClass::UnverifiedRepresentation)
        }
        Err(_) if names_an_unread_version(document) => {
            Some(DiagnosticClass::UnverifiedRepresentation)
        }
        Err(_) => Some(DiagnosticClass::Damaged),
    }
}

const COLUMNS: &str = "task_id,attempt,due_at,length(CAST(error AS BLOB)),
    CASE WHEN length(CAST(error AS BLOB)) <= ?2 THEN error END";

/// What a row names in the blob store: one entry for each ordered occurrence of
/// an object, repeats included, for the sweep, verification, export and backup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::sqlite) struct NamedObject {
    pub task: String,
    pub ordinal: u64,
    pub sha256: String,
    pub size: u64,
}

struct Raw {
    task: String,
    attempt: i64,
    due_at: i64,
    length: Option<i64>,
    stored: Option<String>,
}

fn raw(row: &rusqlite::Row<'_>) -> rusqlite::Result<Raw> {
    Ok(Raw {
        task: row.get(0)?,
        attempt: row.get(1)?,
        due_at: row.get(2)?,
        length: row.get(3)?,
        stored: row.get(4)?,
    })
}

/// When one task's retry comes due: what a scheduler tick needs of a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryDeadline {
    pub task: String,
    /// UTC milliseconds, matching `Clock::now_ms()`; not before the epoch.
    pub due_at: i64,
}

/// One page of the deadlines of a project's retries, earliest first, ties by
/// task id as bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryDeadlinePage {
    pub rows: Vec<RetryDeadline>,
    /// The key of the last row, only when another row follows it.
    pub next: Option<RetryCursor>,
}

pub(super) const FIRST_DEADLINES: &str =
    "SELECT task_id,attempt,due_at FROM retry_queue INDEXED BY retries_due
    WHERE project_id=?1 ORDER BY due_at,task_id LIMIT ?2";
pub(super) const NEXT_DEADLINES: &str =
    "SELECT task_id,attempt,due_at FROM retry_queue INDEXED BY retries_due
    WHERE project_id=?1 AND due_at >= ?3 AND (due_at > ?3 OR task_id > ?4)
    ORDER BY due_at,task_id LIMIT ?2";

/// The deadlines from just after `after`. The diagnostic is not selected, so no
/// value, chunk row or object is read, and it needs no blob store to do it. The
/// rows returned are checked; the one row looked ahead at only says that
/// another page exists.
pub(in crate::sqlite) fn read_deadlines(
    conn: &Connection,
    project: &str,
    after: Option<&RetryCursor>,
    limit: usize,
) -> Result<RetryDeadlinePage> {
    check_limit(limit)?;
    if let Some(cursor) = after {
        cursor.validate()?;
    }
    // One more row than the page tells whether a row follows it.
    let fetch = limit as i64 + 1;
    let mut statement;
    let mut found = match after {
        None => {
            statement = conn.prepare_cached(FIRST_DEADLINES)?;
            statement.query(params![project, fetch])?
        }
        Some(cursor) => {
            statement = conn.prepare_cached(NEXT_DEADLINES)?;
            statement.query(params![project, fetch, cursor.due_at, cursor.task])?
        }
    };
    let mut rows: Vec<RetryDeadline> = Vec::new();
    let mut more = false;
    while let Some(row) = found.next()? {
        if rows.len() == limit {
            more = true;
            break;
        }
        let task: String = row.get(0)?;
        if task.is_empty() {
            return Err(corrupt("retry task"));
        }
        if u32::try_from(row.get::<_, i64>(1)?).map_or(true, |attempt| attempt == 0) {
            return Err(corrupt("retry attempt"));
        }
        let due_at: i64 = row.get(2)?;
        if due_at < 0 {
            return Err(corrupt("retry deadline"));
        }
        rows.push(RetryDeadline { task, due_at });
    }
    let next = rows.last().filter(|_| more).map(|row| RetryCursor {
        task: row.task.clone(),
        due_at: row.due_at,
    });
    Ok(RetryDeadlinePage { rows, next })
}

// The due and page reads walk `retries_due` in deadline order, so a read costs
// the rows it returns and the ties of one deadline, not the whole table: the
// planner would otherwise pick the primary key and sort every row of the project.
/// Reads on any connection or transaction the caller selected: a pooled read
/// snapshot or the writer's own transaction.
pub(in crate::sqlite) struct RetryReader<'a> {
    conn: &'a Connection,
    project: &'a str,
    objects: &'a dyn Objects,
    split: u64,
}

impl<'a> RetryReader<'a> {
    pub(in crate::sqlite) fn new(
        conn: &'a Connection,
        project: &'a str,
        blobs: &'a DiskBlobStore,
    ) -> Self {
        Self::with_objects(conn, project, blobs)
    }

    pub(super) fn with_objects(
        conn: &'a Connection,
        project: &'a str,
        objects: &'a dyn Objects,
    ) -> Self {
        Self {
            conn,
            project,
            objects,
            split: crate::blob::MAX_BLOB_BYTES,
        }
    }

    #[cfg(test)]
    pub(super) fn with_split(mut self, split: u64) -> Self {
        assert!((1..=crate::blob::MAX_BLOB_BYTES).contains(&split));
        self.split = split;
        self
    }

    pub(in crate::sqlite) fn read_retry(&self, task: &str) -> Result<Option<Retry>> {
        let found = self
            .conn
            .query_row(
                &format!("SELECT {COLUMNS} FROM retry_queue WHERE project_id=?1 AND task_id=?3"),
                params![self.project, text::MAX_STORED_BYTES as i64, task],
                raw,
            )
            .optional()?;
        Ok(self.hydrate(found.into_iter().collect())?.pop())
    }

    /// One row's deadline and what is proved about its diagnostic. The value is
    /// fetched only within [`INLINE_PROOF_BYTES`]; no object is opened and no
    /// chunk row is read.
    pub(in crate::sqlite) fn retry_point(
        &self,
        task: &str,
    ) -> Result<Option<(i64, Option<DiagnosticClass>)>> {
        let found = self
            .conn
            .query_row(
                "SELECT attempt,due_at,octet_length(error),
                    CASE WHEN octet_length(error) <= ?2 THEN CAST(error AS BLOB) END
                 FROM retry_queue WHERE project_id=?1 AND task_id=?3",
                params![self.project, INLINE_PROOF_BYTES, task],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                        row.get::<_, Option<Vec<u8>>>(3)?,
                    ))
                },
            )
            .optional()?;
        let Some((attempt, due_at, length, stored)) = found else {
            return Ok(None);
        };
        if u32::try_from(attempt).map_or(true, |attempt| attempt == 0) {
            return Err(corrupt("retry attempt"));
        }
        if due_at < 0 {
            return Err(corrupt("retry deadline"));
        }
        Ok(Some((due_at, unproved(stored, length))))
    }

    /// Rows with `due_at <= now_ms`, earliest first, ties by task id.
    pub(in crate::sqlite) fn read_due_retries(
        &self,
        now_ms: i64,
        limit: usize,
    ) -> Result<Vec<Retry>> {
        check_limit(limit)?;
        let rows = self.select(
            &format!(
                "SELECT {COLUMNS} FROM retry_queue INDEXED BY retries_due
                 WHERE project_id=?1 AND due_at <= ?3
                 ORDER BY due_at,task_id LIMIT ?4"
            ),
            params![
                self.project,
                text::MAX_STORED_BYTES as i64,
                now_ms,
                limit as i64
            ],
        )?;
        self.hydrate(rows)
    }

    /// Every row from just after `after`, in the order of the due read. Only the
    /// rows returned are resolved, so a damaged row beyond the page does not
    /// fail it.
    pub(in crate::sqlite) fn read_retries(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryPage> {
        let (rows, more) = self.selected_retries(after, limit)?;
        let rows = self.hydrate(rows)?;
        let next = rows.last().filter(|_| more).map(RetryCursor::after);
        Ok(RetryPage { rows, next })
    }

    fn selected_retries(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<(Vec<Raw>, bool)> {
        check_limit(limit)?;
        if let Some(cursor) = after {
            cursor.validate()?;
        }
        // One more row than the page tells whether a row follows it.
        let fetch = limit as i64 + 1;
        let (rows, more) = match after {
            None => self.select_stream_page(
                &format!(
                    "SELECT {COLUMNS} FROM retry_queue INDEXED BY retries_due WHERE project_id=?1
                     ORDER BY due_at,task_id LIMIT ?3"
                ),
                params![self.project, text::MAX_STORED_BYTES as i64, fetch],
                limit,
            )?,
            Some(cursor) => self.select_stream_page(
                &format!(
                    "SELECT {COLUMNS} FROM retry_queue INDEXED BY retries_due
                     WHERE project_id=?1 AND due_at >= ?3 AND (due_at > ?3 OR task_id > ?4)
                     ORDER BY due_at,task_id LIMIT ?5"
                ),
                params![
                    self.project,
                    text::MAX_STORED_BYTES as i64,
                    cursor.due_at,
                    cursor.task,
                    fetch
                ],
                limit,
            )?,
        };
        Ok((rows, more))
    }

    /// Select and validate only the returned rows, with checked logical-byte
    /// accounting before any object is opened. The enclosing snapshot must
    /// remain alive through streaming. Retained as a test oracle for the
    /// original selection leaf; the admitted production path is below.
    #[cfg(test)]
    pub(in crate::sqlite) fn preflight_stream_retries(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryStreamPage> {
        let (rows, more) = self.selected_retries(after, limit)?;
        let mut prepared = Vec::new();
        prepared
            .try_reserve_exact(rows.len())
            .map_err(|_| stream_resource())?;
        let mut bytes = 0u64;
        for row in rows {
            let (attempt, stored) = self.parse(&row)?;
            let length = match &stored {
                Stored::Inline(text) => text.len() as u64,
                Stored::Blob(blob) => blob.bytes,
            };
            bytes = text::checked_page_bytes(bytes, length).map_err(|_| stream_resource())?;
            prepared.push((row, attempt, stored));
        }
        let next = prepared
            .last()
            .filter(|_| more)
            .map(|(row, _, _)| RetryCursor {
                task: row.task.clone(),
                due_at: row.due_at,
            });
        Ok(RetryStreamPage {
            rows: prepared,
            bytes,
            next,
        })
    }

    /// Validate every row without opening an object or retaining an occurrence
    /// list. Completeness and enumeration must use the caller's same snapshot.
    pub(in crate::sqlite) fn check_named_complete(&self) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let row = self
                .conn
                .query_row(
                    &format!(
                        "SELECT {COLUMNS} FROM retry_queue WHERE project_id=?1
                    AND (?3 IS NULL OR task_id>?3) ORDER BY task_id LIMIT 1"
                    ),
                    params![self.project, text::MAX_STORED_BYTES as i64, after],
                    raw,
                )
                .optional()?;
            let Some(row) = row else {
                return Ok(());
            };
            self.check_row(&row)?;
            after = Some(row.task);
        }
    }

    /// Validate the retry at this position in the naming walk's own snapshot.
    pub(in crate::sqlite) fn check_copy_row(conn: &Connection, id: i64) -> Result<()> {
        let ceiling = text::MAX_STORED_BYTES as i64;
        #[cfg(test)]
        copy_read_fault(false)?;
        let (row, project) = conn
            .prepare_cached(
                "SELECT CASE WHEN octet_length(task_id)<=?2 THEN task_id END,
                    attempt,due_at,octet_length(error),
                    CASE WHEN octet_length(error)<=?2 THEN error END,project_id
             FROM retry_queue WHERE rowid=?1",
            )?
            .query_row(params![id, ceiling], |row| {
                Ok((raw(row)?, row.get::<_, String>(5)?))
            })?;
        Self::check_row_on(conn, &project, crate::blob::MAX_BLOB_BYTES, &row, || Ok(()))?;
        Ok(())
    }

    /// Fail at the first damaged row in the already-bound project's snapshot.
    /// Cursor failures escape before a row can supply a task diagnostic.
    pub(in crate::sqlite) fn check_copy_complete(conn: &Connection, project: &str) -> Result<()> {
        use orch_core::store::attention::check_id;
        use rusqlite::types::ValueRef;

        let ceiling = text::MAX_STORED_BYTES as i64;
        #[cfg(test)]
        copy_read_fault(false)?;
        let mut statement = conn.prepare_cached(verify::QUEUE)?;
        let mut rows = statement.query(params![project, ceiling])?;
        while let Some(row) = rows.next()? {
            let key = row.get_ref(0)?;
            let task = match key {
                ValueRef::Text(bytes) if bytes.len() <= 128 => std::str::from_utf8(bytes)
                    .ok()
                    .filter(|id| check_id(id).is_ok()),
                _ => None,
            };
            let outcome = if row
                .get::<_, Option<i64>>(5)?
                .is_some_and(|bytes| bytes > ceiling)
            {
                Err(corrupt("task key size"))
            } else {
                raw(row).map_err(SqliteError::from).and_then(|row| {
                    Self::check_row_on(conn, project, crate::blob::MAX_BLOB_BYTES, &row, || Ok(()))
                })
            };
            if let Err(error) = outcome {
                return Err(SqliteError::BackupRetryNaming {
                    task: task.map(str::to_owned),
                    check: verify::damage(error)?,
                });
            }
        }
        Ok(())
    }

    /// The read check of one row without opening an object: its native columns,
    /// its document and, behind a header, its chunk rows. Returns whether the
    /// validated row contains a header.
    fn check_row(&self, row: &Raw) -> Result<bool> {
        Self::check_row_on(self.conn, self.project, self.split, row, || Ok(()))
    }

    /// [`check_row`](Self::check_row) on an explicit connection, asking `admit`
    /// for each chunk row it reads.
    fn check_row_on(
        conn: &Connection,
        project: &str,
        split: u64,
        row: &Raw,
        admit: impl FnMut() -> Result<()>,
    ) -> Result<bool> {
        let (_, stored) = Self::parse_document(row)?;
        let Stored::Blob(blob) = stored else {
            return Ok(false);
        };
        #[cfg(test)]
        copy_read_fault(true)?;
        Self::walk_chunks(conn, project, split, &row.task, blob.bytes, admit, |_| {
            Ok(())
        })?;
        Ok(true)
    }

    /// Enumerates names conservatively, including orphan occurrences. This is
    /// a complete-set claim only after check_named_complete in this snapshot.
    pub(in crate::sqlite) fn named_objects_page(
        &self,
        after: Option<(&str, u64)>,
        limit: usize,
    ) -> Result<Vec<NamedObject>> {
        check_limit(limit)?;
        let mut statement = self.conn.prepare_cached(
            "SELECT task_id,ordinal,sha256,size FROM retry_blob_refs
             WHERE project_id=?1 AND (?2 IS NULL OR (task_id,ordinal)>(?2,?3))
             ORDER BY task_id,ordinal LIMIT ?4",
        )?;
        Ok(statement
            .query_map(
                params![
                    self.project,
                    after.map(|a| a.0),
                    after.map(|a| a.1 as i64),
                    limit as i64
                ],
                |r| {
                    Ok(NamedObject {
                        task: r.get(0)?,
                        ordinal: r.get::<_, i64>(1)? as u64,
                        sha256: r.get(2)?,
                        size: r.get::<_, i64>(3)? as u64,
                    })
                },
            )?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub(in crate::sqlite) fn named_objects(&self) -> Result<Vec<NamedObject>> {
        self.check_named_complete()?;
        let mut named = Vec::new();
        loop {
            let after = named
                .last()
                .map(|n: &NamedObject| (n.task.as_str(), n.ordinal));
            let page = self.named_objects_page(after, 1000)?;
            if page.is_empty() {
                return Ok(named);
            }
            named.extend(page);
        }
    }

    fn walk_chunks(
        conn: &Connection,
        project: &str,
        split: u64,
        task: &str,
        bytes: u64,
        mut admit: impl FnMut() -> Result<()>,
        mut visit: impl FnMut(text::Chunk) -> Result<()>,
    ) -> Result<()> {
        let mut statement = conn.prepare_cached(CHUNKS)?;
        let mut rows = statement.query(params![project, task, bytes.div_ceil(split) as i64 + 1])?;
        let mut ordinal = 0;
        let mut deferred = None;
        while let Some(chunk) = next_chunk(
            &mut rows,
            &mut ordinal,
            bytes,
            split,
            &mut deferred,
            &mut admit,
        )? {
            visit(chunk)?;
        }
        Ok(())
    }

    fn select(&self, sql: &str, args: impl rusqlite::Params) -> Result<Vec<Raw>> {
        let mut statement = self.conn.prepare_cached(sql)?;
        Ok(statement
            .query_map(args, raw)?
            .collect::<rusqlite::Result<_>>()?)
    }

    // The lookahead row is used only for existence. Do not decode any of its
    // fields: even a malformed native column beyond the page is unselected.
    fn select_stream_page(
        &self,
        sql: &str,
        args: impl rusqlite::Params,
        limit: usize,
    ) -> Result<(Vec<Raw>, bool)> {
        let mut statement = self.conn.prepare_cached(sql)?;
        let mut query = statement.query(args)?;
        let mut selected = Vec::new();
        selected
            .try_reserve_exact(limit)
            .map_err(|_| stream_resource())?;
        while let Some(row) = query.next()? {
            if selected.len() == limit {
                return Ok((selected, true));
            }
            selected.push(raw(row)?);
        }
        Ok((selected, false))
    }

    /// The structural checks of one row: its native columns and its document.
    fn parse_document(row: &Raw) -> Result<(u32, Stored)> {
        if row.task.is_empty() {
            return Err(corrupt("task id"));
        }
        let attempt = u32::try_from(row.attempt)
            .ok()
            .filter(|attempt| *attempt >= 1)
            .ok_or_else(|| corrupt("attempt"))?;
        if row.due_at < 0 {
            return Err(corrupt("deadline"));
        }
        let Some(stored) = row.stored.as_deref() else {
            return Err(corrupt(if row.length.is_some() {
                "document size"
            } else {
                "missing diagnostic"
            }));
        };
        let stored = text::parse(stored).map_err(text_error)?;
        Ok((attempt, stored))
    }

    fn parse(&self, row: &Raw) -> Result<(u32, Stored)> {
        let (attempt, mut stored) = Self::parse_document(row)?;
        if let Stored::Blob(blob) = &mut stored {
            Self::walk_chunks(
                self.conn,
                self.project,
                self.split,
                &row.task,
                blob.bytes,
                || Ok(()),
                |chunk| {
                    blob.chunks.push(chunk);
                    Ok(())
                },
            )?;
        }
        Ok((attempt, stored))
    }

    /// Every row is checked before any object is opened, so proven damage is
    /// never hidden by an access error on an earlier row.
    fn hydrate(&self, rows: Vec<Raw>) -> Result<Vec<Retry>> {
        let parsed = rows
            .iter()
            .map(|row| self.parse(row))
            .collect::<Result<Vec<_>>>()?;
        rows.into_iter()
            .zip(parsed)
            .map(|(row, (attempt, stored))| {
                let error = match stored {
                    Stored::Inline(text) => text,
                    Stored::Blob(blob) => {
                        text::reconstruct(self.objects, &blob).map_err(text_error)?
                    }
                };
                Ok(Retry {
                    task: row.task,
                    attempt,
                    due_at: row.due_at,
                    error,
                })
            })
            .collect()
    }
}

/// Retries on the enclosing writer transaction.
pub(in crate::sqlite) struct Retries<'a, 'conn> {
    tx: &'a Transaction<'conn>,
    caller: &'a Caller,
    objects: &'a dyn Objects,
    split: u64,
}

impl<'a, 'conn> Retries<'a, 'conn> {
    pub(in crate::sqlite) fn new(
        tx: &'a Transaction<'conn>,
        caller: &'a Caller,
        blobs: &'a DiskBlobStore,
    ) -> Self {
        Self::with_objects(tx, caller, blobs)
    }

    pub(super) fn with_objects(
        tx: &'a Transaction<'conn>,
        caller: &'a Caller,
        objects: &'a dyn Objects,
    ) -> Self {
        Self {
            tx,
            caller,
            objects,
            split: crate::blob::MAX_BLOB_BYTES,
        }
    }

    #[cfg(test)]
    pub(super) fn with_split(mut self, split: u64) -> Self {
        assert!((1..=crate::blob::MAX_BLOB_BYTES).contains(&split));
        self.split = split;
        self
    }

    fn active(&self) -> Result<()> {
        if self.tx.is_autocommit() {
            Err(SqliteError::TransactionAborted)
        } else {
            Ok(())
        }
    }

    fn reader(&self) -> RetryReader<'_> {
        let mut reader = RetryReader::with_objects(self.tx, &self.caller.project, self.objects);
        reader.split = self.split;
        reader
    }

    // The registrations and the row are one operation: a caught SQL failure,
    // a trigger's included, must not leave half of it for the caller to commit.
    fn atomic<T>(&self, work: impl FnOnce() -> Result<T>) -> Result<T> {
        self.active()?;
        self.tx.execute_batch("SAVEPOINT orch_retry")?;
        let result = work().and_then(|value| {
            self.tx.execute_batch("RELEASE orch_retry")?;
            Ok(value)
        });
        match result {
            Ok(value) => Ok(value),
            Err(error) => {
                if let Err(cleanup) = self
                    .tx
                    .execute_batch("ROLLBACK TO orch_retry; RELEASE orch_retry")
                {
                    // As with leases and intents, a failed cleanup must escape a
                    // callback that could otherwise catch the error and commit.
                    // The typed unwind is observed and raised again by the
                    // containing catch; the writer ends and drops its connection.
                    crate::sqlite::writer::contain::cleanup_failed(error, cleanup);
                }
                Err(error)
            }
        }
    }

    /// Inserts the row, or replaces the task's row whole. Text above 65,536
    /// bytes is published, synced and verified before any row or registration is
    /// written, so a failed publication changes nothing. `now_ms` stamps the
    /// blob registrations. Objects of a replaced or deleted row stay registered:
    /// the sweep, not this call, decides when an unnamed object may go.
    pub(in crate::sqlite) fn put_retry(&mut self, retry: &Retry, now_ms: i64) -> Result<()> {
        self.active()?;
        retry.validate()?;
        let prepared = if self.split == crate::blob::MAX_BLOB_BYTES {
            text::encode(self.objects, &retry.error)
        } else {
            text::encode_split(self.objects, &retry.error, self.split)
        }
        .map_err(text_error)?;
        self.store(retry, &prepared, now_ms)
    }

    pub(super) fn store(
        &mut self,
        retry: &Retry,
        prepared: &text::Prepared,
        now_ms: i64,
    ) -> Result<()> {
        self.active()?;
        retry.validate()?;
        self.atomic(|| {
            for object in &prepared.objects {
                BlobReferences::register_published(
                    self.tx,
                    &self.caller.project,
                    &object.hash,
                    object.size as i64,
                    now_ms,
                )
                .map_err(reference_error)?;
            }
            self.tx.execute(
                "INSERT INTO retry_queue (project_id,task_id,attempt,due_at,error)
                 VALUES (?1,?2,?3,?4,?5)
                 ON CONFLICT(project_id,task_id) DO UPDATE SET
                   attempt=excluded.attempt,due_at=excluded.due_at,error=excluded.error",
                params![
                    self.caller.project,
                    retry.task,
                    retry.attempt,
                    retry.due_at,
                    prepared.document
                ],
            )?;
            self.tx.execute("DELETE FROM retry_blob_refs WHERE project_id=?1 AND task_id=?2", params![self.caller.project, retry.task])?;
            let mut insert = self.tx.prepare_cached("INSERT INTO retry_blob_refs(project_id,task_id,ordinal,sha256,size) VALUES(?1,?2,?3,?4,?5)")?;
            for (ordinal, chunk) in prepared.chunks.iter().enumerate() {
                insert.raw_bind_parameter(1, &self.caller.project)?;
                insert.raw_bind_parameter(2, &retry.task)?;
                insert.raw_bind_parameter(3, ordinal as i64)?;
                insert.raw_bind_parameter(4, &chunk.sha256)?;
                insert.raw_bind_parameter(5, chunk.size as i64)?;
                insert.raw_execute()?;
            }
            Ok(())
        })
    }

    /// Removes the task's row; true if there was one.
    pub(in crate::sqlite) fn delete_retry(&mut self, task: &str) -> Result<bool> {
        self.active()?;
        self.atomic(|| {
            self.tx.execute(
                "DELETE FROM retry_blob_refs WHERE project_id=?1 AND task_id=?2",
                params![self.caller.project, task],
            )?;
            Ok(self.tx.execute(
                "DELETE FROM retry_queue WHERE project_id=?1 AND task_id=?2",
                params![self.caller.project, task],
            )? == 1)
        })
    }

    pub(in crate::sqlite) fn get_retry(&self, task: &str) -> Result<Option<Retry>> {
        self.active()?;
        self.reader().read_retry(task)
    }

    pub(in crate::sqlite) fn retry_point(
        &self,
        task: &str,
    ) -> Result<Option<(i64, Option<DiagnosticClass>)>> {
        self.active()?;
        self.reader().retry_point(task)
    }

    pub(in crate::sqlite) fn due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>> {
        self.active()?;
        self.reader().read_due_retries(now_ms, limit)
    }

    pub(in crate::sqlite) fn list_retries(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
    ) -> Result<RetryPage> {
        self.active()?;
        self.reader().read_retries(after, limit)
    }

    pub(in crate::sqlite) fn named_objects(&self) -> Result<Vec<NamedObject>> {
        self.active()?;
        self.reader().named_objects()
    }
}

fn stream_resource() -> SqliteError {
    SqliteError::Io(std::io::ErrorKind::OutOfMemory.into())
}

/// Selected rows from one caller-owned snapshot. No cursor is released until
/// all selected text has passed final verification. All output is provisional
/// until this method succeeds; a sink must discard it on any error.
#[cfg(test)]
pub(in crate::sqlite) struct RetryStreamPage {
    rows: Vec<(Raw, u32, Stored)>,
    bytes: u64,
    next: Option<RetryCursor>,
}

#[cfg(test)]
impl RetryStreamPage {
    pub(in crate::sqlite) fn declared_bytes(&self) -> u64 {
        self.bytes
    }

    pub(in crate::sqlite) fn stream(
        self,
        mut read: impl FnMut(
            &crate::blob::BlobHash,
            &mut dyn FnMut(&[u8]) -> std::result::Result<(), text::StreamError>,
        ) -> std::result::Result<(), text::StreamError>,
        mut begin: impl FnMut(&str, u32, i64) -> std::result::Result<(), text::StreamError>,
        mut consume: impl FnMut(&[u8]) -> std::result::Result<(), text::StreamError>,
    ) -> std::result::Result<Option<RetryCursor>, text::StreamError> {
        for (row, attempt, stored) in self.rows {
            begin(&row.task, attempt, row.due_at)?;
            match stored {
                Stored::Inline(value) => {
                    for part in value.as_bytes().chunks(64 * 1024) {
                        consume(part)?;
                    }
                }
                Stored::Blob(blob) => text::verify_stream(&blob, &mut read, &mut consume)?,
            }
        }
        Ok(self.next)
    }
}

use orch_core::store::retries::stream::{
    RETRY_STREAM_WINDOW_BYTES, RetryStreamAdmission, RetryStreamError, RetryStreamPermit,
    RetryTextPage, RetryTextRow, RetryTextSink, check_cancel, copy_text,
    verify_retry_object_stream,
};
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
pub(in crate::sqlite) enum BoundedRetryError {
    Sql(SqliteError),
    Public(RetryStreamError),
}
impl From<SqliteError> for BoundedRetryError {
    fn from(e: SqliteError) -> Self {
        Self::Sql(e)
    }
}
impl From<rusqlite::Error> for BoundedRetryError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sql(e.into())
    }
}
impl From<RetryStreamError> for BoundedRetryError {
    fn from(e: RetryStreamError) -> Self {
        Self::Public(e)
    }
}
// Observation belongs to one selected operation, never a process-global slot.
// Only the disk adapter can record origin; a sink may return the same public
// backend class and must not retire the database snapshot.
struct ObservedRetryDisk<'a> {
    disk: &'a DiskBlobStore,
    io: std::sync::Mutex<Option<std::io::ErrorKind>>,
}
impl orch_core::store::blob::BlobStore for ObservedRetryDisk<'_> {
    type Hash = crate::blob::BlobHash;
    type Error = crate::blob::BlobError;
    fn put(&self, bytes: &[u8]) -> std::result::Result<Self::Hash, Self::Error> {
        self.disk.put(bytes)
    }
    fn get(&self, hash: &Self::Hash) -> std::result::Result<Vec<u8>, Self::Error> {
        self.disk.get(hash)
    }
    fn remove(&self, hash: &Self::Hash) -> std::result::Result<bool, Self::Error> {
        self.disk.remove(hash)
    }
    fn read_windowed(
        &self,
        hash: &Self::Hash,
        window: &mut [u8],
        cancel: &CancellationToken,
        consume: &mut dyn FnMut(&[u8]) -> orch_core::store::retries::stream::Result<()>,
    ) -> orch_core::store::retries::stream::Result<()> {
        let mut native_io = None;
        let result =
            self.disk
                .read_windowed_observed(hash, window, cancel, consume, &mut native_io);
        if let Some(kind) = native_io {
            *self
                .io
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(kind);
        }
        result
    }
    fn with_stream_hasher(
        &self,
        work: &mut dyn FnMut(
            &mut dyn orch_core::store::blob::BlobStreamHasher,
        ) -> orch_core::store::retries::stream::Result<()>,
    ) -> orch_core::store::retries::stream::Result<()> {
        self.disk.with_stream_hasher(work)
    }
}

struct AdmittedRetry {
    task: String,
    attempt: u32,
    due: i64,
    stored: Stored,
    bytes: u64,
    _permit: RetryStreamPermit,
}

/// No selected Rust metadata or JSON is materialized before admission. SQLite
/// owns its existing page/cache allocations; those are outside this counter.
#[allow(
    clippy::too_many_arguments,
    reason = "one snapshot operation binds selection, admission, cancellation and provisional sink"
)]
pub(in crate::sqlite) fn bounded_retry_page(
    conn: &Connection,
    project: &str,
    disk: &DiskBlobStore,
    after: Option<&RetryCursor>,
    limit: usize,
    admission: &RetryStreamAdmission,
    sink: &mut dyn RetryTextSink,
    cancel: &CancellationToken,
) -> std::result::Result<RetryTextPage, BoundedRetryError> {
    bounded_retry_page_split(
        conn,
        project,
        disk,
        after,
        limit,
        admission,
        sink,
        cancel,
        crate::blob::MAX_BLOB_BYTES,
    )
    .map_err(|error| match error {
        // Stored-row damage is public corruption, not a backend failure. Keep
        // native SQLite and object I/O errors on their existing SQL path.
        BoundedRetryError::Sql(SqliteError::RetryMessageCorrupt(_)) => {
            BoundedRetryError::Public(RetryStreamError::Corrupt)
        }
        other => other,
    })
}

#[allow(
    clippy::too_many_arguments,
    reason = "private split parameter for bounded metadata tests"
)]
pub(super) fn bounded_retry_page_split(
    conn: &Connection,
    project: &str,
    disk: &DiskBlobStore,
    after: Option<&RetryCursor>,
    limit: usize,
    admission: &RetryStreamAdmission,
    sink: &mut dyn RetryTextSink,
    cancel: &CancellationToken,
    split: u64,
) -> std::result::Result<RetryTextPage, BoundedRetryError> {
    check_limit(limit).map_err(RetryStreamError::Store)?;
    if let Some(cursor) = after {
        cursor.validate().map_err(RetryStreamError::Store)?;
    }
    check_cancel(cancel)?;
    let _rows = admission.reserve(
        limit
            .checked_mul(std::mem::size_of::<AdmittedRetry>())
            .ok_or(RetryStreamError::Resource)?,
    )?;
    let mut rows = Vec::new();
    rows.try_reserve_exact(limit)
        .map_err(|_| RetryStreamError::Resource)?;
    let sql = if after.is_some() {
        "SELECT task_id,attempt,due_at,error FROM retry_queue INDEXED BY retries_due
         WHERE project_id=?1 AND due_at>=?2 AND (due_at>?2 OR task_id>?3)
         ORDER BY due_at,task_id LIMIT ?4"
    } else {
        "SELECT task_id,attempt,due_at,error FROM retry_queue INDEXED BY retries_due
         WHERE project_id=?1 AND ?2 IS NULL AND ?3 IS NULL
         ORDER BY due_at,task_id LIMIT ?4"
    };
    let mut statement = conn.prepare_cached(sql)?;
    let mut query = statement.query(params![
        project,
        after.map(|c| c.due_at),
        after.map(|c| c.task.as_str()),
        limit as i64 + 1
    ])?;
    let mut bytes = 0u64;
    let mut more = false;
    while let Some(row) = query.next()? {
        if rows.len() == limit {
            more = true;
            break;
        }
        check_cancel(cancel)?;
        let task = row
            .get_ref(0)?
            .as_str()
            .map_err(|_| RetryStreamError::Corrupt)?;
        let document = row
            .get_ref(3)?
            .as_str()
            .map_err(|_| RetryStreamError::Corrupt)?;
        if document.len() > text::MAX_STORED_BYTES || task.is_empty() {
            return Err(RetryStreamError::Corrupt.into());
        }
        // Covers decoded strings, amortized chunk capacity, current field keys
        // and the task key. The decoder never copies the encoded document.
        let capacity = document
            .len()
            .checked_mul(8)
            .and_then(|n| n.checked_add(task.len()))
            .and_then(|n| n.checked_add(4096))
            .ok_or(RetryStreamError::Resource)?;
        let permit = admission.reserve(capacity)?;
        let task = copy_text(task)?;
        let attempt = u32::try_from(row.get::<_, i64>(1)?)
            .ok()
            .filter(|v| *v >= 1)
            .ok_or(RetryStreamError::Corrupt)?;
        let due = row.get::<_, i64>(2)?;
        if due < 0 {
            return Err(RetryStreamError::Corrupt.into());
        }
        let stored = text::parse_stream(document)?;
        let length = match &stored {
            Stored::Inline(text) => text.len() as u64,
            Stored::Blob(blob) => {
                let mut statement = conn.prepare_cached(CHUNKS)?;
                let mut query = statement.query(params![
                    project,
                    task,
                    blob.bytes.div_ceil(split) as i64 + 1
                ])?;
                let mut ordinal = 0;
                let mut deferred = None;
                while next_chunk(
                    &mut query,
                    &mut ordinal,
                    blob.bytes,
                    split,
                    &mut deferred,
                    &mut || Ok(()),
                )?
                .is_some()
                {
                    check_cancel(cancel)?;
                }
                blob.bytes
            }
        };
        bytes = bytes
            .checked_add(length)
            .ok_or(RetryStreamError::Resource)?;
        rows.push(AdmittedRetry {
            task,
            attempt,
            due,
            stored,
            bytes: length,
            _permit: permit,
        });
    }
    drop(query);
    drop(statement);
    let _cursor = admission.reserve(rows.last().map_or(0, |r| r.task.len()))?;
    let next = if more {
        rows.last()
            .map(|r| {
                Ok::<_, RetryStreamError>(RetryCursor {
                    task: copy_text(&r.task)?,
                    due_at: r.due,
                })
            })
            .transpose()?
    } else {
        None
    };
    let mut window = admission.buffer(RETRY_STREAM_WINDOW_BYTES)?;
    for row in &rows {
        check_cancel(cancel)?;
        sink.begin(
            RetryTextRow {
                task: &row.task,
                attempt: row.attempt,
                due_at: row.due,
                bytes: row.bytes,
            },
            admission,
        )?;
        let mut consume = |part: &[u8]| {
            check_cancel(cancel)?;
            sink.write(part, admission)
        };
        match &row.stored {
            Stored::Inline(text) => {
                for part in text.as_bytes().chunks(RETRY_STREAM_WINDOW_BYTES) {
                    consume(part)?;
                }
            }
            Stored::Blob(blob) => {
                let objects = ObservedRetryDisk {
                    disk,
                    io: std::sync::Mutex::new(None),
                };
                let mut statement = conn.prepare_cached(CHUNKS)?;
                let mut query = statement.query(params![
                    project,
                    row.task,
                    blob.bytes.div_ceil(split) as i64 + 1
                ])?;
                let mut ordinal = 0;
                let mut deferred = None;
                let mut native = None;
                let result = verify_retry_object_stream(
                    &objects,
                    &blob.sha256,
                    &mut || match next_chunk(
                        &mut query,
                        &mut ordinal,
                        blob.bytes,
                        split,
                        &mut deferred,
                        &mut || Ok(()),
                    ) {
                        Ok(Some(chunk)) => Ok(Some((
                            chunk
                                .sha256
                                .parse()
                                .map_err(|_| RetryStreamError::Corrupt)?,
                            chunk.size,
                        ))),
                        Ok(None) => Ok(None),
                        Err(error) => {
                            native = Some(error);
                            Err(RetryStreamError::Corrupt)
                        }
                    },
                    blob.bytes,
                    window.as_mut_slice(),
                    cancel,
                    &mut consume,
                );
                if let Some(error) = native {
                    return Err(error.into());
                }
                if let Some(kind) = objects
                    .io
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                {
                    return Err(SqliteError::Io(kind.into()).into());
                }
                result?;
            }
        }
    }
    check_cancel(cancel)?;
    Ok(RetryTextPage {
        rows: rows.len(),
        bytes,
        next,
    })
}

#[cfg(test)]
mod streaming_tests {
    use super::*;
    use crate::sqlite::retry_message::tests::{retry, rig};

    #[test]
    fn streaming_preflight_selects_ordered_rows_without_resolving_lookahead() {
        let mut rig = rig();
        rig.put("p", &retry("b", 2, 1, "second"));
        rig.put("p", &retry("a", 1, 1, "first"));
        rig.put("p", &retry("z", 1, 2, "later"));
        rig.conn
            .execute(
                "UPDATE retry_queue SET error='damaged' WHERE task_id='z'",
                [],
            )
            .unwrap();
        let plan = rig.reader("p").preflight_stream_retries(None, 2).unwrap();
        assert_eq!(plan.declared_bytes(), 11);
        let mut tasks = Vec::new();
        let mut bytes = Vec::new();
        let next = plan
            .stream(
                |_, _| panic!("inline rows open no objects"),
                |task, attempt, deadline| {
                    tasks.push((task.to_owned(), attempt, deadline));
                    Ok(())
                },
                |part| {
                    bytes.extend_from_slice(part);
                    Ok(())
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(tasks, [("a".to_owned(), 1, 1), ("b".to_owned(), 2, 1)]);
        assert_eq!(bytes, b"firstsecond");
        assert_eq!(
            next,
            RetryCursor {
                task: "b".into(),
                due_at: 1
            }
        );
        assert!(
            rig.reader("p")
                .preflight_stream_retries(Some(&next), 2)
                .is_err()
        );
    }
}
