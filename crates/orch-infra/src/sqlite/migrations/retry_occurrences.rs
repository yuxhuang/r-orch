//! Migration 007 only: frozen v1 grammar/checks from 55cc79e0.
//! Never call the live retry codec here: future format edits must not change
//! the predecessor population this forward-only migration accepts. There is no
//! registration lookup or object-store access; missing objects remain damage.
use crate::blob::BlobHash;
use rusqlite::{Connection, OptionalExtension, params};
use rusqlite_migration::{HookError, HookResult};
use serde::{Deserialize, Serialize};
const FORMAT: u8 = 1;
const INLINE_TEXT_MAX_BYTES: usize = 65536;
const MAX_BLOB_BYTES: u64 = 67108864;
const MAX_STORED_BYTES: usize = 4194304;
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    v: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inline: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    blob: Option<Blob>,
}

/// Where the bytes of one indirect text are.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Blob {
    sha256: String,
    bytes: u64,
    chunks: Vec<Chunk>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Chunk {
    sha256: String,
    size: u64,
}

/// A stored document after its structure was checked, before any object access.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Stored {
    Inline(String),
    Blob(Blob),
}

type Result<T> = std::result::Result<T, ()>;

fn expected_size(bytes: u64, ordinal: u64) -> u64 {
    (bytes - ordinal * MAX_BLOB_BYTES).min(MAX_BLOB_BYTES)
}
fn parse(stored: &str) -> Result<Stored> {
    if stored.len() > MAX_STORED_BYTES {
        return Err(());
    }
    let document: Document = serde_json::from_str(stored).map_err(|_| ())?;
    if document.v != FORMAT {
        return Err(());
    }
    match (document.inline, document.blob) {
        (Some(text), None) => {
            if text.len() > INLINE_TEXT_MAX_BYTES {
                return Err(());
            }
            Ok(Stored::Inline(text))
        }
        (None, Some(blob)) => {
            check(&blob)?;
            Ok(Stored::Blob(blob))
        }
        _ => Err(()),
    }
}

fn check(blob: &Blob) -> Result<()> {
    blob.sha256.parse::<BlobHash>().map_err(|_| ())?;
    if blob.bytes <= INLINE_TEXT_MAX_BYTES as u64 {
        return Err(());
    }
    if blob.chunks.len() as u64 != blob.bytes.div_ceil(MAX_BLOB_BYTES) {
        return Err(());
    }
    for (ordinal, chunk) in blob.chunks.iter().enumerate() {
        if chunk.size != expected_size(blob.bytes, ordinal as u64) {
            return Err(());
        }
        chunk.sha256.parse::<BlobHash>().map_err(|_| ())?;
    }
    Ok(())
}

// Frozen independently of the live v2 formatter; the digest is validated before
// interpolation, and both decimal fields are bounded native integers.
fn header(blob: &Blob) -> String {
    format!(
        r#"{{"v":2,"refs":{{"sha256":"{}","bytes":{}}}}}"#,
        blob.sha256, blob.bytes
    )
}
// Independently check the frozen formatter's output against predecessor fields,
// so a wrong length/hash in the writer cannot validate itself by byte equality.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    v: u8,
    refs: Whole,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Whole {
    sha256: String,
    bytes: u64,
}
fn differs() -> HookError {
    HookError::Hook("retry format v2 conversion differs".into())
}

pub(super) fn apply(conn: &Connection, sql: &str) -> HookResult {
    apply_inner(conn, sql, |_, _| Ok(()))
}

// The callback is compiled away in production; tests inject faults after writes
// and before verification, without process-global state or environment changes.
fn apply_inner(
    conn: &Connection,
    sql: &str,
    mut after_convert: impl FnMut(&Connection, i64) -> HookResult,
) -> HookResult {
    let before: i64 = conn.query_row("SELECT count(*) FROM retry_queue", [], |r| r.get(0))?;
    conn.execute_batch(sql)?;
    let mut cursor: Option<(String, String)> = None;
    let (mut unchanged, mut converted, mut left, mut occurrences) = (0i64, 0i64, 0i64, 0i64);
    loop {
        // CASE prevents oversized values from crossing the SQLite/Rust boundary.
        // NULL stays NULL. A non-text, non-NULL value is a type failure, not a
        // document refusal. No statement remains open when the row is rewritten.
        let row: Option<(String, String, Option<String>)> = match &cursor {
            None => conn.query_row(
                "SELECT project_id,task_id,CASE WHEN length(CAST(error AS BLOB))<=4194304 THEN error END FROM retry_queue ORDER BY project_id,task_id LIMIT 1",
                [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).optional()?,
            Some((project, task)) => conn.query_row(
                "SELECT project_id,task_id,CASE WHEN length(CAST(error AS BLOB))<=4194304 THEN error END FROM retry_queue WHERE (project_id,task_id)>(?1,?2) ORDER BY project_id,task_id LIMIT 1",
                params![project, task], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).optional()?,
        };
        let Some((project, task, document)) = row else {
            break;
        };
        let (project, task) = cursor.insert((project, task));
        let (project, task) = (project.as_str(), task.as_str());
        let Some(document) = document else {
            left += 1;
            continue;
        };
        let blob = match parse(&document) {
            Ok(Stored::Inline(_)) => {
                unchanged += 1;
                continue;
            }
            Err(()) => {
                left += 1;
                continue;
            }
            Ok(Stored::Blob(blob)) => blob,
        };
        {
            let mut insert = conn.prepare_cached("INSERT INTO retry_blob_refs(project_id,task_id,ordinal,sha256,size) VALUES(?1,?2,?3,?4,?5)")?;
            for (ordinal, chunk) in blob.chunks.iter().enumerate() {
                // Bind every slot for every occurrence, as in migration 006.
                insert.raw_bind_parameter(1, project)?;
                insert.raw_bind_parameter(2, task)?;
                insert.raw_bind_parameter(3, ordinal as i64)?;
                insert.raw_bind_parameter(4, &chunk.sha256)?;
                insert.raw_bind_parameter(5, chunk.size as i64)?;
                insert.raw_execute()?;
            }
        }
        let header = header(&blob);
        if conn.execute(
            "UPDATE retry_queue SET error=?3 WHERE project_id=?1 AND task_id=?2",
            params![project, task, header],
        )? != 1
        {
            return Err(differs());
        }
        converted += 1;
        after_convert(conn, converted)?;
        // Compare to the original parsed occurrence list, not a set or the
        // inserted values: equal-sized chunks and repeated hashes keep order.
        let stored: String = conn.query_row(
            "SELECT error FROM retry_queue WHERE project_id=?1 AND task_id=?2",
            params![project, task],
            |r| r.get(0),
        )?;
        let parsed: Header = serde_json::from_str(&stored).map_err(|_| differs())?;
        if parsed.v != 2
            || parsed.refs.sha256 != blob.sha256
            || parsed.refs.bytes != blob.bytes
            || stored != header
        {
            return Err(differs());
        }
        let mut statement = conn.prepare("SELECT ordinal,sha256,size FROM retry_blob_refs WHERE project_id=?1 AND task_id=?2 ORDER BY ordinal")?;
        let mut rows = statement.query(params![project, task])?;
        for (ordinal, expected) in blob.chunks.iter().enumerate() {
            let Some(row) = rows.next()? else {
                return Err(differs());
            };
            if row.get::<_, i64>(0)? != ordinal as i64
                || row.get::<_, String>(1)? != expected.sha256
                || row.get::<_, i64>(2)? != expected.size as i64
            {
                return Err(differs());
            }
        }
        if rows.next()?.is_some() {
            return Err(differs());
        }
        occurrences = occurrences
            .checked_add(blob.chunks.len() as i64)
            .ok_or_else(differs)?;
    }
    let after: i64 = conn.query_row("SELECT count(*) FROM retry_queue", [], |r| r.get(0))?;
    let owners: i64 = conn.query_row("SELECT count(*) FROM (SELECT project_id,task_id FROM retry_blob_refs GROUP BY project_id,task_id)", [], |r| r.get(0))?;
    let count: i64 = conn.query_row("SELECT count(*) FROM retry_blob_refs", [], |r| r.get(0))?;
    if after != before
        || unchanged + converted + left != before
        || owners != converted
        || count != occurrences
    {
        return Err(differs());
    }
    tracing::info!(unchanged, converted, left, "retry format v2 migration");
    Ok(())
}

#[cfg(test)]
mod tests;
