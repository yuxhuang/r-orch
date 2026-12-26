//! R60 selection for registered objects. Physical retirement requires a fresh writer decision.

use rusqlite::{Transaction, params};
use serde_json::Map;

use super::super::retry_message::RetryReader;
use super::{BlobHash, Result, SqliteError};
use crate::blob::DiskBlobStore;

const PAGE_SIZE: i64 = 128;
const GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

pub(in crate::sqlite) struct SweepPage {
    pub(in crate::sqlite) eligible: Vec<BlobHash>,
    pub(in crate::sqlite) next: Option<BlobHash>,
}

/// Age one project's registrations after the exclusive cursor. A name anywhere in the
/// database keeps the hash live. Complete validation of the selected project's retry rows
/// and the naming query run in the same writer transaction, before the first mark changes.
/// The result nominates registrations only. A later transaction must establish fresh
/// reachability and cutoff before retiring any registration or issuing an intent.
/// Every registration must have aged before nomination: a publisher may have re-registered
/// a shared hash and dropped its name between visits to the selected project.
pub(in crate::sqlite) fn select_and_age(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    project: &str,
    after: Option<&BlobHash>,
    now_ms: i64,
) -> Result<SweepPage> {
    if now_ms < 0 {
        return Err(SqliteError::Unrepresentable(
            "negative blob sweep time".into(),
        ));
    }
    RetryReader::new(tx, project, disk).check_named_complete()?;
    let cutoff = now_ms - GRACE_MS;

    // Keep the distinct set bounded by the selected page. Read even dangling occurrence
    // rows, and count the legacy prompt projection conservatively alongside entity chunks.
    let mut statement = tx.prepare_cached(
        "WITH page AS MATERIALIZED (
             SELECT sha256, unreferenced_since FROM blobs WHERE project_id=?1
               AND sha256 >= coalesce(?2,'') AND (?2 IS NULL OR sha256<>?2)
             ORDER BY sha256 LIMIT ?3
         ), event_names(sha256) AS (
             SELECT CASE WHEN json_array_length(payload)=2
                          AND json_extract(payload,'$[0]') IS 'orch.event.blob.v1'
                          AND json_type(payload,'$[1]') IS 'text'
                          AND length(json_extract(payload,'$[1]'))=64
                          AND json_extract(payload,'$[1]') NOT GLOB '*[^0-9a-f]*'
                         THEN json_extract(payload,'$[1]') END
             FROM run_events
             WHERE substr(ltrim(payload,char(9,10,13,32)),1,1)='['
         ), names(sha256) AS (
             SELECT sha256 FROM task_blob_refs WHERE sha256 IN (SELECT sha256 FROM page)
             UNION SELECT sha256 FROM entity_blob_refs WHERE sha256 IN (SELECT sha256 FROM page)
             UNION SELECT sha256 FROM retry_blob_refs WHERE sha256 IN (SELECT sha256 FROM page)
             UNION SELECT sha256 FROM task_attachments WHERE sha256 IN (SELECT sha256 FROM page)
             UNION SELECT prompt_sha256 FROM runs WHERE prompt_sha256 IN (SELECT sha256 FROM page)
             UNION SELECT sha256 FROM event_names
                   WHERE sha256 IS NULL OR sha256 IN (SELECT sha256 FROM page)
         ), shared_pending AS MATERIALIZED (
             SELECT DISTINCT sha256 FROM blobs WHERE project_id<>?1
               AND sha256 IN (SELECT sha256 FROM page)
               AND (unreferenced_since IS NULL OR unreferenced_since<0 OR unreferenced_since>?4)
         )
         SELECT CASE WHEN length(CAST(sha256 AS BLOB))=64 THEN sha256 END,
                unreferenced_since,
                EXISTS(SELECT 1 FROM names WHERE names.sha256=page.sha256),
                EXISTS(SELECT 1 FROM names WHERE names.sha256 IS NULL),
                EXISTS(SELECT 1 FROM shared_pending WHERE shared_pending.sha256=page.sha256)
         FROM page ORDER BY sha256",
    )?;
    let mut rows = statement.query(params![
        project,
        after.map(ToString::to_string),
        PAGE_SIZE,
        cutoff
    ])?;
    let mut changes = Map::new();
    let mut eligible = Vec::new();
    let mut last = None;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        let invalid_event: bool = row.get(3)?;
        if invalid_event {
            return Err(SqliteError::EventCorrupt(
                "invalid event blob reference".into(),
            ));
        }
        let text: String = row.get(0)?;
        let hash: BlobHash = text.parse().map_err(|error| {
            SqliteError::Unrepresentable(format!("invalid registration: {error}"))
        })?;
        let since: Option<i64> = row.get(1)?;
        let named: bool = row.get(2)?;
        match (named, since) {
            (true, Some(_)) => {
                changes.insert(text, serde_json::Value::Null);
            }
            (false, None) => {
                changes.insert(text, now_ms.into());
            }
            (false, Some(since)) if since < 0 => {
                return Err(SqliteError::Unrepresentable(
                    "negative blob age mark".into(),
                ));
            }
            (false, Some(since)) if since <= cutoff && !row.get::<_, bool>(4)? => {
                eligible.push(hash);
            }
            _ => {}
        }
        last = Some(hash);
        count += 1;
    }
    drop(rows);

    // One statement keeps the page's marks atomic even if the enclosing writer catches an error.
    if !changes.is_empty() {
        tx.execute(
            "UPDATE blobs SET unreferenced_since=changes.value
             FROM json_each(?2) AS changes
             WHERE project_id=?1 AND sha256=changes.key",
            params![project, serde_json::Value::Object(changes).to_string()],
        )?;
    }
    Ok(SweepPage {
        eligible,
        next: last.filter(|_| count == PAGE_SIZE),
    })
}
