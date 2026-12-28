//! R60 selection and retirement of registered objects. Retirement removes rows and records the
//! `blob.delete` intents. It unlinks nothing.

use std::sync::Arc;

use orch_core::store::Caller;
use orch_core::store::intents::IntentPayload;
use rusqlite::{Transaction, params};
use serde_json::Map;

use super::super::retry_message::RetryReader;
use super::{
    BlobHash, DeletionExclusion, Intents, Result, SqliteError, WriteReceipt, naming_is_bounded,
};
use crate::blob::DiskBlobStore;
use crate::sqlite::WriterHandle;

const PAGE_SIZE: i64 = 128;
const GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1_000;

pub(in crate::sqlite) struct SweepPage {
    pub(in crate::sqlite) eligible: Vec<BlobHash>,
    pub(in crate::sqlite) next: Option<BlobHash>,
}

/// What one retirement unit did.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Retirement {
    /// A [`DeletionHold`](super::DeletionHold) is out: no mark, registration or intent changed.
    Deferred,
    Page {
        /// One pending `blob.delete` intent per registration this unit removed.
        intents: Vec<u64>,
        next: Option<BlobHash>,
    },
}

/// Submits [`retire`] as its own unit on the maintenance lane.
pub(in crate::sqlite) fn submit_retirement(
    writer: &WriterHandle,
    disk: Arc<DiskBlobStore>,
    exclusion: DeletionExclusion,
    caller: Caller,
    after: Option<BlobHash>,
    now_ms: i64,
) -> Result<WriteReceipt<Retirement>> {
    writer.submit_blob_retirement(Retirement::Deferred, move |tx| {
        retire(tx, &disk, &exclusion, &caller, after.as_ref(), now_ms)
    })
}

/// Retires one page of the caller's project inside the writer transaction `tx`, after the
/// exclusive cursor. The caller is the daemon: this does not authorize.
///
/// Names and ages are judged by [`select_and_age`] in the unit that acts on them, so no
/// nomination outlives its writer reservation. Each eligible registration is removed together
/// with its `blob.delete` intent. The unit that carries this must commit both or neither.
/// Only the caller's row goes: while another project registers the hash, the performer keeps
/// the file.
///
/// The exclusion is held until this returns, which is before the commit. That is enough for
/// a retirement, which unlinks nothing: the performer takes it again over its unlink.
///
/// An object with no registration is never selected, so no intent names it (issue 391).
pub(in crate::sqlite) fn retire(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    exclusion: &DeletionExclusion,
    caller: &Caller,
    after: Option<&BlobHash>,
    now_ms: i64,
) -> Result<Retirement> {
    // A running backup or an incomplete naming census defers the whole page.
    exclusion
        .if_idle(|| retire_page(tx, disk, caller, after, now_ms))
        .unwrap_or(Ok(Retirement::Deferred))
}

fn retire_page(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    caller: &Caller,
    after: Option<&BlobHash>,
    now_ms: i64,
) -> Result<Retirement> {
    if !naming_is_bounded(tx)? {
        return Ok(Retirement::Deferred);
    }
    let page = select_and_age(tx, disk, &caller.project, after, now_ms)?;
    let mut intents = Intents::new(tx, caller);
    let mut issued = Vec::with_capacity(page.eligible.len());
    for hash in page.eligible {
        let hash = hash.to_string();
        tx.execute(
            "DELETE FROM blobs WHERE project_id=?1 AND sha256=?2",
            params![caller.project, hash],
        )?;
        issued.push(
            intents
                .add_intent(&IntentPayload::BlobDelete { hash }, now_ms)?
                .id,
        );
    }
    Ok(Retirement::Page {
        intents: issued,
        next: page.next,
    })
}

/// Age one project's registrations after the exclusive cursor. A name anywhere in the
/// database keeps the hash live. Complete validation of the selected project's retry rows
/// and the naming query run in the same writer transaction, before the first mark changes.
/// The result nominates registrations only, for the transaction it was computed in.
/// [`retire`] is the step that acts on it.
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
