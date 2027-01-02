//! The R72 records a database holds beside its facts, read on the transaction of
//! the snapshot that gave those. A record that is absent is reported absent; one
//! that cannot be read as written refuses the whole read.

use rusqlite::{OptionalExtension, Transaction};

use super::*;
use crate::import::completion::{ImportComplete, LEGACY_FAMILY, LEGACY_PATHS, LegacyFile};
use crate::sqlite::{expiry, restore};

/// Tables with a `project_id`.
const PROJECT_TABLES: [&str; 38] = [
    "agents",
    "attention",
    "blobs",
    "context_entries",
    "counters",
    "entity_blob_refs",
    "entity_details",
    "goals",
    "import_manifest",
    "intents",
    "leases",
    "maintenance_jobs",
    "messages",
    "outbound_message_identity",
    "peer_reservations",
    "project_config",
    "project_sources",
    "projects",
    "request_keys",
    "restart_bindings",
    "results",
    "retry_blob_refs",
    "retry_queue",
    "run_event_gaps",
    "run_events",
    "runs",
    "task_attachments",
    "task_blob_refs",
    "task_dependencies",
    "task_details",
    "task_epochs",
    "task_labels",
    "task_scopes",
    "tasks",
    "team_members",
    "team_tasks",
    "teams",
    "templates",
];
/// Tables without one.
const DAEMON_TABLES: [&str; 6] = [
    "daemon_config",
    "identities",
    "identity_tokens",
    "restart_head",
    "restart_sessions",
    "schema_migrations",
];
/// Project tables that also keep rows of no project, under an empty id.
const SHARED_TABLES: [&str; 4] = ["attention", "counters", "intents", "request_keys"];

/// Where the lease expiry job stores its step. The shipped schema does not have
/// this table yet.
const JOBS_TABLE: &str = "maintenance_jobs";
/// Every job of the maintenance table. Only the first has a place to store a run.
const JOBS: [&str; 11] = [
    "leases.expire",
    "intents.perform",
    "attention.evaluate",
    "request_keys.expire",
    "context.expire",
    "messages.expire",
    "wal.checkpoint",
    "events.prune",
    "blobs.sweep",
    "attention.expire",
    "db.optimize",
];

/// Longest stored values that are materialized.
const MAX_GENERATION_BYTES: i64 = 64;
const MAX_COMPLETION_BYTES: i64 = 4096;
const MAX_MANIFEST_ID_BYTES: i64 = 128;

fn count(tx: &Transaction<'_>, sql: &str, args: impl rusqlite::Params) -> rusqlite::Result<u64> {
    tx.query_row(sql, args, |row| row.get::<_, i64>(0))
        .map(|rows| rows as u64)
}

/// Whether this database can store a job's run at all.
pub(super) fn stores_jobs(tx: &Transaction<'_>) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
        [JOBS_TABLE],
        |row| row.get(0),
    )?)
}

/// The jobs whose runs the database cannot store.
pub(super) fn unrecorded_jobs(stored: bool) -> &'static [&'static str] {
    &JOBS[usize::from(stored)..]
}

pub(super) fn project_rows(
    tx: &Transaction<'_>,
    project: &str,
    stores_jobs: bool,
) -> Result<Vec<(&'static str, u64)>> {
    PROJECT_TABLES
        .into_iter()
        .filter(|table| stores_jobs || *table != JOBS_TABLE)
        .map(|table| {
            let sql = format!("SELECT count(*) FROM {table} WHERE project_id=?1");
            Ok((table, count(tx, &sql, [project])?))
        })
        .collect()
}

pub(super) fn daemon_rows(tx: &Transaction<'_>) -> Result<Vec<(&'static str, u64)>> {
    let whole = DAEMON_TABLES.map(|table| (table, format!("SELECT count(*) FROM {table}")));
    let shared = SHARED_TABLES.map(|table| {
        let sql = format!("SELECT count(*) FROM {table} WHERE project_id=''");
        (table, sql)
    });
    whole
        .into_iter()
        .chain(shared)
        .map(|(table, sql)| Ok((table, count(tx, &sql, [])?)))
        .collect()
}

pub(super) fn generation(tx: &Transaction<'_>) -> Result<Option<String>> {
    let fault = || DamagedStatusRecord::Generation.into_sqlite();
    let stored = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?1 THEN value END
               FROM daemon_config WHERE key='generation'",
            [MAX_GENERATION_BYTES],
            |row| Ok(row.get::<_, Option<String>>(0)),
        )
        .optional()?;
    match stored {
        None => Ok(None),
        Some(Ok(Some(value))) if restore::is_generation(&value) => Ok(Some(value)),
        Some(_) => Err(fault()),
    }
}

pub(super) fn lease_expiry(tx: &Transaction<'_>, project: &str) -> Result<Option<LeaseExpiry>> {
    let Some(job) = tx
        .query_row(expiry::READ, [project], |row| Ok(expiry::decode(row)))
        .optional()?
    else {
        return Ok(None);
    };
    let job = job.map_err(|_| DamagedStatusRecord::LeaseExpiry.into_sqlite())?;
    let lineage = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) = 32 THEN value END
               FROM daemon_config WHERE key='lineage'",
            [],
            |row| Ok(row.get::<_, Option<String>>(0)),
        )
        .optional()?;
    let Some(Ok(Some(lineage))) = lineage else {
        return Err(DamagedStatusRecord::LeaseLineage.into_sqlite());
    };
    expiry::check_lineage(&lineage).map_err(|_| DamagedStatusRecord::LeaseLineage.into_sqlite())?;
    let current_lineage = job.lineage == lineage;
    Ok(Some(LeaseExpiry {
        job,
        current_lineage,
    }))
}

/// Presence is sufficient for admission here. The relocation writer owns path
/// handling and the status reader need not materialize the stored value.
pub(super) fn has_project_directory(tx: &Transaction<'_>) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",
        [crate::sqlite::init::PROJECT_DIRECTORY],
        |row| row.get(0),
    )?)
}

/// This project's completion record and source file manifests. Unlike the
/// importer's check of its own destination, another project's record is no
/// fault here.
pub(in crate::sqlite::storage) fn import(
    tx: &Transaction<'_>,
    project: &str,
) -> Result<Option<(ImportComplete, Vec<LegacyFile>)>> {
    let fault = || DamagedStatusRecord::Import.into_sqlite();
    let marker = tx
        .query_row(
            "SELECT CASE WHEN octet_length(value) <= ?2 THEN value END
               FROM daemon_config WHERE key=?1",
            (ImportComplete::key(project), MAX_COMPLETION_BYTES),
            |row| Ok(row.get::<_, Option<String>>(0)),
        )
        .optional()?;
    // One row more than can be valid, so that an excess is seen and not cut off.
    let mut statement = tx.prepare(
        "SELECT CASE WHEN octet_length(entity_id) <= ?3 THEN entity_id END,
                CASE WHEN octet_length(source_sha256) = 64 THEN source_sha256 END,
                imported_at
           FROM import_manifest WHERE project_id=?1 AND entity=?2
          ORDER BY entity_id LIMIT ?4",
    )?;
    let manifests = statement
        .query_map(
            (
                project,
                LEGACY_FAMILY,
                MAX_MANIFEST_ID_BYTES,
                LEGACY_PATHS.len() as i64 + 1,
            ),
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0),
                    row.get::<_, Option<String>>(1),
                    row.get::<_, i64>(2),
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let record = match marker {
        None if manifests.is_empty() => return Ok(None),
        Some(Ok(Some(record))) if manifests.len() <= LEGACY_PATHS.len() => record,
        _ => return Err(fault()),
    };
    let complete: ImportComplete = serde_json::from_str(&record).map_err(|_| fault())?;
    let files = manifests
        .into_iter()
        .map(|manifest| match manifest {
            (Ok(Some(id)), Ok(Some(sha256)), Ok(at)) if at == complete.completed_at => {
                LegacyFile::from_row(&id, sha256).map_err(|_| fault())
            }
            _ => Err(fault()),
        })
        .collect::<Result<Vec<_>>>()?;
    complete.validate(project, &files).map_err(|_| fault())?;
    Ok(Some((complete, files)))
}
