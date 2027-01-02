//! The rest of R73 on the verifier's pin: blob registrations and bytes, the task
//! fold keys, every record's own admission read, and rows that belong to no
//! record. Each walk names every fault it meets and goes on.

use rusqlite::{Transaction, params, types::ValueRef};

use super::{Finding, Findings, Name, Proofs, Request, Stop, positions::row_name};
use crate::{
    blob::{BlobError, BlobHash, DiskBlobStore, INLINE_TEXT_MAX_BYTES, MAX_BLOB_BYTES},
    sqlite::{
        FailureSource, SqliteError, agent_team_run, cctg, classify, entity_router,
        retry_message::MessageReader, task_sql::TaskSql,
    },
};

/// Every hash that a row names for an object, as the sweep counts them.
const UNREGISTERED: &str = "SELECT n.sha256 FROM (
    SELECT sha256 FROM main.task_blob_refs WHERE project_id = ?1
    UNION SELECT sha256 FROM main.entity_blob_refs WHERE project_id = ?1
    UNION SELECT sha256 FROM main.retry_blob_refs WHERE project_id = ?1
    UNION SELECT sha256 FROM main.task_attachments WHERE project_id = ?1
    UNION SELECT prompt_sha256 FROM main.runs
        WHERE project_id = ?1 AND prompt_sha256 IS NOT NULL
    ) n
    WHERE NOT EXISTS (SELECT 1 FROM main.blobs b WHERE b.project_id = ?1 AND b.sha256 = n.sha256)
    ORDER BY n.sha256";

/// Each live task that names an object which no registration has: its own
/// admission read refuses it.
const UNREGISTERED_TASKS: &str = "SELECT n.rowid FROM main.tasks n
    WHERE n.project_id = ?1 AND EXISTS (SELECT 1 FROM main.task_blob_refs r
        WHERE r.project_id = ?1 AND r.task_id = n.id AND NOT EXISTS
            (SELECT 1 FROM main.blobs b WHERE b.project_id = ?1 AND b.sha256 = r.sha256))";

/// Whether the index of schema 001 still keeps R117's fold keys unique: over
/// every row, on these keys in this order and with these collations.
const FOLD_INDEX: &str = "SELECT EXISTS(
        SELECT 1 FROM pragma_index_list('tasks', 'main')
            WHERE name = 'tasks_id_ascii_case' AND \"unique\" AND NOT partial)
    AND (SELECT group_concat(key, ',') FROM (
        SELECT coalesce(name, '') || ' ' || upper(coll) AS key
            FROM pragma_index_xinfo('tasks_id_ascii_case', 'main')
            WHERE \"key\" ORDER BY seqno)) IS 'project_id BINARY,id NOCASE'";

pub(super) const TASK_PAGE_SIZE: u16 = 128;

/// (detail family, table, identity column).
const ENTITIES: [(&str, &str, &str); 8] = [
    ("agent", "agents", "id"),
    ("team", "teams", "id"),
    ("run", "runs", "id"),
    ("context", "context_entries", "key"),
    ("config", "project_config", "key"),
    ("template", "templates", "name"),
    ("goal", "goals", "id"),
    ("message", "messages", "id"),
];

/// A walk's own row budget, checked with the deadline before each row.
struct Rows<'a, 'r> {
    request: &'a Request<'r>,
    remaining: u64,
}

impl<'a, 'r> Rows<'a, 'r> {
    fn new(request: &'a Request<'r>) -> Self {
        Self {
            request,
            remaining: request.bounds.rows_per_walk,
        }
    }

    fn spend(&mut self) -> Result<(), Stop> {
        self.request.bounds.check()?;
        self.remaining = self.remaining.checked_sub(1).ok_or(Stop::RowLimit)?;
        Ok(())
    }
}

/// Runs `sql` with the admitted project and hands each row to `each`.
fn for_each_row(
    tx: &Transaction<'_>,
    request: &Request<'_>,
    sql: &str,
    mut each: impl FnMut(&rusqlite::Row<'_>) -> Result<(), Stop>,
) -> Result<(), Stop> {
    let mut statement = tx.prepare(sql).map_err(|error| request.sql(error))?;
    let mut rows = statement
        .query(params![request.admitted_project])
        .map_err(|error| request.sql(error))?;
    let mut budget = Rows::new(request);
    while let Some(row) = rows.next().map_err(|error| request.sql(error))? {
        budget.spend()?;
        each(row)?;
    }
    Ok(())
}

fn column<'row>(
    request: &Request<'_>,
    row: &'row rusqlite::Row<'_>,
    index: usize,
) -> Result<ValueRef<'row>, Stop> {
    row.get_ref(index).map_err(|error| request.sql(error))
}

/// A stored digest is reported as itself, anything else as a redacted name.
fn hash_name(value: ValueRef<'_>) -> Name {
    match value {
        ValueRef::Text(text) => std::str::from_utf8(text)
            .ok()
            .and_then(|text| text.parse::<BlobHash>().ok())
            .map_or_else(
                || Name::from_value(value),
                |hash| Name::Sha256(hash.to_string()),
            ),
        _ => Name::Unavailable,
    }
}

/// Hands over each live record that refers to an unregistered object, before the
/// first of those objects is named.
fn prove_references(
    tx: &Transaction<'_>,
    request: &Request<'_>,
    proofs: &mut Proofs<'_>,
) -> Result<(), Stop> {
    for_each_row(tx, request, UNREGISTERED_TASKS, |row| {
        let rowid = row.get(0).map_err(|error| request.sql(error))?;
        let error = SqliteError::TaskCorrupt {
            task: String::new(),
            check: "blob registration",
            locator: "blob_ref",
        };
        proofs.record("tasks", rowid, &error);
        Ok(())
    })?;
    for (family, table, key) in ENTITIES {
        // A corrupt message is an ordinary result.
        if family == "message" {
            continue;
        }
        let sql = format!(
            "SELECT n.rowid, n.{key}_form FROM main.{table} n
                WHERE n.project_id = ?1 AND EXISTS (SELECT 1 FROM main.entity_blob_refs r
                    WHERE r.project_id = ?1 AND r.family = '{family}'
                        AND r.key_form = n.{key}_form AND r.entity_key = n.{key} AND NOT EXISTS
                            (SELECT 1 FROM main.blobs b
                                WHERE b.project_id = ?1 AND b.sha256 = r.sha256))"
        );
        for_each_row(tx, request, &sql, |row| {
            let rowid = row.get(0).map_err(|error| request.sql(error))?;
            let error = SqliteError::EntityCorrupt {
                family,
                form: row.get(1).map_err(|error| request.sql(error))?,
                check: "blob registration",
                locator: "blob_ref".into(),
            };
            proofs.record(table, rowid, &error);
            Ok(())
        })?;
    }
    Ok(())
}

pub(super) fn registrations(
    tx: &Transaction<'_>,
    request: &Request<'_>,
    proofs: &mut Proofs<'_>,
    findings: &mut Findings,
) -> Result<(), Stop> {
    prove_references(tx, request, proofs)?;
    for_each_row(tx, request, UNREGISTERED, |row| {
        findings.push(Finding::MissingBlobRegistration {
            blob: hash_name(column(request, row, 0)?),
        })
    })
}

pub(super) fn fold_keys(
    tx: &Transaction<'_>,
    request: &Request<'_>,
    proofs: &mut Proofs<'_>,
    findings: &mut Findings,
) -> Result<(), Stop> {
    let indexed: bool = tx
        .query_row(FOLD_INDEX, [], |row| row.get(0))
        .map_err(|error| request.sql(error))?;
    if !indexed {
        findings.push(Finding::MissingTaskFoldIndex {})?;
    }
    for_each_row(
        tx,
        request,
        // With `min`, SQLite takes `rowid` from the row that holds it.
        "SELECT min(id), rowid FROM main.tasks WHERE project_id = ?1
            GROUP BY id COLLATE NOCASE HAVING count(*) > 1 ORDER BY 1",
        |row| {
            let value = column(request, row, 0)?;
            // The record walk's predicate: an id over the inline bound or not
            // UTF-8 is one that no writer stores.
            if !matches!(value, ValueRef::Text(id)
                if id.len() <= INLINE_TEXT_MAX_BYTES && std::str::from_utf8(id).is_ok())
            {
                let rowid = row.get(1).map_err(|error| request.sql(error))?;
                proofs.record("tasks", rowid, &unreadable_task());
            }
            findings.push(Finding::DuplicateTaskFoldKey {
                task: Name::from_value(value),
            })
        },
    )
}

/// What one record's admission read established.
pub(super) enum Admitted {
    Sound,
    Invalid,
    /// An object could not be read, so the record is neither.
    Unread,
}

pub(super) fn admitted(
    request: &Request<'_>,
    read: Result<bool, SqliteError>,
) -> Result<Admitted, Stop> {
    let error = match read {
        Ok(true) => return Ok(Admitted::Sound),
        // A row of this pin that its own reader does not find.
        Ok(false) => return Ok(Admitted::Invalid),
        Err(error) => error,
    };
    // The reader that met the error has observed it (R140): observing it again
    // would count one result twice.
    let stopped = request.stopped_by(&classify(&error), Stop::ReadFailed);
    match error {
        SqliteError::TaskCorrupt { .. }
        | SqliteError::EntityCorrupt { .. }
        | SqliteError::MessageCorrupt { .. } => Ok(Admitted::Invalid),
        SqliteError::TaskAccess(_) | SqliteError::EntityAccess(_) | SqliteError::Io(_) => {
            Ok(Admitted::Unread)
        }
        _ => Err(stopped),
    }
}

/// An identity that no writer stores. The stored key stays out of the error.
fn unreadable_task() -> SqliteError {
    SqliteError::TaskCorrupt {
        task: String::new(),
        check: "identity",
        locator: "id",
    }
}

/// An identity that no writer stores proves its live record corrupt, before any
/// reader is asked (R140).
fn invalid_identity(request: &Request<'_>, error: SqliteError) -> Admitted {
    request.failure.observe(FailureSource::Tool, &error);
    Admitted::Invalid
}

/// Every task through the live admission read, then the rows of no task.
/// `Ok(false)` where a record could not be read.
pub(super) fn tasks(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    request: &Request<'_>,
    proofs: &Proofs<'_>,
    findings: &mut Findings,
) -> Result<bool, Stop> {
    let complete = task_records(tx, blobs, request, proofs, findings)?;
    let orphans = |tables: &[&str]| {
        tables
            .iter()
            .map(|table| {
                format!(
                    "SELECT task_id FROM main.{table} r WHERE r.project_id = ?1 AND NOT EXISTS
                        (SELECT 1 FROM main.tasks n WHERE n.project_id = ?1 AND n.id = r.task_id)"
                )
            })
            .collect::<Vec<_>>()
            // UNION names a task once, however many rows it left.
            .join(" UNION ")
            + " GROUP BY task_id ORDER BY task_id"
    };
    for_each_row(tx, request, &orphans(&["task_details"]), |row| {
        findings.push(Finding::OrphanTaskDetail {
            task: Name::from_value(column(request, row, 0)?),
        })
    })?;
    for_each_row(tx, request, &orphans(&["task_blob_refs"]), |row| {
        findings.push(Finding::OrphanTaskBlobRef {
            task: Name::from_value(column(request, row, 0)?),
        })
    })?;
    let members = orphans(&[
        "task_dependencies",
        "task_labels",
        "task_scopes",
        "task_attachments",
    ]);
    for_each_row(tx, request, &members, |row| {
        findings.push(Finding::OrphanMember {
            row: Name::from_value(column(request, row, 0)?),
        })
    })?;
    Ok(complete)
}

/// The task records alone, without the rows of no task.
pub(super) fn task_records(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    request: &Request<'_>,
    proofs: &Proofs<'_>,
    findings: &mut Findings,
) -> Result<bool, Stop> {
    let admission = TaskSql {
        tx,
        project: request.admitted_project,
        state: request.failure.clone(),
        source: FailureSource::Tool,
        disk: blobs,
    };
    let mut complete = true;
    let mut budget = Rows::new(request);
    let mut after = None::<i64>;
    loop {
        request.bounds.check()?;
        // Resolve the boundary in the verifier's pin. A damaged ID may be
        // oversized or invalid UTF-8, but SQLite can still order its bytes.
        let tail = "AND id > (SELECT id FROM main.tasks WHERE rowid = ?3)";
        let filter = if after.is_some() { tail } else { "" };
        let ids = format!(
            "SELECT CASE WHEN octet_length(id) <= {INLINE_TEXT_MAX_BYTES} THEN id END, rowid
                FROM main.tasks WHERE project_id = ?1 {filter} ORDER BY id LIMIT ?2"
        );
        let mut statement = tx
            .prepare_cached(&ids)
            .map_err(|error| request.sql(error))?;
        let mut rows = match after {
            Some(rowid) => {
                statement.query(params![request.admitted_project, TASK_PAGE_SIZE, rowid])
            }
            None => statement.query(params![request.admitted_project, TASK_PAGE_SIZE]),
        }
        .map_err(|error| request.sql(error))?;
        let mut count = 0;
        while let Some(row) = rows.next().map_err(|error| request.sql(error))? {
            budget.spend()?;
            let value = column(request, row, 0)?;
            let read = match value {
                ValueRef::Text(id) => std::str::from_utf8(id).ok(),
                _ => None,
            };
            let rowid = row.get(1).map_err(|error| request.sql(error))?;
            let outcome = match read {
                // Already handed over: a second read would observe it again.
                _ if proofs.holds("tasks", rowid) => Admitted::Invalid,
                Some(id) => admitted(request, admission.get(id).map(|record| record.is_some()))?,
                None => invalid_identity(request, unreadable_task()),
            };
            match outcome {
                Admitted::Sound => {}
                Admitted::Unread => complete = false,
                Admitted::Invalid => findings.push(Finding::InvalidTaskRecord {
                    task: Name::from_value(value),
                })?,
            }
            after = Some(rowid);
            count += 1;
        }
        if count < TASK_PAGE_SIZE {
            return Ok(complete);
        }
    }
}

/// Every entity and message through its family's reader, then the rows of no
/// record. `Ok(false)` where a record could not be read.
pub(super) fn entities(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    request: &Request<'_>,
    proofs: &Proofs<'_>,
    findings: &mut Findings,
) -> Result<bool, Stop> {
    let project = request.admitted_project;
    let mut complete = true;
    for (family, table, key) in ENTITIES {
        let sql = format!(
            "SELECT {key}_form, {key}, rowid FROM main.{table} WHERE project_id = ?1
                ORDER BY {key}_form, {key}"
        );
        for_each_row(tx, request, &sql, |row| {
            let form: i64 = row.get(0).map_err(|error| request.sql(error))?;
            let value = column(request, row, 1)?;
            let stored = match value {
                ValueRef::Text(stored) => std::str::from_utf8(stored).ok(),
                _ => None,
            };
            let rowid = row.get(2).map_err(|error| request.sql(error))?;
            let outcome = match stored {
                _ if proofs.holds(table, rowid) => Admitted::Invalid,
                Some(stored) => {
                    // Unlike the Task reader, these observe nothing themselves.
                    let read = entity(tx, blobs, project, family, form, stored);
                    if let Err(error) = &read {
                        request.failure.observe(FailureSource::Tool, error);
                    }
                    admitted(request, read)?
                }
                // A message's corruption stays an ordinary result.
                None if family == "message" => Admitted::Invalid,
                None => invalid_identity(
                    request,
                    SqliteError::EntityCorrupt {
                        family,
                        form,
                        check: "identity",
                        locator: "id".into(),
                    },
                ),
            };
            match outcome {
                Admitted::Sound => Ok(()),
                Admitted::Unread => {
                    complete = false;
                    Ok(())
                }
                Admitted::Invalid => findings.push(Finding::InvalidEntityRecord {
                    row: row_name(form, value),
                }),
            }
        })?;
    }
    for child in ["entity_details", "entity_blob_refs"] {
        for (family, table, key) in ENTITIES {
            let sql = format!(
                "SELECT DISTINCT r.key_form, r.entity_key FROM main.{child} r
                    WHERE r.project_id = ?1 AND r.family = '{family}' AND NOT EXISTS
                        (SELECT 1 FROM main.{table} n WHERE n.project_id = ?1
                            AND n.{key}_form = r.key_form AND n.{key} = r.entity_key)
                    ORDER BY r.key_form, r.entity_key"
            );
            for_each_row(tx, request, &sql, |row| {
                let form = row.get(0).map_err(|error| request.sql(error))?;
                let name = row_name(form, column(request, row, 1)?);
                findings.push(if child == "entity_details" {
                    Finding::OrphanEntityDetail { row: name }
                } else {
                    Finding::OrphanEntityBlobRef { row: name }
                })
            })?;
        }
    }
    let members = ["team_members", "team_tasks"]
        .map(|table| {
            format!(
                "SELECT team_id_form, team_id FROM main.{table} r WHERE r.project_id = ?1
                    AND NOT EXISTS (SELECT 1 FROM main.teams n WHERE n.project_id = ?1
                        AND n.id_form = r.team_id_form AND n.id = r.team_id)"
            )
        })
        .join(" UNION ")
        + " ORDER BY 1, 2";
    for_each_row(tx, request, &members, |row| {
        let form = row.get(0).map_err(|error| request.sql(error))?;
        findings.push(Finding::OrphanMember {
            row: row_name(form, column(request, row, 1)?),
        })
    })?;
    Ok(complete)
}

/// Whether the family's own reader admits the row.
fn entity(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    project: &str,
    family: &str,
    form: i64,
    stored: &str,
) -> Result<bool, SqliteError> {
    let native = |family| {
        agent_team_run::NativeSql::new(tx, blobs, project, 0)
            .read_stored(family, form, stored)
            .map(|_| true)
            .map_err(entity_router::native)
    };
    let scoped = |family| {
        cctg::NativeSql::new(tx, blobs, project, None, 0)
            .row(family, form, stored)
            .map(|record| record.is_some())
            .map_err(SqliteError::from)
    };
    match family {
        "agent" => native(agent_team_run::Family::Agent),
        "team" => native(agent_team_run::Family::Team),
        "run" => native(agent_team_run::Family::Run),
        "context" => scoped(cctg::Family::Context),
        "config" => scoped(cctg::Family::Config),
        "template" => scoped(cctg::Family::Template),
        "goal" => scoped(cctg::Family::Goal),
        _ => MessageReader::new(tx, project, blobs)
            .read(form, stored)
            .map(|record| record.is_some()),
    }
}

/// The size and hash of every registered object (`--blobs`). `Ok(false)` where a
/// registration itself cannot be read.
pub(super) fn blob_bytes(
    tx: &Transaction<'_>,
    blobs: &DiskBlobStore,
    request: &Request<'_>,
    findings: &mut Findings,
) -> Result<bool, Stop> {
    let mut complete = true;
    for_each_row(
        tx,
        request,
        "SELECT sha256, size FROM main.blobs WHERE project_id = ?1 ORDER BY sha256",
        |row| {
            let Some(hash) = row
                .get::<_, String>(0)
                .ok()
                .and_then(|text| text.parse::<BlobHash>().ok())
            else {
                complete = false;
                return Ok(());
            };
            let size: i64 = row.get(1).map_err(|error| request.sql(error))?;
            let name = hash.to_string();
            let Some(size) = u64::try_from(size)
                .ok()
                .filter(|size| *size <= MAX_BLOB_BYTES)
            else {
                return findings.push(Finding::BlobSizeMismatch { hash: name });
            };
            let read = blobs.read_registered(&hash, size, &mut || request.bounds.check().is_ok());
            // An interrupted read says nothing about the object.
            request.bounds.check()?;
            match read {
                Ok(Some(_)) => Ok(()),
                Ok(None) | Err(BlobError::TooLarge { .. }) => {
                    findings.push(Finding::BlobSizeMismatch { hash: name })
                }
                Err(BlobError::NotFound(_)) => findings.push(Finding::MissingBlob { hash: name }),
                Err(BlobError::Corrupt(_)) => {
                    findings.push(Finding::BlobHashMismatch { hash: name })
                }
                Err(_) => findings.push(Finding::UnreadableBlob { hash: name }),
            }
        },
    )?;
    Ok(complete)
}
