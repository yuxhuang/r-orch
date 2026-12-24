//! R100 on stored metadata alone. The entity writers read a record's texts and
//! publish them again, which takes a blob store. A restore opens none, so that it
//! neither needs nor touches a live object (R124). The few fields a closure
//! changes are edited in the stored detail and its columns. Every other field and
//! every other reference stays as it is, one to a missing object included.
//!
//! A record whose detail is itself an object cannot be edited here and is
//! refused.
use super::{Result, SqliteError, refused};
use crate::{
    blob::{BlobHash, INLINE_TEXT_MAX_BYTES},
    sqlite::{leases, task_format::codec::UniqueValue},
};
use orch_core::{
    clock::iso_from_epoch_ms,
    store::{Caller, Principal, StoreError, leases::Lease},
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::Serialize;
use serde_json::{Map, Value};

/// End every lease of every project and close its run.
pub(super) fn end_leases(tx: &Transaction<'_>, now_ms: i64) -> Result<Vec<(String, Lease)>> {
    let projects = tx
        .prepare("SELECT DISTINCT project_id FROM leases ORDER BY project_id")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mut ended = Vec::new();
    for project in projects {
        let caller = Caller {
            project,
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        };
        for lease in leases::list_leases(tx, &caller)? {
            close_run(tx, &caller, &lease, now_ms)?;
            // Not `release_lease`: a lease of another lineage ends too.
            tx.execute(
                "DELETE FROM leases WHERE project_id=?1 AND task_id=?2",
                params![caller.project, lease.task],
            )?;
            ended.push((caller.project.clone(), lease));
        }
    }
    Ok(ended)
}

/// Close the run of one lease as R41 closes a run whose process is gone. The
/// engine's `close_unit` makes the same judgement and cannot be called from this
/// crate, so a change to either is owed to both.
fn close_run(tx: &Transaction<'_>, caller: &Caller, lease: &Lease, now_ms: i64) -> Result<()> {
    let project = caller.project.as_str();
    let Some(mut run) = Stored::run(tx, project, &lease.run)? else {
        return Ok(());
    };
    if !run.is("status", &RunStatus::Preparing)? && !run.is("status", &RunStatus::Running)? {
        return Ok(());
    }
    let at = iso_from_epoch_ms(now_ms);
    // The task and agent are written only when this run still owns them.
    if run.is("task_id", &lease.task)?
        && run.is("agent_id", &lease.agent)?
        && let Some(mut task) = Stored::task(tx, project, &lease.task)?
        && let Some(mut agent) = Stored::agent(tx, project, &lease.agent)?
    {
        let newer = leases::get_agent_lease(tx, caller, &lease.agent)?.is_some_and(|held| {
            (held.run, held.lineage, held.epoch)
                != (lease.run.clone(), lease.lineage.clone(), lease.epoch)
        });
        if task.is("status", &TaskStatus::InProgress)?
            && task.is("assignee", &lease.agent)?
            && agent.is("current_task", &lease.task)?
            && !newer
        {
            task.set("status", &TaskStatus::Cancelled)?;
            task.set("updated_at", &at)?;
            let (detail, bytes, sha256) = task.encode()?;
            tx.execute(
                "UPDATE tasks SET status=?3, updated_at=?4, revision=?5
                 WHERE project_id=?1 AND id=?2",
                params![
                    project,
                    lease.task,
                    TaskStatus::Cancelled.to_string(),
                    now_ms,
                    task.next_revision()?
                ],
            )?;
            tx.execute(
                "UPDATE task_details SET detail=?3, detail_bytes=?4, detail_sha256=?5
                 WHERE project_id=?1 AND task_id=?2",
                params![project, lease.task, detail, bytes, sha256],
            )?;
            tx.execute(
                "DELETE FROM retry_blob_refs WHERE project_id=?1 AND task_id=?2",
                params![project, lease.task],
            )?;
            tx.execute(
                "DELETE FROM retry_queue WHERE project_id=?1 AND task_id=?2",
                params![project, lease.task],
            )?;

            agent.set("status", &AgentStatus::Idle)?;
            agent.detail.remove("current_task");
            let (detail, bytes, sha256) = agent.encode()?;
            tx.execute(
                "UPDATE agents SET status=?4, current_task=NULL, current_task_form=0,
                 current_task_sha256=NULL, current_task_bytes=NULL, revision=?5
                 WHERE project_id=?1 AND id_form=?2 AND id=?3",
                params![
                    project,
                    agent.form,
                    agent.key,
                    AgentStatus::Idle.to_string(),
                    agent.next_revision()?
                ],
            )?;
            tx.execute(
                "UPDATE entity_details SET detail=?4, detail_bytes=?5, detail_sha256=?6
                 WHERE project_id=?1 AND family='agent' AND key_form=?2 AND entity_key=?3",
                params![project, agent.form, agent.key, detail, bytes, sha256],
            )?;
            tx.execute(
                "DELETE FROM entity_blob_refs WHERE project_id=?1 AND family='agent'
                 AND key_form=?2 AND entity_key=?3 AND locator='/current_task'",
                params![project, agent.form, agent.key],
            )?;
        }
    }
    let error = "supervised process ended; finish requires recovery";
    run.set("status", &RunStatus::Cancelled)?;
    run.set("finished_at", &at)?;
    run.set("error", &error)?;
    run.detail.remove("error_kind");
    let (detail, bytes, sha256) = run.encode()?;
    tx.execute(
        "UPDATE runs SET status=?4, finished_at=?5, error=?6, error_form=0, error_sha256=NULL,
         error_bytes=NULL, error_kind=NULL, revision=?7
         WHERE project_id=?1 AND id_form=?2 AND id=?3",
        params![
            project,
            run.form,
            run.key,
            RunStatus::Cancelled.to_string(),
            now_ms,
            error,
            run.next_revision()?
        ],
    )?;
    tx.execute(
        "UPDATE entity_details SET detail=?4, detail_bytes=?5, detail_sha256=?6
         WHERE project_id=?1 AND family='run' AND key_form=?2 AND entity_key=?3",
        params![project, run.form, run.key, detail, bytes, sha256],
    )?;
    // A replaced error that was an object is no longer named.
    tx.execute(
        "DELETE FROM entity_blob_refs WHERE project_id=?1 AND family='run'
         AND key_form=?2 AND entity_key=?3 AND locator='/error'",
        params![project, run.form, run.key],
    )?;
    Ok(())
}

/// One task, agent or run as stored: its detail document, whose references to
/// objects stay unread, and what its row needs for an update.
struct Stored {
    form: i64,
    key: String,
    revision: i64,
    detail: Map<String, Value>,
}

/// The revision and detail columns every family's query selects, in this order,
/// followed by the row's `status`.
type Row = (
    i64,
    Option<i64>,
    Option<String>,
    Option<i64>,
    Option<String>,
    String,
);

fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}

/// How a row keys an id that may be too long to be a key.
fn key(id: &str) -> (i64, String) {
    if id.len() <= INLINE_TEXT_MAX_BYTES {
        (0, id.into())
    } else {
        (1, BlobHash::of(id.as_bytes()).to_string())
    }
}

impl Stored {
    fn task(tx: &Transaction<'_>, project: &str, id: &str) -> Result<Option<Self>> {
        let found = tx
            .query_row(
                "SELECT t.revision, d.format, d.detail, d.detail_bytes, d.detail_sha256, t.status
                 FROM tasks t LEFT JOIN task_details d
                 ON d.project_id=t.project_id AND d.task_id=t.id
                 WHERE t.project_id=?1 AND t.id=?2",
                params![project, id],
                row,
            )
            .optional()?;
        Self::open("task", id, (0, id.into()), found)
    }

    fn agent(tx: &Transaction<'_>, project: &str, id: &str) -> Result<Option<Self>> {
        let (form, stored) = key(id);
        let found = tx
            .query_row(
                "SELECT a.revision, d.format, d.detail, d.detail_bytes, d.detail_sha256, a.status
                 FROM agents a LEFT JOIN entity_details d
                 ON d.project_id=a.project_id AND d.family='agent'
                 AND d.key_form=a.id_form AND d.entity_key=a.id
                 WHERE a.project_id=?1 AND a.id_form=?2 AND a.id=?3",
                params![project, form, stored],
                row,
            )
            .optional()?;
        Self::open("agent", id, (form, stored), found)
    }

    fn run(tx: &Transaction<'_>, project: &str, id: &str) -> Result<Option<Self>> {
        let (form, stored) = key(id);
        let found = tx
            .query_row(
                "SELECT r.revision, d.format, d.detail, d.detail_bytes, d.detail_sha256, r.status
                 FROM runs r LEFT JOIN entity_details d
                 ON d.project_id=r.project_id AND d.family='run'
                 AND d.key_form=r.id_form AND d.entity_key=r.id
                 WHERE r.project_id=?1 AND r.id_form=?2 AND r.id=?3",
                params![project, form, stored],
                row,
            )
            .optional()?;
        Self::open("run", id, (form, stored), found)
    }

    /// Hold the detail to its own length and hash, its id and its row's status
    /// before anything is judged or written from it.
    fn open(
        family: &str,
        id: &str,
        (form, key): (i64, String),
        found: Option<Row>,
    ) -> Result<Option<Self>> {
        let Some((revision, format, inline, bytes, sha256, status)) = found else {
            return Ok(None);
        };
        let damaged = || refused(format!("a stored {family} record is damaged"));
        if format != Some(1) {
            return Err(damaged());
        }
        let Some(inline) = inline else {
            return Err(refused(format!(
                "a leased {family} record is stored out of line and cannot be closed"
            )));
        };
        if bytes != i64::try_from(inline.len()).ok()
            || sha256 != Some(BlobHash::of(inline.as_bytes()).to_string())
        {
            return Err(damaged());
        }
        let Ok(UniqueValue(Value::Object(detail))) = serde_json::from_str(&inline) else {
            return Err(damaged());
        };
        let stored = Self {
            form,
            key,
            revision,
            detail,
        };
        if !stored.is("id", &id)? || !stored.is("status", &status)? {
            return Err(damaged());
        }
        Ok(Some(stored))
    }

    /// Whether a field holds this value. A text stored as an object is a
    /// reference in the document and equals none.
    fn is(&self, field: &str, value: &impl Serialize) -> Result<bool> {
        Ok(self.detail.get(field) == Some(&json(value)?))
    }

    fn set(&mut self, field: &str, value: &impl Serialize) -> Result<()> {
        self.detail.insert(field.into(), json(value)?);
        Ok(())
    }

    /// The document with its length and hash. The schema refuses one too long to
    /// stay in its row.
    fn encode(&self) -> Result<(String, i64, String)> {
        let text = serde_json::to_string(&self.detail).map_err(|e| refused(e.to_string()))?;
        let bytes = i64::try_from(text.len()).map_err(|e| refused(e.to_string()))?;
        let sha256 = BlobHash::of(text.as_bytes()).to_string();
        Ok((text, bytes, sha256))
    }

    fn next_revision(&self) -> Result<i64> {
        self.revision
            .checked_add(1)
            .ok_or(SqliteError::Store(StoreError::CounterExhausted))
    }
}

fn json(value: &impl Serialize) -> Result<Value> {
    serde_json::to_value(value).map_err(|e| refused(e.to_string()))
}
