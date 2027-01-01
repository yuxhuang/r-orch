//! R100 on stored metadata alone. The entity writers read a record's texts and
//! publish them again, which takes a blob store. A restore opens none, so that it
//! neither needs nor touches a live object (R124). The few fields a closure
//! changes are edited in the stored detail and its columns. Every other field and
//! every other reference stays as it is, one to a missing object included.
//!
//! A record whose detail is itself an object cannot be edited here and is
//! refused.
//!
//! A peer attempt ends with its lease (D10). Its reservation is closed and kept,
//! its restart binding is deleted, and the history of restart sessions is left:
//! every head there is of the old lineage, so none passes `restart::active`.
use super::{Result, SqliteError, held::HeldEffect, refused};
use crate::{
    blob::{BlobHash, INLINE_TEXT_MAX_BYTES},
    sqlite::{
        leases::{
            self,
            reservation::{self, same_attempt},
            restart::{self, ExecutionIdentity},
        },
        task_format::codec::UniqueValue,
    },
};
use orch_core::{
    clock::iso_from_epoch_ms,
    process::ProcessIdentity,
    store::{Caller, Principal, StoreError, leases::Lease},
};
use orch_domain::{AgentStatus, RunStatus, TaskStatus};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// End every lease of every project and close its run.
pub(super) fn end_leases(tx: &Transaction<'_>, now_ms: i64) -> Result<Vec<(String, Lease)>> {
    check_closable(tx)?;
    let mut ended = Vec::new();
    for project in projects(tx, "SELECT DISTINCT project_id FROM leases ORDER BY 1")? {
        let caller = owner(project);
        // Read whole before any is deleted: a closure judges the others too.
        let held = leases::list_leases(tx, &caller)?;
        for lease in &held {
            close_run(tx, &caller, lease, &held, now_ms)?;
            // Not `release_lease`: a lease of another lineage ends too.
            tx.execute(
                "DELETE FROM leases WHERE project_id=?1 AND task_id=?2",
                params![caller.project, lease.task],
            )?;
            ended.push((caller.project.clone(), lease.clone()));
        }
    }
    // No attempt is left for a binding to name or a reservation to hold.
    tx.execute("DELETE FROM restart_bindings", [])?;
    tx.execute(
        "UPDATE peer_reservations SET state='closed' WHERE state<>'closed'",
        [],
    )?;
    Ok(ended)
}

/// Whether what `tx` holds can be closed, read only. Every open reservation has
/// to agree with one lease, one unfinished run and, only once it is bound, one
/// binding. Every lease has to fit its run: the run is there and has its task,
/// agent and epoch. A lease whose agent has no row has to show that its agent is
/// a peer's.
/// A backup is held to this before anything is staged, so a table that its
/// schema does not have yet holds nothing. The schema is 4 or above.
pub(super) fn check_closable(tx: &Transaction<'_>) -> Result<()> {
    let sessions = has_table(tx, "restart_sessions")?;
    if sessions {
        // A head that a start would refuse is refused before anything is written.
        restart::current_session(tx)?;
    }
    let mut reserved = BTreeSet::new();
    if has_table(tx, "peer_reservations")? {
        const OPEN: &str = "SELECT DISTINCT project_id FROM peer_reservations
            WHERE state<>'closed' ORDER BY 1";
        for project in projects(tx, OPEN)? {
            let caller = owner(project);
            let leases = leases::list_leases(tx, &caller)?;
            for (held, state) in reservation::rows(tx, &caller)? {
                if state == "closed" {
                    continue;
                }
                let differs = |what: &str| {
                    refused(format!(
                        "an open peer reservation does not match its {what}"
                    ))
                };
                let lease = leases
                    .iter()
                    .find(|lease| same_attempt(lease, &held.lease))
                    .ok_or_else(|| differs("lease"))?;
                if !unfinished_attempt(tx, &caller.project, lease)? {
                    return Err(differs("unfinished run"));
                }
                let binding = restart::read_binding(tx, &caller, &lease.task)?
                    .filter(|binding| same_attempt(&binding.lease, lease));
                let agrees = match binding {
                    None => state == "uncertain",
                    Some(binding) => {
                        state == "bound" && reservation::correlated(&held, &binding.evidence)
                    }
                };
                if !agrees {
                    return Err(differs("restart binding"));
                }
                reserved.insert((caller.project.clone(), lease.task.clone()));
            }
        }
    }
    for project in projects(tx, "SELECT DISTINCT project_id FROM leases ORDER BY 1")? {
        let caller = owner(project);
        for lease in leases::list_leases(tx, &caller)? {
            let binding = if sessions {
                restart::read_binding(tx, &caller, &lease.task)?
            } else {
                None
            };
            // One of an earlier attempt describes nothing that is live.
            let binding = binding.filter(|binding| {
                binding.lease.lineage == lease.lineage && binding.lease.epoch == lease.epoch
            });
            if binding
                .as_ref()
                .is_some_and(|binding| !same_attempt(&binding.lease, &lease))
            {
                return Err(refused(
                    "a restart binding names another run or agent than its lease",
                ));
            }
            if attempt_status(tx, &caller.project, &lease)?.is_none() {
                return Err(refused("a lease does not fit its run, attempt and epoch"));
            }
            let peer = reserved.contains(&(caller.project.clone(), lease.task.clone()))
                || binding.is_some_and(|binding| {
                    !matches!(binding.evidence, ExecutionIdentity::Local { .. })
                });
            if !peer && unfinished_without_agent(tx, &caller.project, &lease)? {
                return Err(refused(
                    "a leased run has no agent record and nothing shows that its agent is a peer's",
                ));
            }
        }
    }
    Ok(())
}

/// Read back, before the commit, that nothing of an ended attempt is left and
/// that no restart head is of the new lineage.
pub(super) fn read_back_closure(
    tx: &Transaction<'_>,
    ended: &[(String, Lease)],
    lineage: &str,
) -> Result<()> {
    let left: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM leases)
            OR EXISTS(SELECT 1 FROM restart_bindings)
            OR EXISTS(SELECT 1 FROM peer_reservations WHERE state<>'closed')
            OR EXISTS(SELECT 1 FROM restart_head h JOIN restart_sessions s
                ON s.sequence=h.session WHERE s.lineage=?1)
            OR (SELECT value FROM daemon_config WHERE key='dispatch') IS NOT 'off'",
        [lineage],
        |r| r.get(0),
    )?;
    if left {
        return Err(refused(
            "the staged database does not hold what was written for its closure",
        ));
    }
    for (project, lease) in ended {
        if let Some(run) = Stored::run(tx, project, &lease.run)?
            && (run.is("status", &RunStatus::Preparing)?
                || run.is("status", &RunStatus::Running)?)
        {
            return Err(refused("a run whose lease ended is left unfinished"));
        }
    }
    Ok(())
}

fn owner(project: String) -> Caller {
    Caller {
        project,
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

fn projects(tx: &Transaction<'_>, sql: &str) -> Result<Vec<String>> {
    Ok(tx
        .prepare(sql)?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

fn has_table(tx: &Transaction<'_>, name: &str) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
        [name],
        |r| r.get(0),
    )?)
}

/// The status of the run of this attempt, or none if no run has its id, task,
/// agent and epoch.
fn attempt_status(tx: &Transaction<'_>, project: &str, lease: &Lease) -> Result<Option<String>> {
    let ((run_form, run), (task_form, task), (agent_form, agent)) =
        (key(&lease.run), key(&lease.task), key(&lease.agent));
    Ok(tx
        .query_row(
            "SELECT status FROM runs WHERE project_id=?1 AND id_form=?2 AND id=?3
                AND task_id_form=?4 AND task_id=?5 AND agent_id_form=?6 AND agent_id=?7
                AND epoch=?8",
            params![
                project,
                run_form,
                run,
                task_form,
                task,
                agent_form,
                agent,
                i64::try_from(lease.epoch).map_err(|e| refused(e.to_string()))?,
            ],
            |r| r.get(0),
        )
        .optional()?)
}

/// Whether the run of this attempt is there and not finished.
fn unfinished_attempt(tx: &Transaction<'_>, project: &str, lease: &Lease) -> Result<bool> {
    Ok(attempt_status(tx, project, lease)?.is_some_and(|status| {
        status == RunStatus::Preparing.to_string() || status == RunStatus::Running.to_string()
    }))
}

fn unfinished_without_agent(tx: &Transaction<'_>, project: &str, lease: &Lease) -> Result<bool> {
    let ((run_form, run), (agent_form, agent)) = (key(&lease.run), key(&lease.agent));
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM runs WHERE project_id=?1 AND id_form=?2 AND id=?3
            AND status IN (?6,?7))
            AND NOT EXISTS(SELECT 1 FROM agents WHERE project_id=?1 AND id_form=?4 AND id=?5)",
        params![
            project,
            run_form,
            run,
            agent_form,
            agent,
            RunStatus::Preparing.to_string(),
            RunStatus::Running.to_string(),
        ],
        |r| r.get(0),
    )?)
}

/// Close the run of one lease as R41 closes a run whose process is gone. The
/// engine's `close_unit` and `proven_transfer`, in `orch-engine`'s
/// `orchestrator/lifecycle_v2/finish.rs`, make the same judgement and cannot be
/// called from this crate, so a change to either file is owed to both. They
/// differ in one case (R100): a leased agent with no row keeps the cancellation
/// here, where R41 writes nothing of the task.
fn close_run(
    tx: &Transaction<'_>,
    caller: &Caller,
    lease: &Lease,
    held: &[Lease],
    now_ms: i64,
) -> Result<()> {
    let project = caller.project.as_str();
    let Some(mut run) = Stored::run(tx, project, &lease.run)? else {
        return Ok(());
    };
    if !run.is("status", &RunStatus::Preparing)? && !run.is("status", &RunStatus::Running)? {
        return Ok(());
    }
    let warning = merge_warning(&run)?;
    let at = iso_from_epoch_ms(now_ms);
    // The task, its retry row and the agent are written only while this attempt
    // owns them. A task that was assigned again keeps its new assignee: it waits
    // for that agent where the transfer is proven, and is cancelled otherwise.
    if let Some(Claim {
        mut task,
        agent: original,
        transferred,
    }) = claim(tx, project, lease, held, &run, warning.is_some())?
    {
        let status = if transferred {
            TaskStatus::Todo
        } else {
            TaskStatus::Cancelled
        };
        task.set("status", &status)?;
        task.set("updated_at", &at)?;
        let (detail, bytes, sha256) = task.encode()?;
        tx.execute(
            "UPDATE tasks SET status=?3, updated_at=?4, revision=?5
             WHERE project_id=?1 AND id=?2",
            params![
                project,
                lease.task,
                status.to_string(),
                now_ms,
                task.next_revision()?
            ],
        )?;
        tx.execute(
            "UPDATE task_details SET detail=?3, detail_bytes=?4, detail_sha256=?5
             WHERE project_id=?1 AND task_id=?2",
            params![project, lease.task, detail, bytes, sha256],
        )?;
        // A transfer schedules no retry and takes none away.
        if !transferred {
            tx.execute(
                "DELETE FROM retry_blob_refs WHERE project_id=?1 AND task_id=?2",
                params![project, lease.task],
            )?;
            tx.execute(
                "DELETE FROM retry_queue WHERE project_id=?1 AND task_id=?2",
                params![project, lease.task],
            )?;
        }

        // A peer's agent has no row to free.
        if let Some(mut agent) = original {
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
    let error = warning
        .as_deref()
        .unwrap_or("supervised process ended; finish requires recovery");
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

/// What R100 would do with the run `run` of this state, read only.
pub(super) fn effect_of(tx: &Transaction<'_>, project: &str, run: &str) -> Result<HeldEffect> {
    let (form, stored) = key(run);
    let status: Option<String> = tx
        .query_row(
            "SELECT status FROM runs WHERE project_id=?1 AND id_form=?2 AND id=?3",
            params![project, form, stored],
            |r| r.get(0),
        )
        .optional()?;
    let Some(status) = status else {
        return Ok(HeldEffect::Absent);
    };
    let held = leases::list_leases(tx, &owner(project.into()))?;
    let lease = held.iter().find(|lease| lease.run == run);
    if status != RunStatus::Preparing.to_string() && status != RunStatus::Running.to_string() {
        return Ok(HeldEffect::Finished {
            lease_ends: lease.is_some(),
        });
    }
    let Some(lease) = lease else {
        return Ok(HeldEffect::Unleased);
    };
    let Some(record) = Stored::run(tx, project, run)? else {
        return Ok(HeldEffect::Absent);
    };
    let warned = merge_warning(&record)?.is_some();
    Ok(match claim(tx, project, lease, &held, &record, warned)? {
        None => HeldEffect::RunCancelled,
        Some(claim) if claim.transferred => HeldEffect::TaskReturned {
            task: lease.task.clone(),
        },
        Some(_) => HeldEffect::TaskCancelled {
            task: lease.task.clone(),
        },
    })
}

/// Restores end all leases and stamp a new lineage. Historical process fields
/// alone therefore never establish authority to signal.
pub(super) fn stop_authority(connection: &Connection, project: &str) -> Result<BTreeSet<String>> {
    let mut statement = connection.prepare(
        "SELECT run_id FROM leases
         JOIN daemon_config ON daemon_config.key='lineage' AND daemon_config.value=leases.lineage
         WHERE project_id=?1 AND state='active' AND worker_id='local_worker'",
    )?;
    Ok(statement
        .query_map([project], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// Whether the run's document records the same process as `identity`, which was
/// read from its row. A process is signalled only when both do.
pub(super) fn records_process(
    connection: &Connection,
    project: &str,
    run: &str,
    identity: &ProcessIdentity,
) -> Result<bool> {
    let Some(record) = Stored::run(connection, project, run)? else {
        return Ok(false);
    };
    Ok(record.is("pid", &identity.pid)? && record.is("process_start", &identity.start.as_str())?)
}

/// The warning that a running run keeps through its closure.
fn merge_warning(run: &Stored) -> Result<Option<String>> {
    let warning = run
        .detail
        .get("error")
        .and_then(Value::as_str)
        .filter(|error| error.starts_with(orch_domain::Run::MERGE_STARTED_PREFIX));
    Ok(if run.is("status", &RunStatus::Running)? {
        warning.map(str::to_owned)
    } else {
        None
    })
}

/// What an unfinished run still owns of its lease's task.
struct Claim {
    task: Stored,
    /// `None` for a peer's agent, which has no row.
    agent: Option<Stored>,
    transferred: bool,
}

fn claim(
    tx: &Transaction<'_>,
    project: &str,
    lease: &Lease,
    held: &[Lease],
    run: &Stored,
    warned: bool,
) -> Result<Option<Claim>> {
    if run.is("task_id", &lease.task)?
        && run.is("agent_id", &lease.agent)?
        && let Some(task) = Stored::task(tx, project, &lease.task)?
        && task.is("status", &TaskStatus::InProgress)?
        && let Some(agent) = owned_agent(tx, project, lease, held)?
    {
        // A transfer needs the original agent's own row to show the pair.
        let transferred =
            !warned && agent.is_some() && proven_transfer(tx, project, lease, run, &task)?;
        return Ok(Some(Claim {
            task,
            agent,
            transferred,
        }));
    }
    Ok(None)
}

/// Whether the run of `lease` owns its task, and if so the agent row to free.
/// It does while that row names the task and the agent holds no other lease,
/// which would be a newer claim. A peer's agent has no row to show either, so
/// its task is taken as owned: `Some(None)`.
fn owned_agent(
    tx: &Transaction<'_>,
    project: &str,
    lease: &Lease,
    held: &[Lease],
) -> Result<Option<Option<Stored>>> {
    let Some(agent) = Stored::agent(tx, project, &lease.agent)? else {
        return Ok(Some(None));
    };
    let claimed_again = held
        .iter()
        .any(|other| other.agent == lease.agent && other.task != lease.task);
    Ok((agent.is("current_task", &lease.task)? && !claimed_again).then_some(Some(agent)))
}

/// Whether a transfer of an owned task is proven (R41, "Proven assignment
/// transfer exception"): the lease is of this lineage, the task is on the run's
/// attempt, and the assignee names exactly one agent, by ID or by name, that is
/// not the original. The engine's `proven_transfer`, in
/// `orchestrator/lifecycle_v2/finish.rs`, reads the assignee the same way.
fn proven_transfer(
    tx: &Transaction<'_>,
    project: &str,
    lease: &Lease,
    run: &Stored,
    task: &Stored,
) -> Result<bool> {
    let Some(assignee) = task
        .detail
        .get("assignee")
        .and_then(Value::as_str)
        .filter(|assignee| !assignee.is_empty() && *assignee != lease.agent)
    else {
        return Ok(false);
    };
    let attempt = task.detail.get("attempts");
    if attempt.is_none()
        || attempt != run.detail.get("attempt")
        || lease.lineage != leases::lineage(tx)?
    {
        return Ok(false);
    }
    // Two rows are enough to tell one agent from several.
    let named = tx
        .prepare(
            "SELECT id_form, id FROM agents WHERE project_id=?1
             AND ((id_form=0 AND id=?2) OR (name_form=0 AND name=?2)) LIMIT 2",
        )?
        .query_map(params![project, assignee], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(matches!(named.as_slice(), [only] if *only != key(&lease.agent)))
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

    fn run(tx: &Connection, project: &str, id: &str) -> Result<Option<Self>> {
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
