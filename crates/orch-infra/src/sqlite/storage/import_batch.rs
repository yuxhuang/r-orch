//! Native import batches and private state checkpoints; no project cutover.
use super::*;
#[cfg(test)]
mod position_work_tests;
use crate::sqlite::statement_cache::CompiledQuery as _;
pub(super) mod progress_bounds;
use crate::import::ImportBatch;
use orch_core::store::{Principal, UnitOfWork};
use rusqlite::{OptionalExtension, params};

fn catalogue_error(error: crate::import::memory::CatalogueError) -> StoreError {
    match error {
        // The original typed failure is latched in the shared Budget. Preserve
        // the port's existing bounded public message without an error string.
        crate::import::memory::CatalogueError::Memory(_) => {
            backend("SQLite storage operation failed")
        }
        crate::import::memory::CatalogueError::Duplicate => {
            backend("duplicate authenticated inventory key")
        }
        crate::import::memory::CatalogueError::InvalidKey => {
            backend("invalid authenticated inventory key")
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    legacy_files: Option<Vec<crate::import::completion::LegacyPin>>,
    source: String,
    status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_inventory: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task_rank: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task: Option<TaskStage>,
}
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TaskStage {
    id: String,
    sha256: String,
    source: crate::import::TaskSource,
    position: u64,
    phase: String,
    next: u64,
    encoding: String,
}
impl ImportProgress {
    fn parse(value: Option<&str>, source: &str) -> store::Result<Self> {
        let progress: Self = match value {
            Some(value) => {
                progress_bounds::validate(value, source).map_err(backend)?;
                serde_json::from_str(value).map_err(|_| backend("invalid import progress"))?
            }
            None => Self {
                legacy_files: None,
                source: source.into(),
                status: "unfinished".into(),
                version: None,
                task_inventory: None,
                task_rank: None,
                task: None,
            },
        };
        if progress.source != source
            || progress.status != "unfinished"
            || !matches!(progress.version, None | Some(1))
            || (progress.version.is_none()
                && (progress.task.is_some()
                    || progress.task_inventory.is_some()
                    || progress.task_rank.is_some()))
            || (progress.version == Some(1)
                && (progress.task_inventory.as_ref().is_none_or(|hash| {
                    hash.len() != 64
                        || !hash
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                }) || progress
                    .task_rank
                    .is_none_or(|rank| rank == 0 || rank > i64::MAX as u64)))
            || progress.task.as_ref().is_some_and(|stage| {
                Some(stage.position) != progress.task_rank
                    || Some(&stage.source.inventory) != progress.task_inventory.as_ref()
            })
        {
            return Err(backend(
                "import destination belongs to another source, format or completed project",
            ));
        }
        Ok(progress)
    }
    fn encode(&self) -> store::Result<String> {
        serde_json::to_string(self).map_err(|_| backend("cannot encode import progress"))
    }
}

/// The one admitted Task value and its compiled physical plan, held while that
/// Task is mid-stage. Both are immutable, so every queued stage shares them.
struct ActiveTask {
    row: Arc<crate::import::ImportRow>,
    plan: Arc<super::super::task_sql::writes::CompiledTaskStage>,
    /// Admission for this Task's source, plan and codec overlap. Shared into every
    /// queued closure, so a dropped waiter cannot release it while work retains data.
    charge: Arc<crate::import::memory::Reservation>,
}

/// Source-based working envelope for one admitted Task (not an RSS measurement):
/// its serialised size dominates every string and sequence, and 128 bytes per
/// serialised byte cover the retained value, the compiled rows and their slots,
/// the cold check's clones and the codec detail while they coexist. Fixed headers
/// and metadata have a separate 64 KiB allowance.
/// The storage owner's serialization/plan/codec envelope. Callers predicting
/// staged import overlap use this same checked calculation, never a private copy.
pub fn import_working_bytes(serialized: u64) -> Option<u64> {
    serialized.checked_mul(128)?.checked_add(65_536)
}

fn task_envelope(entity: &Entity, own_window: bool) -> store::Result<u64> {
    match entity {
        Entity::Task(task) => (if own_window {
            super::super::import_integrity::task_codec_bytes(task)
        } else {
            super::super::import_integrity::task_codec_bytes_with_window(task, false)
        })
        .ok_or_else(|| backend("Task memory size overflow")),
        _ => Err(backend("Task staging requires a Task")),
    }
}

/// Task import authority confined to one storage owner, source and locked
/// invocation. It cannot be cloned or rebuilt from a checkpoint: the caller
/// holds both offline locks, so it may trust what it observed at `begin` and what
/// the writer confirmed since. Resume is a new invocation and begins cold. A
/// failed or unknown outcome destroys the authority and the import stops.
pub struct ImportTaskSession {
    owner: Arc<Owner>,
    caller: Caller,
    source: String,
    active: Option<ActiveTask>,
    valid: bool,
    _reservation: Arc<crate::import::memory::Reservation>,
}

impl SqliteStorage {
    /// Cold observation of the retained Tasks: project accounting runs here once
    /// per invocation, instead of once per staged Task.
    pub async fn begin_import_tasks(
        &self,
        caller: Caller,
        source: String,
    ) -> store::Result<(WriteAttempt, Option<ImportTaskSession>)> {
        if !matches!(caller.principal, Principal::Owner { .. })
            || !std::path::Path::new(&source).is_absolute()
        {
            return Err(backend("Task import requires owner and absolute source"));
        }
        // Reserve before allocating the session; the queued closure shares the
        // guard, so it outlives a dropped waiter.
        let held = Arc::new(
            self.owner
                .shared
                .memory
                .budget()
                .reserve(
                    crate::import::memory::Mechanism::Orch,
                    (std::mem::size_of::<ImportTaskSession>()
                        + 4 * (source.len() + caller.project.len() + 256))
                        as u64,
                )
                .map_err(|_| backend("import memory budget exhausted"))?,
        );
        let queued_hold = held.clone();
        let input = source.clone();
        let attempt = self
            .retained_write(caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let _queued_hold = queued_hold;
                let project = unit.caller().project.clone();
                let key = format!("import:{project}");
                let value: Option<String> = unit
                    .tx
                    .compiled_row(
                        "SELECT value FROM daemon_config WHERE key=?1",
                        [&key],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(|_| backend("Task checkpoint query failed"))?;
                let progress = ImportProgress::parse(value.as_deref(), &input)?;
                crate::import::work::add(crate::import::work::Counter::ColdTransitions, 1);
                if !unit
                    .task_parents_accounted(&project, progress.task.is_some())
                    .map_err(|_| backend("Task accounting query failed"))?
                {
                    return Err(backend("unaccounted Task parents; staging refused"));
                }
                Ok(())
            }))
            .await?;
        let session = (attempt.outcome == crate::sqlite::WriteOutcome::Committed
            && attempt.result.is_ok())
        .then(|| ImportTaskSession {
            owner: self.owner.clone(),
            caller,
            source,
            active: None,
            valid: true,
            _reservation: held,
        });
        Ok((attempt, session))
    }

    /// Validate one complete fixed point on a single writer snapshot. Only one
    /// source row is live at a time; the selected Task envelope follows that row.
    /// A failed receipt invalidates the invocation's authority just as a step does.
    pub async fn validate_import_source_in_session(
        &self,
        session: &mut ImportTaskSession,
        prepared: Arc<crate::import::preflight::PreparedImport>,
    ) -> store::Result<WriteAttempt> {
        if !session.valid
            || session.active.is_some()
            || !Arc::ptr_eq(&session.owner, &self.owner)
            || !prepared.belongs_to(&session.source, self.owner.shared.memory.budget())
        {
            session.valid = false;
            return Err(backend("invalid locked Task validation session"));
        }
        session.valid = false;
        let source = session.source.clone();
        let queued_hold = session._reservation.clone();
        let budget = self.owner.shared.memory.budget().clone();
        let attempt = self
            .retained_write(session.caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let _queued_hold = queued_hold;
                let plan = prepared.state_plan();
                let status = unit.state_checkpoint(&source, &plan)?;
                for index in 0..prepared.row_count() {
                    // A load reads source files and holds no physical read buffer: the
                    // lease's capacity is off the ledger for it and back before the row
                    // is staged beside it.
                    let loaded = match &_import_read {
                        Some(lease) => lease.without_capacity(|| prepared.load_row(index))?,
                        None => prepared.load_row(index),
                    };
                    let row = loaded
                        .map_err(|_| backend("source changed during fixed-point validation"))?;
                    let recovered_target = if plan
                        .group_for(&row.entity)
                        .is_some_and(|group| group < status.groups)
                    {
                        let target = plan.target(&row.entity);
                        (target != row.entity).then_some(target)
                    } else {
                        None
                    };
                    if let Some(target) = recovered_target {
                        unit.verify_state_entity(&row, &target, true)?;
                    } else if matches!(row.entity, Entity::Task(_)) {
                        let _row_charge = budget
                            .reserve(
                                crate::import::memory::Mechanism::Orch,
                                task_envelope(&row.entity, import_window.is_none())?,
                            )
                            .map_err(|_| backend("import memory budget exhausted"))?;
                        unit.stage_import_task_checked(
                            source.clone(),
                            Arc::new(row),
                            true,
                            true,
                            None,
                        )?;
                    } else {
                        unit.apply_import_batch(
                            ImportBatch {
                                source: source.clone(),
                                rows: vec![row],
                            },
                            true,
                        )?;
                    }
                }
                Ok(())
            }))
            .await?;
        session.valid =
            attempt.outcome == crate::sqlite::WriteOutcome::Committed && attempt.result.is_ok();
        Ok(attempt)
    }

    /// Start one Task. `check_only` is always a cold comparison against the
    /// retained rows and never retains the value. A write retains the one
    /// admitted value and its plan until the Task seals or an outcome is unknown.
    pub async fn stage_import_task_in_session(
        &self,
        session: &mut ImportTaskSession,
        row: crate::import::ImportRow,
        check_only: bool,
    ) -> store::Result<(WriteAttempt, bool)> {
        self.owner.shared.require_import_physical()?;
        if session.active.is_some() {
            session.valid = false;
            return Err(backend("Task session already has an unsealed Task"));
        }
        // Reserve the envelope before the value is retained or compiled. A refusal
        // here leaves the session usable, since nothing was written.
        let charge = Arc::new(
            self.owner
                .shared
                .memory
                .budget()
                .reserve(
                    crate::import::memory::Mechanism::Orch,
                    task_envelope(&row.entity, self.owner.shared.import_read_window.is_none())?,
                )
                .map_err(|_| backend("import memory budget exhausted"))?,
        );
        let row = Arc::new(row);
        let (attempt, sealed, plan) = self
            .stage_session_step(session, row.clone(), check_only, None, charge.clone())
            .await?;
        session.active = match plan {
            Some(plan)
                if !check_only
                    && !sealed
                    && attempt.outcome == crate::sqlite::WriteOutcome::Committed
                    && attempt.result.is_ok() =>
            {
                Some(ActiveTask { row, plan, charge })
            }
            _ => None,
        };
        Ok((attempt, sealed))
    }

    /// Continue the unsealed Task started by this session. The caller supplies no
    /// replacement value or ordinal, and the committed prefix is not read again.
    pub async fn continue_import_task_in_session(
        &self,
        session: &mut ImportTaskSession,
    ) -> store::Result<(WriteAttempt, bool)> {
        self.owner.shared.require_import_physical()?;
        let Some(active) = session.active.take() else {
            session.valid = false;
            return Err(backend("Task session has no unsealed Task"));
        };
        let (attempt, sealed, plan) = self
            .stage_session_step(
                session,
                active.row.clone(),
                false,
                Some(active.plan),
                active.charge.clone(),
            )
            .await?;
        session.active = match plan {
            Some(plan)
                if !sealed
                    && attempt.outcome == crate::sqlite::WriteOutcome::Committed
                    && attempt.result.is_ok() =>
            {
                Some(ActiveTask {
                    row: active.row,
                    plan,
                    charge: active.charge,
                })
            }
            _ => None,
        };
        Ok((attempt, sealed))
    }

    async fn stage_session_step(
        &self,
        session: &mut ImportTaskSession,
        row: Arc<crate::import::ImportRow>,
        check_only: bool,
        trusted: Option<Arc<super::super::task_sql::writes::CompiledTaskStage>>,
        charge: Arc<crate::import::memory::Reservation>,
    ) -> store::Result<(
        WriteAttempt,
        bool,
        Option<Arc<super::super::task_sql::writes::CompiledTaskStage>>,
    )> {
        if !session.valid || !Arc::ptr_eq(&session.owner, &self.owner) {
            return Err(backend("invalid locked Task session"));
        }
        // Valid again only after the writer's receipt confirms this step.
        session.valid = false;
        let receipt = Arc::new(Mutex::new(None));
        let slot = receipt.clone();
        let source = session.source.clone();
        let queued_base = session._reservation.clone();
        let attempt = self
            .retained_write(session.caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let _queued_base = queued_base;
                let _queued_charge = charge;
                let step =
                    unit.stage_import_task_checked(source, row, check_only, true, trusted)?;
                *slot.lock().map_err(|_| backend("Task receipt lock"))? = Some(step);
                Ok(())
            }))
            .await?;
        session.valid =
            attempt.outcome == crate::sqlite::WriteOutcome::Committed && attempt.result.is_ok();
        let step = receipt
            .lock()
            .map_err(|_| backend("Task receipt lock"))?
            .take();
        match step {
            Some((sealed, plan)) if session.valid => Ok((attempt, sealed, plan)),
            _ if session.valid => Err(backend("missing Task receipt")),
            _ => Ok((attempt, false, None)),
        }
    }
}

impl SqliteStorage {
    /// One bounded initial Task step. The offline caller keeps both locks,
    /// retains its bounded verified source, rechecks confined identities between
    /// steps, rebuilds from checked bytes on restart, and drains this receipt. `sealed` is meaningful only after known commit.
    pub async fn stage_import_task(
        &self,
        caller: Caller,
        source: String,
        row: crate::import::ImportRow,
        check_only: bool,
    ) -> store::Result<(WriteAttempt, bool)> {
        self.owner.shared.require_import_physical()?;
        if !matches!(caller.principal, Principal::Owner { .. })
            || !std::path::Path::new(&source).is_absolute()
            || row.source_sha256.len() != 64
            || !row
                .source_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(backend("invalid Task import owner, source or hash"));
        }
        let sealed = Arc::new(AtomicBool::new(false));
        let result = sealed.clone();
        let attempt = self
            .retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let complete = unit.stage_import_task(source, row, check_only)?;
                result.store(complete, Ordering::Release);
                Ok(())
            }))
            .await?;
        Ok((attempt, sealed.load(Ordering::Acquire)))
    }
}
impl Unit<'_, '_> {
    fn stage_import_task(
        &mut self,
        source: String,
        row: crate::import::ImportRow,
        check_only: bool,
    ) -> store::Result<bool> {
        self.stage_import_task_checked(source, Arc::new(row), check_only, false, None)
            .map(|(sealed, _)| sealed)
    }
    /// `session` means the caller observed project accounting at `begin` and has
    /// confirmed every write since; direct callers pass false and stay cold.
    fn stage_import_task_checked(
        &mut self,
        source: String,
        row: Arc<crate::import::ImportRow>,
        check_only: bool,
        session: bool,
        trusted: Option<Arc<super::super::task_sql::writes::CompiledTaskStage>>,
    ) -> store::Result<(
        bool,
        Option<Arc<super::super::task_sql::writes::CompiledTaskStage>>,
    )> {
        if !matches!(self.caller().principal, Principal::Owner { .. })
            || !std::path::Path::new(&source).is_absolute()
            || row.source_sha256.len() != 64
            || !row
                .source_sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(backend("invalid Task import owner, source or hash"));
        }
        port(self.ensure_committable())?;
        let result: Result<(
            bool,
            Option<Arc<super::super::task_sql::writes::CompiledTaskStage>>,
        )> = (|| {
            let Entity::Task(task) = &row.entity else {
                return Err(backend("Task stage requires a Task").into());
            };
            let pin = row
                .task_source
                .as_ref()
                .ok_or_else(|| backend("Task stage requires verified confined provenance"))?;
            if row.run.is_some() || pin.rank == 0 {
                return Err(backend("invalid Task staging metadata").into());
            }
            let project = self.caller().project.clone();
            let key = format!("import:{project}");
            let previous: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [&key],
                    |r| progress_bounds::row(r, 0, &source),
                )
                .optional()?;
            let mut progress = ImportProgress::parse(previous.as_deref(), &source)?;
            if let (Some(digest), Some(rank)) = (&progress.task_inventory, progress.task_rank)
                && ((pin.rank == rank && digest != &pin.inventory)
                    || (!check_only
                        && pin.rank > rank
                        && (pin.rank != rank + 1 || digest != &pin.previous_inventory)))
            {
                return Err(backend("Task source identity, size, hash or order changed").into());
            }
            if let Some(stage) = &progress.task
                && stage.id == task.id
                && (stage.sha256 != row.source_sha256
                    || stage.source != *pin
                    || stage.position != pin.rank
                    || stage.phase != "projections")
            {
                return Err(backend("Task staging cursor provenance differs").into());
            }
            if !session && !self.task_parents_accounted(&project, progress.task.is_some())? {
                return Err(backend("unaccounted Task parents; staging refused").into());
            }
            let manifest: Option<String> = self.tx.compiled_row("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity='task' AND entity_id=?2",params![project,task.id],|row| row.get(0)).optional()?;
            if let Some(hash) = manifest {
                if progress
                    .task
                    .as_ref()
                    .is_some_and(|stage| stage.id == task.id)
                    || hash != row.source_sha256
                {
                    return Err(backend("sealed Task provenance differs").into());
                }
                self.router
                    .stage_import_task(task, pin.rank, None, None, true, None)?;
                let same = matches!(
                    self.router.import_task_strict(&task.id)?,
                    Some(store::Record { entity: Entity::Task(stored), revision, position })
                        if *stored == **task && revision == Revision::ONE && position == pin.rank
                );
                if !same {
                    return Err(backend("sealed Task payload or bootstrap differs").into());
                }
                return Ok((true, None));
            }
            if !check_only
                && progress
                    .task
                    .as_ref()
                    .is_some_and(|stage| stage.id != task.id)
            {
                return Err(backend("another Task has an active staging cursor").into());
            }
            let active = progress.task.as_ref().filter(|stage| stage.id == task.id);
            let before = self.tx.total_changes();
            let (next, encoding, sealed, compiled) = self.router.stage_import_task(
                task,
                pin.rank,
                active.map(|stage| stage.next),
                active.map(|stage| stage.encoding.as_str()),
                check_only,
                trusted,
            )?;
            if check_only {
                return Ok((false, None));
            }
            progress.version = Some(1);
            progress.task_inventory = Some(pin.inventory.clone());
            progress.task_rank = Some(pin.rank);
            progress.task = if sealed {
                None
            } else {
                Some(TaskStage {
                    id: task.id.clone(),
                    sha256: row.source_sha256.clone(),
                    source: pin.clone(),
                    position: pin.rank,
                    phase: "projections".into(),
                    next,
                    encoding,
                })
            };
            if sealed {
                // stage_import_task performed strict ordinary hydration on this
                // same transaction before we record and expose a sealed original.
                self.tx.execute("INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) VALUES(?1,'task',?2,?3,?4)",params![project,task.id,row.source_sha256,self.now])?;
            }
            self.tx.execute("INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1) ON CONFLICT(key) DO UPDATE SET value=excluded.value,revision=daemon_config.revision+1",params![key,progress.encode()?])?;
            let changes = self.tx.total_changes() - before;
            if changes > 1000 {
                return Err(backend("Task staging exceeded physical transaction bound").into());
            }
            tracing::debug!(
                physical_mutations = changes,
                sealed,
                "bounded Task import step"
            );
            Ok((sealed, (!sealed).then_some(compiled)))
        })();
        self.observed(result)
    }
    /// Every Task parent has a manifest row, except the one active staged Task.
    fn task_parents_accounted(&self, project: &str, active: bool) -> rusqlite::Result<bool> {
        crate::import::work::add(crate::import::work::Counter::AccountingScans, 1);
        self.tx.compiled_row(
            "SELECT (SELECT count(*) FROM tasks WHERE project_id=?1)=(SELECT count(*) FROM import_manifest WHERE project_id=?1 AND entity='task')+?2",
            params![project, i64::from(active)],
            |row| row.get(0),
        )
    }
}

impl SqliteStorage {
    /// Validate the complete checked source against every retained entity before
    /// admitting new rows. Missing files and changed native rows cannot be hidden
    /// by processing a newly added name first. This transaction changes no rows.
    pub async fn check_import_source(
        &self,
        caller: Caller,
        source: String,
        inventory: crate::import::ImportInventory,
    ) -> store::Result<WriteAttempt> {
        if !matches!(caller.principal, Principal::Owner { .. })
            || !std::path::Path::new(&source).is_absolute()
        {
            return Err(backend("import requires an owner and absolute source"));
        }
        let inventory = crate::import::AdmittedImportInventory::build(
            self.owner.shared.memory.budget(),
            inventory.iter(),
        )
        .map_err(catalogue_error)?;
        self.check_import_source_with_inventory(caller, source, inventory)
            .await
    }

    /// Selected immutable inventory; its charge follows the queued closure and receipt.
    pub async fn check_import_source_with_inventory(
        &self,
        caller: Caller,
        source: String,
        inventory: crate::import::AdmittedImportInventory,
    ) -> store::Result<WriteAttempt> {
        if !inventory.uses_budget(self.owner.shared.memory.budget()) {
            return Err(backend("inventory belongs to another import invocation"));
        }

        if !matches!(caller.principal, Principal::Owner { .. })
            || !std::path::Path::new(&source).is_absolute()
        {
            return Err(backend("import requires an owner and absolute source"));
        }
        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                unit.check_import_source(&source, inventory.as_catalogue())
            }))
            .await
    }

    /// Commit native entities, source hashes and unfinished progress together.
    /// This method never marks an import complete or publishes a project pointer.
    /// The offline caller owns the legacy/data guards, preflight, disk floor and
    /// cancellation flag; it must await this method before releasing those guards.
    /// An error or unknown outcome is not permission to replay an admitted batch.
    pub async fn import_batch(
        &self,
        caller: Caller,
        batch: ImportBatch,
    ) -> store::Result<WriteAttempt> {
        self.submit_import_batch(caller, batch, false).await
    }

    /// Validate retained native values before any new row is admitted on resume.
    /// Unseen rows are checked again by the eventual writing transaction.
    pub async fn validate_import_batch(
        &self,
        caller: Caller,
        batch: ImportBatch,
    ) -> store::Result<WriteAttempt> {
        self.submit_import_batch(caller, batch, true).await
    }

    async fn submit_import_batch(
        &self,
        caller: Caller,
        batch: ImportBatch,
        check_only: bool,
    ) -> store::Result<WriteAttempt> {
        if !matches!(caller.principal, Principal::Owner { .. }) {
            return Err(backend("import requires an owner"));
        }
        if batch.rows.is_empty() || batch.rows.len() > 1000 {
            return Err(backend("import batch must contain 1 to 1000 entities"));
        }
        if !std::path::Path::new(&batch.source).is_absolute() {
            return Err(backend("import source must be absolute"));
        }
        for row in &batch.rows {
            self.owner.shared.check_import_entity(&row.entity)?;
            if row.source_sha256.len() != 64
                || !row
                    .source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(backend("import source hash must be lowercase SHA-256"));
            }
        }
        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                unit.apply_import_batch(batch, check_only)
            }))
            .await
    }
}

impl Unit<'_, '_> {
    /// Ordinary Task reads intentionally refuse unfinished projects. Only this
    /// locked import composition uses strict unpublished hydration; no caller
    /// flag can bypass the public read barrier.
    fn import_get(&self, kind: EntityKind, id: &str) -> store::Result<Option<store::Record>> {
        port(self.ensure_committable())?;
        if kind == EntityKind::Task {
            self.router.port(self.router.import_task_strict(id))
        } else {
            self.get(kind, id)
        }
    }

    /// Task leaf for the intact state-group composition. The
    /// caller retains the offline locks, rechecks the confined source and owns
    /// the Run/Agent/retry/checkpoint work in this same transaction. `reserved`
    /// includes every other physical mutation in that group. No public port or
    /// independently committing recovery operation is introduced here.
    pub(super) fn recover_import_task(
        &mut self,
        source: &str,
        row: &crate::import::ImportRow,
        source_position: u64,
        target: &orch_domain::Task,
        reserved: u64,
    ) -> store::Result<store::Record> {
        port(self.ensure_committable())?;
        let result: Result<store::Record> = (|| {
            if !matches!(self.caller().principal, Principal::Owner { .. }) {
                return Err(backend("import recovery requires an owner").into());
            }
            let Entity::Task(original) = &row.entity else {
                return Err(backend("import Task recovery requires a source Task").into());
            };
            if row.run.is_some() || !std::path::Path::new(source).is_absolute() {
                return Err(backend("invalid import Task source metadata").into());
            }
            let project = &self.caller().project;
            let progress: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [format!("import:{project}")],
                    |r| progress_bounds::row(r, 0, source),
                )
                .optional()?;
            let parsed = ImportProgress::parse(progress.as_deref(), source)?;
            if progress.is_none() || parsed.task.is_some() {
                return Err(
                    backend("import Task recovery requires sealed unfinished source").into(),
                );
            }
            let manifest: Option<String> = self.tx.compiled_row(
                "SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity='task' AND entity_id=?2",
                params![project, original.id], |r| r.get(0),
            ).optional()?;
            if manifest.as_ref() != Some(&row.source_sha256) {
                return Err(backend("import Task recovery source provenance differs").into());
            }
            let position = i64::try_from(source_position)
                .ok()
                .filter(|p| *p > 0)
                .ok_or_else(|| backend("invalid imported Task source position"))?;
            let landing = (original.status == orch_domain::TaskStatus::Done).then_some("skipped");
            let bootstrap: Option<bool> = self.tx.compiled_row(
                "SELECT coalesce(revision=1 AND position=?3 AND created_by_kind='owner' AND created_by_run_id IS NULL AND landing_state IS ?4,0) FROM tasks WHERE project_id=?1 AND id=?2",
                params![project, original.id, position, landing], |r| r.get(0),
            ).optional()?;
            if bootstrap != Some(true) {
                return Err(backend("import Task recovery bootstrap differs").into());
            }
            let watermark: Option<i64> = self
                .tx
                .compiled_row(
                    "SELECT value FROM counters WHERE project_id=?1 AND name='position:task'",
                    [project],
                    |r| r.get(0),
                )
                .optional()?;
            let highest: i64 = self.tx.compiled_row(
                "SELECT coalesce(max(position),0) FROM tasks WHERE project_id=?1",
                [project],
                |r| r.get(0),
            )?;
            if watermark.is_none_or(|value| value < highest || value < position) {
                return Err(backend("import Task recovery position watermark differs").into());
            }
            self.router
                .recover_import_task(original, target, Revision::ONE, reserved)
        })();
        self.observed(result)
    }

    fn check_import_source(
        &mut self,
        source: &str,
        inventory: &crate::import::ImportInventory,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            let project = self.caller().project.clone();
            let expected_key = format!("import:{project}");

            let mut progress = self.tx.compiled_prepare(
                "SELECT key,value FROM daemon_config WHERE key LIKE 'import:%'",
            )?;
            let rows = progress.query_map([], |r| {
                let key = r
                    .get_ref(0)?
                    .as_str()
                    .map_err(|_| rusqlite::Error::InvalidQuery)?;
                if key.len() > expected_key.len() {
                    return Err(rusqlite::Error::InvalidQuery);
                }
                Ok((key.to_owned(), progress_bounds::row(r, 1, source)?))
            })?;
            for row in rows {
                let (key, value) = row?;
                let parsed = ImportProgress::parse(Some(&value), source)?;
                if let Some(stage) = &parsed.task
                    && inventory
                        .get_key(&(EntityKind::Task, stage.id.as_str()))
                        .is_none_or(|(hash, position)| {
                            hash != &stage.sha256 || *position != Some(stage.position)
                        })
                {
                    return Err(backend("staged Task source missing or reordered").into());
                }
                if key != expected_key {
                    return Err(backend(
                        "import destination belongs to another source or is complete",
                    )
                    .into());
                }
            }
            let mut manifest = self.tx.compiled_prepare(
                "SELECT entity,entity_id,source_sha256 FROM import_manifest WHERE project_id=?1",
            )?;
            let rows = manifest.query_map([&project], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            for row in rows {
                let (family, id, hash) = row?;
                let kind = match family.as_str() {
                    "task" => EntityKind::Task,
                    "agent" => EntityKind::Agent,
                    "goal" => EntityKind::Goal,
                    "team" => EntityKind::Team,
                    "run" => EntityKind::Run,
                    "message" => EntityKind::Message,
                    "context" => EntityKind::Context,
                    "config" => EntityKind::Config,
                    "template" => EntityKind::Template,
                    // Verified against its exact state checkpoint before writes.
                    "state" | "state_task" | "state_run" | "state_agent" | "assume_stopped" => {
                        continue;
                    }
                    _ => return Err(backend("unsupported retained import family").into()),
                };
                let Some((expected_hash, position)) = inventory.get_key(&(kind, id.as_str()))
                else {
                    return Err(
                        backend("imported source changed or is missing; resume refused").into(),
                    );
                };
                if expected_hash != &hash {
                    return Err(
                        backend("imported source changed or is missing; resume refused").into(),
                    );
                }
                let native = self
                    .import_get(kind, &id)?
                    .ok_or_else(|| backend("imported native entity is missing; resume refused"))?;
                if position.is_some_and(|position| position != native.position) {
                    return Err(
                        backend("imported source or native order changed; resume refused").into(),
                    );
                }
            }
            Ok(())
        })();
        self.observed(result)
    }

    fn apply_import_batch(&mut self, batch: ImportBatch, check_only: bool) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            let project = self.caller().project.clone();
            let key = format!("import:{project}");

            let prior: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [&key],
                    |r| progress_bounds::row(r, 0, &batch.source),
                )
                .optional()?;
            let progress = ImportProgress::parse(prior.as_deref(), &batch.source)?;
            if progress.task.is_some() && !check_only {
                return Err(
                    backend("import destination belongs to another source or is complete").into(),
                );
            }
            let before = self.tx.total_changes();
            for row in batch.rows {
                let family = match row.entity.kind() {
                    EntityKind::Task => "task",
                    EntityKind::Agent => "agent",
                    EntityKind::Goal => "goal",
                    EntityKind::Team => "team",
                    EntityKind::Run => "run",
                    EntityKind::Message => "message",
                    EntityKind::Context => "context",
                    EntityKind::Config => "config",
                    EntityKind::Template => "template",
                };
                let id = row.entity.id().to_owned();
                let previous: Option<String> = self.tx.compiled_row(
                    "SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity=?2 AND entity_id=?3",
                    params![project, family, id], |r| r.get(0)).optional()?;
                let run = match (&row.entity, &row.run) {
                    (Entity::Run(run), Some(metadata)) => {
                        if metadata.number == 0
                            || metadata.number >= i64::MAX as u64
                            || metadata.position == 0
                            || metadata.position > i64::MAX as u64
                            || metadata.attempt.is_some_and(|n| n != run.attempt)
                        {
                            return Err(backend("invalid imported Run bootstrap").into());
                        }
                        Some((run.as_ref(), metadata, self.import_run_watermarks(run)?))
                    }
                    (Entity::Run(_), None) | (_, Some(_)) => {
                        return Err(backend("missing or misplaced Run bootstrap").into());
                    }
                    (_, None) => None,
                };
                if let Some(hash) = previous {
                    let native = self.import_get(row.entity.kind(), &id)?;
                    if hash != row.source_sha256
                        || native
                            .is_none_or(|r| r.entity != row.entity || r.revision != Revision::ONE)
                    {
                        return Err(backend(
                            "imported source or native entity changed; resume refused",
                        )
                        .into());
                    }
                    if let Some((run, metadata, _)) = &run {
                        self.check_import_run(run, metadata)?;
                    }
                    continue;
                }
                if let Some((run, metadata, _)) = &run {
                    if self.get(EntityKind::Run, &run.id)?.is_some() {
                        return Err(backend(
                            "native Run exists without import provenance; resume refused",
                        )
                        .into());
                    }
                    let collision: bool = self.tx.compiled_row(
                        RUN_POSITION_TAKEN_SQL,
                        params![project, metadata.position as i64],
                        |r| r.get(0),
                    )?;
                    if collision {
                        return Err(
                            backend("native Run position conflicts with source order").into()
                        );
                    }
                }
                if check_only {
                    continue;
                }
                // The native codec, quartet, watermarks and manifest share the
                // writer transaction; no lease or finish service participates.
                let watermarks = run.map(|(_, _, watermarks)| watermarks);
                // Native create returns the original owned entity. Bootstrap
                // borrows it and the row metadata without copying either.
                if let (Entity::Run(run), Some(metadata), Some(watermarks)) =
                    (self.create(row.entity)?.entity, row.run, watermarks)
                {
                    self.bootstrap_import_run(&run, &metadata, watermarks)?;
                }
                self.tx.execute("INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) VALUES(?1,?2,?3,?4,?5)", params![project,family,id,row.source_sha256,self.now])?;
            }
            if check_only {
                return Ok(());
            }
            if self.tx.total_changes() != before {
                self.tx.execute("INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1) ON CONFLICT(key) DO UPDATE SET value=excluded.value,revision=daemon_config.revision+1", params![key,progress.encode()?])?;
            }
            Ok(())
        })();
        self.observed(result)
    }
}

// All identities use the codec's form discriminator. Allocation names themselves
// come from NativeSql so the importer cannot create a parallel counter namespace.
fn import_key(id: &str) -> (i64, String) {
    if id.len() <= crate::blob::INLINE_TEXT_MAX_BYTES {
        (0, id.to_owned())
    } else {
        (1, crate::blob::BlobHash::of(id.as_bytes()).to_string())
    }
}
/// One Task's native Run history: whether any Run carries a run number, then the
/// highest run number, attempt number and epoch. Each column is its own scalar
/// subquery answered by one index descent (`runs_seq`, `runs_attempt`,
/// `runs_epoch`), so the work does not grow with the Task's imported history.
/// A single combined aggregate would read every one of the Task's rows. Legacy
/// Runs carry no tuple (all NULL) and count for nothing, as `count(run_no)` did.
const RUN_HISTORY_SQL: &str = "SELECT EXISTS(SELECT 1 FROM runs WHERE project_id=?1 AND task_id_form=?2 AND task_id=?3 AND run_no IS NOT NULL),coalesce((SELECT max(run_no) FROM runs WHERE project_id=?1 AND task_id_form=?2 AND task_id=?3),0),coalesce((SELECT max(attempt_no) FROM runs WHERE project_id=?1 AND task_id_form=?2 AND task_id=?3),0),coalesce((SELECT max(epoch) FROM runs WHERE project_id=?1 AND task_id_form=?2 AND task_id=?3),0)";
/// Whether a source position is already taken, answered from `runs_by_position`.
const RUN_POSITION_TAKEN_SQL: &str =
    "SELECT EXISTS(SELECT 1 FROM runs WHERE project_id=?1 AND position=?2)";
struct RunWatermarks {
    run: (String, i64),
    attempt: (String, i64),
    next_epoch: i64,
    position: i64,
}
impl Unit<'_, '_> {
    fn import_run_watermarks(&self, run: &orch_domain::Run) -> Result<RunWatermarks> {
        use crate::sqlite::agent_team_run::NativeSql;
        let project = &self.caller().project;
        let (form, task) = import_key(&run.task_id);
        let highest_position: Option<i64> = self.tx.compiled_row(
            "SELECT max(position) FROM runs WHERE project_id=?1",
            [project],
            |r| r.get(0),
        )?;
        let position: Option<i64> = self
            .tx
            .compiled_row(
                "SELECT value FROM counters WHERE project_id=?1 AND name='position:run'",
                [project],
                |r| r.get(0),
            )
            .optional()?;
        match position {
            None if highest_position.is_some() => {
                return Err(SqliteError::CounterMissing {
                    project: project.clone(),
                    name: "position:run",
                });
            }
            Some(value) if value < 0 => {
                return Err(SqliteError::CounterNegative {
                    project: project.clone(),
                    name: "position:run",
                    value,
                });
            }
            Some(value) if highest_position.is_some_and(|highest| value < highest) => {
                return Err(SqliteError::CounterBehind {
                    project: project.clone(),
                    name: "position:run",
                    value,
                });
            }
            _ => (),
        }
        let (history, highest_run, highest_attempt, highest_epoch): (i64, i64, i64, i64) = self
            .tx
            .compiled_row(RUN_HISTORY_SQL, params![project, form, task], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?;
        let counter = |kind: &'static str, highest| -> Result<(String, i64)> {
            let name = NativeSql::allocation_key(&run.task_id, kind);
            let value: Option<i64> = self
                .tx
                .compiled_row(
                    "SELECT value FROM counters WHERE project_id=?1 AND name=?2",
                    params![project, name],
                    |r| r.get(0),
                )
                .optional()?;
            match value {
                None if history > 0 => {
                    return Err(SqliteError::CounterMissing {
                        project: project.clone(),
                        name: kind,
                    });
                }
                Some(value) if value < 0 => {
                    return Err(SqliteError::CounterNegative {
                        project: project.clone(),
                        name: kind,
                        value,
                    });
                }
                Some(value) if value < highest => {
                    return Err(SqliteError::CounterBehind {
                        project: project.clone(),
                        name: kind,
                        value,
                    });
                }
                _ => (),
            }
            Ok((name, value.unwrap_or(0)))
        };
        let run_counter = counter("run_no", highest_run)?;
        let attempt_counter = counter("attempt_no", highest_attempt)?;
        let epoch: Option<i64> = self
            .tx
            .compiled_row(
                "SELECT next_epoch FROM task_epochs WHERE project_id=?1 AND task_id=?2",
                params![project, run.task_id],
                |r| r.get(0),
            )
            .optional()?;
        if (history > 0 && epoch.is_none()) || epoch.is_some_and(|v| v < 1 || v <= highest_epoch) {
            return Err(SqliteError::LeaseCorrupt(
                "import task epoch watermark is missing, invalid or behind Run history".into(),
            ));
        }
        Ok(RunWatermarks {
            run: run_counter,
            attempt: attempt_counter,
            next_epoch: epoch.unwrap_or(1),
            position: position.unwrap_or(0),
        })
    }
    fn check_import_run(
        &self,
        run: &orch_domain::Run,
        metadata: &crate::import::ImportRun,
    ) -> Result<()> {
        let (form, id) = import_key(&run.id);
        let matches: bool = self.tx.compiled_row(
            "SELECT coalesce(run_no=?4 AND epoch=?4 AND counted=?5 AND attempt_no IS ?6 AND branch IS ?7 AND position=?8 AND tokens_input IS NULL AND tokens_output IS NULL AND tokens_reasoning IS NULL AND tokens_cache_read IS NULL AND tokens_cache_write IS NULL AND model IS NULL AND adapter_version IS NULL AND worker_id IS NULL AND goal_id IS NULL AND base_sha IS NULL AND head_sha IS NULL AND head_verified_at IS NULL AND push_window_until IS NULL AND events_pruned_at IS NULL AND events_pruned_count IS NULL,0) FROM runs WHERE project_id=?1 AND id_form=?2 AND id=?3",
            params![self.caller().project, form, id, metadata.number as i64, i64::from(metadata.attempt.is_some()), metadata.attempt.map(i64::from), metadata.branch, metadata.position as i64], |r| r.get(0))?;
        if !matches {
            return Err(backend("imported Run metadata changed; resume refused").into());
        }
        Ok(())
    }
    fn bootstrap_import_run(
        &self,
        run: &orch_domain::Run,
        metadata: &crate::import::ImportRun,
        prior: RunWatermarks,
    ) -> Result<()> {
        #[cfg(test)]
        run_tests::observe_bootstrap(run, metadata);
        let (form, id) = import_key(&run.id);
        let project = &self.caller().project;
        self.tx.execute("UPDATE runs SET run_no=?4,counted=?5,epoch=?4,attempt_no=?6,branch=?7,position=?8 WHERE project_id=?1 AND id_form=?2 AND id=?3",
            params![project,form,id,metadata.number as i64,i64::from(metadata.attempt.is_some()),metadata.attempt.map(i64::from),metadata.branch,metadata.position as i64])?;
        // Native create allocated a temporary end position. Import keeps the
        // source's position and the greater retained last-issued watermark.
        self.tx.execute(
            "UPDATE counters SET value=?2 WHERE project_id=?1 AND name='position:run'",
            params![project, prior.position.max(metadata.position as i64)],
        )?;
        for (name, value) in [
            (prior.run.0, prior.run.1.max(metadata.number as i64)),
            (
                prior.attempt.0,
                prior
                    .attempt
                    .1
                    .max(metadata.attempt.map(i64::from).unwrap_or(0)),
            ),
        ] {
            self.tx.execute("INSERT INTO counters(project_id,name,value) VALUES(?1,?2,?3) ON CONFLICT(project_id,name) DO UPDATE SET value=excluded.value",params![project,name,value])?;
        }
        let next = prior.next_epoch.max(metadata.number as i64 + 1);
        self.tx.execute("INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES(?1,?2,?3) ON CONFLICT(project_id,task_id) DO UPDATE SET next_epoch=excluded.next_epoch",params![project,run.task_id,next])?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use crate::import::{ImportBatch, ImportRow};
    use orch_core::store::{Principal, Storage};

    fn caller() -> Caller {
        Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        }
    }
    fn row(name: &str, hash: char) -> ImportRow {
        ImportRow {
            _custody: None,
            entity: Entity::Template(store::TemplateEntry {
                name: name.into(),
                body: "synthetic body".into(),
            }),
            source_sha256: hash.to_string().repeat(64),
            run: None,
            task_source: None,
        }
    }
    fn batch(rows: Vec<ImportRow>) -> ImportBatch {
        ImportBatch {
            source: "/synthetic/source".into(),
            rows,
        }
    }
    fn manifest_count(data: &DataDir) -> i64 {
        rusqlite::Connection::open_with_flags(
            data.database_path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
        .query_row("SELECT count(*) FROM import_manifest", [], |r| r.get(0))
        .unwrap()
    }
    #[tokio::test]
    async fn entity_manifest_and_unfinished_state_commit_and_resume_together() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let first = storage
            .import_batch(caller(), batch(vec![row("", 'a')]))
            .await
            .unwrap();
        first.result.unwrap();
        assert_eq!(first.outcome, super::super::super::WriteOutcome::Committed);
        assert_eq!(manifest_count(&data), 1);
        let view = storage.read(caller()).await.unwrap();
        let record = view.get(EntityKind::Template, "").await.unwrap().unwrap();
        assert_eq!(record.revision, Revision::ONE);
        drop(view);
        storage
            .import_batch(caller(), batch(vec![row("", 'a')]))
            .await
            .unwrap()
            .result
            .unwrap();
        assert_eq!(manifest_count(&data), 1);
        let conn = rusqlite::Connection::open_with_flags(
            data.database_path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let progress: String = conn
            .query_row(
                "SELECT value FROM daemon_config WHERE key='import:synthetic'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&progress).unwrap()["status"],
            "unfinished"
        );
        drop(conn);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn changed_hash_rolls_back_other_entities_and_manifests() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        storage
            .import_batch(caller(), batch(vec![row("existing", 'a')]))
            .await
            .unwrap()
            .result
            .unwrap();
        let failed = storage
            .import_batch(
                caller(),
                batch(vec![row("rolled-back", 'b'), row("existing", 'c')]),
            )
            .await
            .unwrap();
        assert!(failed.result.is_err());
        assert_eq!(
            failed.outcome,
            super::super::super::WriteOutcome::RolledBack
        );
        let view = storage.read(caller()).await.unwrap();
        assert!(
            view.get(EntityKind::Template, "rolled-back")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(manifest_count(&data), 1);
        drop(view);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn failed_first_batch_leaves_no_entities_manifests_or_progress() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let failed = storage
            .import_batch(
                caller(),
                batch(vec![row("duplicate", 'a'), row("duplicate", 'b')]),
            )
            .await
            .unwrap();
        assert!(failed.result.is_err());
        assert_eq!(
            failed.outcome,
            super::super::super::WriteOutcome::RolledBack
        );
        let view = storage.read(caller()).await.unwrap();
        assert!(
            view.get(EntityKind::Template, "duplicate")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(manifest_count(&data), 0);
        let conn = rusqlite::Connection::open_with_flags(
            data.database_path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT count(*) FROM daemon_config WHERE key='import:synthetic'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
        drop(conn);
        drop(view);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn nonowners_and_invalid_batches_are_refused_before_admission() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let mut worker = caller();
        worker.principal = Principal::Worker {
            identity: "local_worker".into(),
        };
        assert!(
            storage
                .import_batch(worker, batch(vec![row("denied", 'a')]))
                .await
                .is_err()
        );
        assert!(storage.import_batch(caller(), batch(vec![])).await.is_err());
        assert!(
            storage
                .import_batch(caller(), batch(vec![row("bad-hash", 'z')]))
                .await
                .is_err()
        );
        assert!(
            storage
                .import_batch(caller(), batch(vec![row("too-many", 'a'); 1001]))
                .await
                .is_err()
        );
        let mut relative = batch(vec![row("relative", 'a')]);
        relative.source = "relative".into();
        assert!(storage.import_batch(caller(), relative).await.is_err());
        assert_eq!(manifest_count(&data), 0);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn another_source_cannot_resume_into_the_destination() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        storage
            .import_batch(caller(), batch(vec![row("first", 'a')]))
            .await
            .unwrap()
            .result
            .unwrap();
        let mut other = batch(vec![row("second", 'b')]);
        other.source = "/synthetic/other".into();
        assert!(
            storage
                .import_batch(caller(), other)
                .await
                .unwrap()
                .result
                .is_err()
        );
        assert_eq!(manifest_count(&data), 1);
        storage.close().await.unwrap();
    }
    #[tokio::test]
    async fn source_inventory_checks_family_hash_missing_rows_and_retained_order() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let mut task = orch_core::test_support::make_task();
        task.id = "synthetic_task".into();
        task.created_at = "2025-01-01T00:00:00.000Z".into();
        task.updated_at = task.created_at.clone();
        let task_row = ImportRow {
            _custody: None,
            entity: Entity::Task(Box::new(task)),
            source_sha256: "a".repeat(64),
            run: None,
            task_source: None,
        };
        storage
            .import_batch(caller(), batch(vec![task_row.clone()]))
            .await
            .unwrap()
            .result
            .unwrap();
        let source = "/synthetic/source".to_owned();
        let inventory = crate::import::ImportInventory::from([(
            (EntityKind::Task, "synthetic_task".into()),
            ("a".repeat(64), Some(1)),
        )]);
        storage
            .check_import_source(caller(), source.clone(), inventory.clone())
            .await
            .unwrap()
            .result
            .unwrap();
        let mut changed = inventory.clone();
        changed.values_mut().next().unwrap().1 = Some(2);
        let refused = storage
            .check_import_source(caller(), source.clone(), changed)
            .await
            .unwrap();
        assert!(refused.result.is_err());
        assert_eq!(
            refused.outcome,
            super::super::super::WriteOutcome::RolledBack
        );
        assert!(
            storage
                .check_import_source(caller(), source.clone(), Default::default())
                .await
                .unwrap()
                .result
                .is_err()
        );
        let mut changed = inventory;
        changed.values_mut().next().unwrap().0 = "b".repeat(64);
        assert!(
            storage
                .check_import_source(caller(), source, changed)
                .await
                .unwrap()
                .result
                .is_err()
        );
        assert_eq!(manifest_count(&data), 1);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn prewrite_validation_detects_native_drift_and_never_creates_unseen_rows() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let retained = row("retained", 'a');
        storage
            .import_batch(caller(), batch(vec![retained.clone()]))
            .await
            .unwrap()
            .result
            .unwrap();
        storage
            .validate_import_batch(caller(), batch(vec![row("unseen", 'b'), retained.clone()]))
            .await
            .unwrap()
            .result
            .unwrap();
        assert_eq!(manifest_count(&data), 1);
        let mut drift = retained;
        if let Entity::Template(template) = &mut drift.entity {
            template.body.push_str("changed");
        }
        let refused = storage
            .validate_import_batch(caller(), batch(vec![row("unseen", 'b'), drift]))
            .await
            .unwrap();
        assert!(refused.result.is_err());
        assert_eq!(
            refused.outcome,
            super::super::super::WriteOutcome::RolledBack
        );
        let view = storage.read(caller()).await.unwrap();
        assert!(
            view.get(EntityKind::Template, "unseen")
                .await
                .unwrap()
                .is_none()
        );
        drop(view);
        assert_eq!(manifest_count(&data), 1);
        storage.close().await.unwrap();
    }
}

#[cfg(test)]
mod team_tests {
    use super::*;
    use crate::data_dir::{DataDir, Holder, LockKind};
    use crate::import::{ImportRow, preflight};
    use crate::sqlite::{
        ReadPool, Synchronous,
        agent_team_run::{Family, NativeSql},
    };
    use orch_core::store::Principal;

    #[tokio::test]
    async fn prepared_team_large_description_survives_fresh_t11_read_only_native_reader() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let dir = source.join(".orchestry/teams");
        std::fs::create_dir_all(&dir).unwrap();
        let description = "é\nsynthetic ".repeat(7000);
        assert!(description.len() > 65536);
        let team: orch_domain::Team = serde_json::from_value(serde_json::json!({
            "id":"t","name":"synthetic","description":description,
            "status":"active","members":[],"task_pool":["absent","absent"],
            "lead_agent_id":"absent","created_at":"opaque","updated_at":"opaque",
            "config":{"auto_claim":false}
        }))
        .unwrap();
        std::fs::write(dir.join("t.yml"), serde_yaml_ng::to_string(&team).unwrap()).unwrap();
        let prepared = Arc::new(
            preflight::prepare(
                source.clone(),
                preflight::Options::default(),
                Arc::new(preflight::SystemProbe),
            )
            .await
            .unwrap(),
        );
        assert!(!prepared.report.refused());
        assert!(
            prepared
                .inventory()
                .contains_key(&(EntityKind::Team, "t".into()))
        );
        let row: ImportRow = tokio::task::spawn_blocking(move || prepared.load_row(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.entity, Entity::Team(Box::new(team.clone())));
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("destination"),
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "test".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        storage
            .import_batch(
                Caller {
                    project: "synthetic".into(),
                    principal: Principal::Owner {
                        identity: "test".into(),
                    },
                },
                ImportBatch {
                    source: source.to_string_lossy().into_owned(),
                    rows: vec![row],
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
        storage.close().await.unwrap();
        drop(storage);
        // Fresh connections are opened read-only, with no writer or migration.
        let pool = ReadPool::open(&data, Synchronous::Normal, 1).unwrap();
        let disk = crate::blob::DiskBlobStore::open(data.root()).unwrap();
        let record = pool
            .read(
                std::time::Instant::now() + std::time::Duration::from_secs(5),
                |tx| {
                    assert!(tx.execute("UPDATE teams SET status='paused'", []).is_err());
                    NativeSql::new(tx, &disk, "synthetic", 0)
                        .get(Family::Team, "t")
                        .map_err(crate::sqlite::entity_router::native)
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(record.entity, Entity::Team(Box::new(team)));
        assert_eq!(record.position, 1);
        assert_eq!(record.revision, Revision::ONE);
    }
}

#[cfg(test)]
mod run_tests {
    use super::*;
    use crate::import::{ImportRow, ImportRun, preflight};
    use crate::sqlite::agent_team_run::{Family, NativeSql};
    use orch_core::store::leases::{ClaimedRunOutcome, LeaseWrite};

    thread_local! {
        static BOOTSTRAP_INPUT: std::cell::Cell<Option<(usize, usize, usize)>> = const { std::cell::Cell::new(None) };
    }

    pub(super) fn observe_bootstrap(run: &orch_domain::Run, metadata: &ImportRun) {
        if let Some(expected) = BOOTSTRAP_INPUT.take() {
            assert_eq!(
                (
                    run as *const _ as usize,
                    run.prompt.as_ptr() as usize,
                    metadata.branch.as_ref().unwrap().as_ptr() as usize
                ),
                expected,
                "bootstrap must borrow the original row allocations",
            );
        }
    }

    #[tokio::test]
    async fn bootstrap_keeps_original_run_and_metadata_allocations() {
        let (_root, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        let mut row = run(7, Some(3));
        if let Entity::Run(run) = &mut row.entity {
            run.prompt = "synthetic original prompt ".repeat(4000);
        }
        row.run.as_mut().unwrap().branch = Some("synthetic branch ".repeat(5000));
        storage
            .retained_write(caller(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let Entity::Run(run) = &row.entity else {
                    unreachable!()
                };
                BOOTSTRAP_INPUT.set(Some((
                    run.as_ref() as *const _ as usize,
                    run.prompt.as_ptr() as usize,
                    row.run.as_ref().unwrap().branch.as_ref().unwrap().as_ptr() as usize,
                )));
                let result = unit.apply_import_batch(batch(vec![row]), false);
                assert!(
                    BOOTSTRAP_INPUT.take().is_none(),
                    "bootstrap observation must run"
                );
                result
            }))
            .await
            .unwrap()
            .result
            .unwrap();
        storage.close().await.unwrap();
    }

    fn caller() -> Caller {
        Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        }
    }
    fn run(number: u64, attempt: Option<u32>) -> ImportRow {
        let mut value = orch_core::test_support::make_run();
        value.id = format!("run_{number}");
        value.attempt = attempt.unwrap_or(0);
        ImportRow {
            _custody: None,
            entity: Entity::Run(Box::new(value)),
            source_sha256: "a".repeat(64),
            task_source: None,
            run: Some(ImportRun {
                number,
                position: number,
                attempt,
                branch: None,
            }),
        }
    }
    fn batch(rows: Vec<ImportRow>) -> ImportBatch {
        ImportBatch {
            source: "/synthetic/source".into(),
            rows,
        }
    }
    fn observe(data: &DataDir) -> rusqlite::Connection {
        rusqlite::Connection::open_with_flags(
            data.database_path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    }
    fn count(conn: &rusqlite::Connection, table: &str) -> i64 {
        conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }
    #[tokio::test]
    async fn prepared_runs_reopen_through_native_reader_with_complete_large_payloads() {
        let (root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let source = root.path().join("source");
        let dir = source.join(".orchestry/runs");
        std::fs::create_dir_all(&dir).unwrap();
        let mut expected = Vec::new();
        for (index, tokens) in [
            None,
            Some(orch_domain::TokenUsage::default()),
            Some(orch_domain::TokenUsage {
                input: u64::MAX,
                output: 3,
                reasoning: 2,
                total: u64::MAX,
                cache_read: 1,
                cache_write: u64::MAX,
            }),
        ]
        .into_iter()
        .enumerate()
        {
            let mut value = orch_core::test_support::make_run();
            value.id = format!("run_{index}");
            value.attempt = 0;
            if index == 2 {
                value.task_id = "task-".repeat(14000);
                value.agent_id = "agent-".repeat(12000);
            }
            value.status = orch_domain::RunStatus::Succeeded;
            value.started_at = [
                "opaque",
                "2026-01-01T01:00:00.1234567891+01:00",
                "2026-01-01T00:00:00.1234567892Z",
            ][index]
                .into();
            value.finished_at = Some("original finished text".into());
            value.prompt = "é\nexact prompt".repeat(6000);
            value.error = Some("錯誤\n".repeat(10000));
            value.workspace_path = "/never/enter/\"".repeat(6000);
            value.pid = Some(123);
            value.tokens = tokens;
            let mut json = serde_json::to_value(&value).unwrap();
            json["process_start"] = serde_json::json!({"untrusted":123});
            std::fs::write(
                dir.join(format!("{}.json", value.id)),
                serde_json::to_vec(&json).unwrap(),
            )
            .unwrap();
            expected.push(value);
        }
        let prepared = Arc::new(
            preflight::prepare(
                source.clone(),
                preflight::Options::default(),
                Arc::new(preflight::SystemProbe),
            )
            .await
            .unwrap(),
        );
        assert!(!prepared.report.refused());
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        for index in 0..expected.len() {
            let input = prepared.clone();
            let row = tokio::task::spawn_blocking(move || input.load_row(index))
                .await
                .unwrap()
                .unwrap();
            storage
                .import_batch(
                    caller(),
                    ImportBatch {
                        source: source.to_string_lossy().into_owned(),
                        rows: vec![row],
                    },
                )
                .await
                .unwrap()
                .result
                .unwrap();
        }
        storage.close().await.unwrap();
        drop(storage);
        let disk = crate::blob::DiskBlobStore::open(data.root()).unwrap();
        let pool = ReadPool::open(&data, Synchronous::Normal, 1).unwrap();
        for (index, value) in expected.into_iter().enumerate() {
            let record = pool
                .read(Instant::now() + Duration::from_secs(5), |tx| {
                    assert!(tx.execute("UPDATE runs SET status='failed'", []).is_err());
                    NativeSql::new(tx, &disk, "synthetic", 0)
                        .get(Family::Run, &value.id)
                        .map_err(crate::sqlite::entity_router::native)
                })
                .unwrap()
                .unwrap();
            assert_eq!(record.entity, Entity::Run(Box::new(value)));
            assert_eq!(record.position, index as u64 + 1);
            assert_eq!(record.revision, Revision::ONE);
        }
        let conn = observe(&data);
        assert_eq!(count(&conn, "runs"), 3);
        let totals: Vec<Option<i64>> = conn
            .prepare("SELECT tokens_total FROM runs ORDER BY position")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(totals, vec![None, Some(0), None]);
        assert_eq!(conn.query_row("SELECT count(*) FROM runs WHERE tokens_input IS NULL AND tokens_output IS NULL AND tokens_reasoning IS NULL AND tokens_cache_read IS NULL AND tokens_cache_write IS NULL AND model IS NULL AND adapter_version IS NULL AND error_form=1",[],|r|r.get::<_,i64>(0)).unwrap(),3);
        assert!(count(&conn, "entity_blob_refs") >= 9);
        assert_eq!(count(&conn, "leases"), 0);
        assert_eq!(count(&conn, "intents"), 0);
    }

    #[tokio::test]
    async fn imported_independent_watermarks_feed_the_actual_next_claim() {
        for retained in [false, true] {
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let initial = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            initial.close().await.unwrap();
            let conn = rusqlite::Connection::open(data.database_path()).unwrap();
            if retained {
                for (name, value) in [
                    (NativeSql::allocation_key("tsk_test1", "run_no"), 20),
                    (NativeSql::allocation_key("tsk_test1", "attempt_no"), 30),
                    ("position:run".into(), 40),
                ] {
                    conn.execute(
                        "INSERT INTO counters(project_id,name,value) VALUES('synthetic',?1,?2)",
                        params![name, value],
                    )
                    .unwrap();
                }
                conn.execute("INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES('synthetic','tsk_test1',50)",[]).unwrap();
                // Deleted-task allocation remains untouched as well.
                conn.execute("INSERT INTO counters VALUES('synthetic','claimed_run:run_no:0:64656c65746564',88)",[]).unwrap();
            }
            drop(conn);
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            let mut repeated = run(2, None);
            if let Entity::Run(run) = &mut repeated.entity {
                run.attempt = 0;
            }
            storage
                .import_batch(
                    caller(),
                    batch(vec![run(3, Some(3)), run(1, Some(0)), repeated]),
                )
                .await
                .unwrap()
                .result
                .unwrap();
            let inventory = crate::import::ImportInventory::from_iter((1..=3).map(|n| {
                (
                    (EntityKind::Run, format!("run_{n}")),
                    ("a".repeat(64), Some(n)),
                )
            }));
            storage
                .check_import_source(caller(), "/synthetic/source".into(), inventory)
                .await
                .unwrap()
                .result
                .unwrap();
            storage
                .validate_import_batch(
                    caller(),
                    batch(vec![run(1, Some(0)), run(2, None), run(3, Some(3))]),
                )
                .await
                .unwrap()
                .result
                .unwrap();
            let conn = observe(&data);
            assert_eq!(count(&conn, "leases"), 0);
            assert_eq!(count(&conn, "intents"), 0);
            drop(conn);
            let mut fresh = orch_core::test_support::make_run();
            fresh.id = "fresh".into();
            let attempt = storage
                .retained_write(caller(), store::Lane::Entities, None)
                .attempt_unit(Box::new(move |unit| {
                    let ClaimedRunOutcome::Granted { lease, record } =
                        unit.allocate_claimed_run(fresh, 0)?
                    else {
                        panic!("held")
                    };
                    assert_eq!(lease.epoch, if retained { 50 } else { 4 });
                    assert_eq!(record.position, if retained { 41 } else { 4 });
                    Ok(())
                }))
                .await
                .unwrap();
            attempt.result.unwrap();
            let conn = observe(&data);
            let tuple: (i64, i64, i64) = conn
                .query_row(
                    "SELECT run_no,attempt_no,epoch FROM runs WHERE id='fresh'",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .unwrap();
            assert_eq!(tuple, if retained { (21, 31, 50) } else { (4, 4, 4) });
            if retained {
                assert_eq!(conn.query_row("SELECT value FROM counters WHERE name='claimed_run:run_no:0:64656c65746564'",[],|r|r.get::<_,i64>(0)).unwrap(),88);
            }
            drop(conn);
            storage.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn late_manifest_failure_rolls_back_native_tuple_references_and_all_watermarks() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let initial = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        initial.close().await.unwrap();
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        conn.execute_batch("CREATE TRIGGER late_import BEFORE INSERT ON import_manifest WHEN NEW.entity_id='run_3' BEGIN SELECT RAISE(ABORT,'synthetic late manifest'); END;").unwrap();
        drop(conn);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        storage
            .import_batch(caller(), batch(vec![run(1, Some(0))]))
            .await
            .unwrap()
            .result
            .unwrap();
        let mut big = run(2, Some(2));
        if let Entity::Run(value) = &mut big.entity {
            value.prompt = "é".repeat(40000);
        }
        let failed = storage
            .import_batch(caller(), batch(vec![big, run(3, Some(3))]))
            .await
            .unwrap();
        assert!(failed.result.is_err());
        assert_eq!(failed.outcome, crate::sqlite::WriteOutcome::RolledBack);
        let conn = observe(&data);
        assert_eq!(count(&conn, "runs"), 1);
        assert_eq!(count(&conn, "import_manifest"), 1);
        assert_eq!(
            conn.query_row("SELECT max(value) FROM counters", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row("SELECT next_epoch FROM task_epochs", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            2
        );
        assert_eq!(count(&conn, "leases"), 0);
        let hashes: i64 = conn
            .query_row(
                "SELECT count(*) FROM entity_blob_refs WHERE entity_key='run_2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hashes, 0);
        drop(conn);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn full_task_forms_and_projects_have_independent_bootstrap_namespaces() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let indirect = "t".repeat(65537);
        let literal = crate::blob::BlobHash::of(indirect.as_bytes()).to_string();
        for project in ["synthetic", "other"] {
            for (index, task) in [&indirect, &literal].into_iter().enumerate() {
                let mut row = run(1, Some(0));
                if let Entity::Run(run) = &mut row.entity {
                    run.task_id = task.clone();
                    run.id = format!("run_{index}");
                }
                row.run.as_mut().unwrap().position = index as u64 + 1;
                let mut owner = caller();
                owner.project = project.into();
                storage
                    .import_batch(owner, batch(vec![row]))
                    .await
                    .unwrap()
                    .result
                    .unwrap();
            }
        }
        let conn = observe(&data);
        assert_eq!(count(&conn, "runs"), 4);
        assert_eq!(count(&conn, "task_epochs"), 4);
        for project in ["synthetic", "other"] {
            let keys:Vec<(i64,String,i64)>=conn.prepare("SELECT task_id_form,task_id,run_no FROM runs WHERE project_id=?1 ORDER BY task_id_form").unwrap().query_map([project],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap().collect::<rusqlite::Result<_>>().unwrap();
            assert_eq!(keys, vec![(0, literal.clone(), 1), (1, literal.clone(), 1)]);
            for task in [&indirect, &literal] {
                for kind in ["run_no", "attempt_no"] {
                    let name = NativeSql::allocation_key(task, kind);
                    assert_eq!(
                        conn.query_row(
                            "SELECT value FROM counters WHERE project_id=?1 AND name=?2",
                            params![project, name],
                            |r| r.get::<_, i64>(0)
                        )
                        .unwrap(),
                        if kind == "run_no" { 1 } else { 0 }
                    );
                }
            }
        }
        drop(conn);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_thousand_runs_are_one_atomic_batch_and_replay_does_not_reallocate() {
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let rows: Vec<_> = (1..=1000).map(|n| run(n, Some(n as u32))).collect();
        storage
            .import_batch(caller(), batch(rows.clone()))
            .await
            .unwrap()
            .result
            .unwrap();
        let conn = observe(&data);
        assert_eq!(count(&conn, "runs"), 1000);
        assert_eq!(count(&conn, "import_manifest"), 1000);
        let revision: i64 = conn
            .query_row(
                "SELECT revision FROM daemon_config WHERE key='import:synthetic'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(revision, 1);
        drop(conn);
        storage
            .import_batch(caller(), batch(rows))
            .await
            .unwrap()
            .result
            .unwrap();
        let conn = observe(&data);
        assert_eq!(
            conn.query_row("SELECT max(revision) FROM runs", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            conn.query_row("SELECT next_epoch FROM task_epochs", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1001
        );
        drop(conn);
        assert!(
            storage
                .import_batch(
                    caller(),
                    batch((1..=1001).map(|n| run(n, Some(n as u32))).collect())
                )
                .await
                .is_err()
        );
        storage.close().await.unwrap();
    }

    /// The pre-index shape of the history query, kept only as a control: its
    /// single aggregate reads every row of the Task.
    const COMBINED_AGGREGATE_SQL: &str = "SELECT count(run_no),coalesce(max(run_no),0),coalesce(max(attempt_no),0),coalesce(max(epoch),0) FROM runs WHERE project_id=?1 AND task_id_form=?2 AND task_id=?3";

    /// A database made by the production migration path, so the schema measured
    /// here is the schema the importer runs on. It reopens cold on request.
    struct Current {
        _root: tempfile::TempDir,
        data: DataDir,
        conn: rusqlite::Connection,
    }
    impl std::ops::Deref for Current {
        type Target = rusqlite::Connection;
        fn deref(&self) -> &Self::Target {
            &self.conn
        }
    }
    impl Current {
        fn reopen(&mut self) {
            self.conn = rusqlite::Connection::open(self.data.database_path()).unwrap();
        }
    }
    fn current_schema() -> Current {
        let (root, data) = crate::sqlite::test_data();
        {
            let mut conn = crate::sqlite::open_connection(
                &data,
                crate::sqlite::ConnectionRole::Writer,
                crate::sqlite::Synchronous::Normal,
            )
            .unwrap();
            crate::sqlite::migrations::migrate(&data, &mut conn).unwrap();
        }
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        Current {
            _root: root,
            data,
            conn,
        }
    }
    /// `tuple` is (run_no, attempt_no, epoch); `None` is a legacy Run with no tuple.
    fn history_row(
        conn: &rusqlite::Connection,
        (project, task, id, position): (&str, &str, &str, i64),
        tuple: Option<(i64, Option<i64>, i64)>,
    ) {
        let (run_no, attempt_no, epoch) = match tuple {
            Some((r, a, e)) => (Some(r), a, Some(e)),
            None => (None, None, None),
        };
        conn.execute(
            "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision,position,run_no,attempt_no,counted,epoch) VALUES (?1,?2,?3,'a','failed',1,?4,?5,?6,?7,?8)",
            params![project, id, task, position, run_no, attempt_no, tuple.map(|(_, a, _)| i64::from(a.is_some())), epoch],
        )
        .unwrap();
    }
    fn history(conn: &rusqlite::Connection, sql: &str, task: &str) -> (bool, i64, i64, i64) {
        conn.query_row(sql, params!["p", 0, task], |r| {
            Ok((r.get::<_, i64>(0)? > 0, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .unwrap()
    }

    #[test]
    fn run_history_answers_every_tuple_shape_as_the_combined_aggregate_did() {
        let conn = current_schema();
        let mut position = 0;
        let mut add = |project: &str, task: &str, tuple| {
            position += 1;
            history_row(
                &conn,
                (project, task, &format!("r{position}"), position),
                tuple,
            );
        };
        // An ordinary counted history.
        for n in 1..=3 {
            add("p", "ordinary", Some((n, Some(n + 10), n + 20)));
        }
        // Uncounted Runs carry a run number and epoch but no attempt number.
        for n in 1..=2 {
            add("p", "uncounted", Some((n, None, n + 5)));
        }
        // Legacy Runs have no tuple at all and are not history.
        for _ in 0..3 {
            add("p", "legacy", None);
        }
        // Legacy Runs beside a tuple do not hide it.
        add("p", "mixed", None);
        add("p", "mixed", Some((4, Some(4), 4)));
        add("p", "mixed", None);
        // Each watermark is its own maximum, whichever Run holds it.
        add("p", "split", Some((9, Some(1), 2)));
        add("p", "split", Some((1, Some(8), 3)));
        add("p", "split", Some((2, Some(2), 7)));
        // Other Tasks and other projects never leak into a Task's answer.
        add("p", "elsewhere", Some((99, Some(99), 99)));
        add("other", "ordinary", Some((77, Some(77), 77)));
        for (task, expected) in [
            ("absent", (false, 0, 0, 0)),
            ("ordinary", (true, 3, 13, 23)),
            ("uncounted", (true, 2, 0, 7)),
            ("legacy", (false, 0, 0, 0)),
            ("mixed", (true, 4, 4, 4)),
            ("split", (true, 9, 8, 7)),
        ] {
            assert_eq!(history(&conn, RUN_HISTORY_SQL, task), expected, "{task}");
            assert_eq!(
                history(&conn, COMBINED_AGGREGATE_SQL, task),
                expected,
                "control {task}"
            );
        }
    }

    #[test]
    fn run_position_collision_check_is_one_descent_whatever_the_project_holds() {
        let conn = current_schema();
        let probe = |project: &str, position: i64| {
            let mut statement = conn.prepare(RUN_POSITION_TAKEN_SQL).unwrap();
            let taken = statement
                .query_row(params![project, position], |r| r.get::<_, bool>(0))
                .unwrap();
            (
                taken,
                statement.get_status(rusqlite::StatementStatus::VmStep),
            )
        };
        let mut previous = None;
        let mut inserted = 0;
        for size in [256, 512, 1024] {
            conn.execute_batch("BEGIN").unwrap();
            while inserted < size {
                inserted += 1;
                // Every Run is a different Task: only the project-wide order is shared.
                history_row(
                    &conn,
                    (
                        "p",
                        &format!("t{inserted}"),
                        &format!("r{inserted}"),
                        inserted,
                    ),
                    None,
                );
            }
            conn.execute_batch("COMMIT").unwrap();
            // Another project's rows never collide; this project's own positions do.
            assert!(!probe("other", size).0);
            assert!(probe("p", size).0);
            let (taken, missed) = probe("p", size + 1);
            assert!(!taken);
            assert!(missed < 100, "{missed}");
            if let Some(before) = previous {
                assert_eq!(missed, before, "work must not grow with the prefix");
            }
            previous = Some(missed);
        }
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {RUN_POSITION_TAKEN_SQL}"))
            .unwrap()
            .query_map(params!["p", 1], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.starts_with("SEARCH runs USING COVERING INDEX runs_by_position")),
            "{plan:?}"
        );
        assert!(
            plan.iter().all(|line| !line.starts_with("SCAN runs")),
            "{plan:?}"
        );
    }

    #[test]
    fn run_watermark_descents_survive_a_cold_reopen_and_ignore_rolled_back_rows() {
        let mut conn = current_schema();
        let measure = |conn: &rusqlite::Connection| {
            let mut history = conn.prepare(RUN_HISTORY_SQL).unwrap();
            let answer = history
                .query_row(params!["p", 0, "t"], |r| {
                    Ok((
                        r.get::<_, i64>(0)? > 0,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                })
                .unwrap();
            let history_steps = history.get_status(rusqlite::StatementStatus::VmStep);
            let mut taken = conn.prepare(RUN_POSITION_TAKEN_SQL).unwrap();
            taken.query_row(params!["p", 10_000], |_| Ok(())).unwrap();
            (
                answer,
                history_steps,
                taken.get_status(rusqlite::StatementStatus::VmStep),
            )
        };
        conn.execute_batch("BEGIN").unwrap();
        for n in 1..=256 {
            history_row(
                &conn,
                ("p", "t", &format!("r{n}"), n),
                Some((n, Some(n), n)),
            );
        }
        conn.execute_batch("COMMIT").unwrap();
        let committed = measure(&conn);
        assert_eq!(committed.0, (true, 256, 256, 256));
        // A transaction that never commits leaves neither a value nor work behind.
        conn.execute_batch("BEGIN").unwrap();
        for n in 257..=1024 {
            history_row(
                &conn,
                ("p", "t", &format!("r{n}"), n),
                Some((n, Some(n), n)),
            );
        }
        assert_eq!(measure(&conn).0, (true, 1024, 1024, 1024));
        conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(measure(&conn), committed);
        // A new process reads the same answer by the same descents.
        conn.reopen();
        assert_eq!(measure(&conn), committed);
    }

    #[test]
    fn run_history_work_does_not_grow_with_the_tasks_imported_history() {
        let conn = current_schema();
        let steps = |sql: &str| {
            let mut statement = conn.prepare(sql).unwrap();
            statement
                .query_row(params!["p", 0, "t"], |_| Ok(()))
                .unwrap();
            statement.get_status(rusqlite::StatementStatus::VmStep)
        };
        let mut shipped = Vec::new();
        let mut control = Vec::new();
        let mut inserted = 0;
        for size in [256, 512, 1024] {
            conn.execute_batch("BEGIN").unwrap();
            while inserted < size {
                inserted += 1;
                history_row(
                    &conn,
                    ("p", "t", &format!("r{inserted}"), inserted),
                    Some((inserted, Some(inserted), inserted)),
                );
            }
            conn.execute_batch("COMMIT").unwrap();
            assert_eq!(
                history(&conn, RUN_HISTORY_SQL, "t"),
                (true, size, size, size)
            );
            shipped.push(steps(RUN_HISTORY_SQL));
            control.push(steps(COMBINED_AGGREGATE_SQL));
        }
        eprintln!("run history VM steps at 256/512/1024: shipped={shipped:?} control={control:?}");
        assert!(shipped.windows(2).all(|w| w[0] == w[1]), "{shipped:?}");
        assert!(shipped[0] < 200, "{shipped:?}");
        // The control can fail this check: the old aggregate's work follows the history.
        assert!(control[2] > 2 * control[0], "{control:?}");
        let plan: Vec<String> = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {RUN_HISTORY_SQL}"))
            .unwrap()
            .query_map(params!["p", 0, "t"], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let reads: Vec<_> = plan.iter().filter(|line| line.contains("runs")).collect();
        assert_eq!(reads.len(), 4, "{plan:?}");
        for line in reads {
            assert!(
                line.starts_with("SEARCH runs USING COVERING INDEX runs_"),
                "{plan:?}"
            );
        }
    }
}

#[cfg(test)]
mod task_recovery_tests {
    use super::*;
    use orch_core::store::{Principal, Storage};

    fn caller() -> Caller {
        Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        }
    }

    #[tokio::test]
    async fn private_task_recovery_requires_sealed_source_and_preserves_manifest() {
        for case in [
            "source",
            "manifest",
            "position",
            "revision",
            "creator",
            "watermark",
            "ok",
        ] {
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
            let mut original = orch_core::test_support::make_task();
            original.id = "recovery".into();
            original.created_at = "2025-01-01T00:00:00.000Z".into();
            original.updated_at = original.created_at.clone();
            original.status = orch_domain::TaskStatus::InProgress;
            let row = crate::import::ImportRow {
                _custody: None,
                entity: Entity::Task(Box::new(original.clone())),
                source_sha256: "a".repeat(64),
                run: None,
                task_source: None,
            };
            storage
                .import_batch(
                    caller(),
                    crate::import::ImportBatch {
                        source: "/synthetic/source".into(),
                        rows: vec![row.clone()],
                    },
                )
                .await
                .unwrap()
                .result
                .unwrap();
            // Independent SQL damage is introduced only in disposable data.
            let conn = rusqlite::Connection::open(data.database_path()).unwrap();
            match case {
                "revision" => {
                    conn.execute("UPDATE tasks SET revision=2", []).unwrap();
                }
                "creator" => {
                    conn.execute("UPDATE tasks SET created_by_kind='daemon'", [])
                        .unwrap();
                }
                "watermark" => {
                    conn.execute("UPDATE counters SET value=0 WHERE name='position:task'", [])
                        .unwrap();
                }
                _ => (),
            }
            drop(conn);
            let mut target = original.clone();
            target.status = orch_domain::TaskStatus::Cancelled;
            let source = if case == "source" {
                "/synthetic/foreign"
            } else {
                "/synthetic/source"
            };
            let mut checked = row;
            if case == "manifest" {
                checked.source_sha256 = "b".repeat(64);
            }
            let position = if case == "position" { 2 } else { 1 };
            let attempt = storage
                .retained_write(caller(), store::Lane::Entities, None)
                .attempt_unit(Box::new(move |unit| {
                    unit.recover_import_task(source, &checked, position, &target, 1)
                        .map(|_| ())
                }))
                .await
                .unwrap();
            assert_eq!(
                attempt.result.is_ok(),
                case == "ok",
                "{case}: {:?}",
                attempt.result
            );
            let view = storage.read(caller()).await.unwrap();
            assert!(view.get(EntityKind::Task, "recovery").await.is_err());
            drop(view);
            let expected = Entity::Task(Box::new(if case == "ok" {
                let mut target = original;
                target.status = orch_domain::TaskStatus::Cancelled;
                target
            } else {
                original
            }));
            storage
                .retained_write(caller(), store::Lane::Entities, None)
                .attempt_unit(Box::new(move |unit| {
                    let actual = unit.import_get(EntityKind::Task, "recovery")?.unwrap();
                    assert_eq!(actual.entity, expected);
                    assert_eq!(
                        actual.revision.get(),
                        if case == "ok" || case == "revision" {
                            2
                        } else {
                            1
                        }
                    );
                    Ok(())
                }))
                .await
                .unwrap()
                .result
                .unwrap();
            storage.close().await.unwrap();
            let conn = rusqlite::Connection::open_with_flags(
                data.database_path(),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            assert_eq!(
                conn.query_row(
                    "SELECT source_sha256 FROM import_manifest WHERE entity='task'",
                    [],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
                "a".repeat(64)
            );
            assert_eq!(
                conn.query_row("SELECT count(*) FROM leases", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                0
            );
            assert_eq!(
                conn.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
    }
}

// State has its own private checkpoint; the project-wide unfinished marker is
// retained until later importer phases publish the whole destination.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StateProgress {
    version: u32,
    source: crate::import::StateSource,
    plan: String,
    groups: usize,
    retries: usize,
    complete: bool,
}
fn state_digest(plan: &crate::import::StatePlan) -> store::Result<String> {
    plan.digest()
        .map_err(|_| backend("cannot encode state plan"))
}
/// Recovery authority for one locked offline invocation. It cannot be cloned or
/// reconstructed from a checkpoint. Unknown/failed writes invalidate it.
pub struct ImportStateSession {
    owner: Arc<Owner>,
    caller: Caller,
    source: String,
    plan: Arc<crate::import::StatePlan>,
    progress: StateProgress,
    /// The next change of the committed prefix that this invocation names, whose
    /// statement it still has to write (R119).
    statement: Option<usize>,
    valid: bool,
}
impl ImportStateSession {
    /// Whether a statement about an already committed group remains to be written.
    pub fn statement_pending(&self) -> bool {
        self.statement.is_some()
    }
    pub fn status(&self) -> (usize, usize, bool) {
        (
            self.progress.groups,
            self.progress.retries,
            self.progress.complete,
        )
    }
}
impl SqliteStorage {
    /// Cold validation at first use and after intervening entity work. The owner
    /// must hold both offline locks until this session and all receipts drain.
    pub async fn begin_import_state(
        &self,
        caller: Caller,
        source: String,
        plan: Arc<crate::import::StatePlan>,
    ) -> store::Result<(WriteAttempt, Option<ImportStateSession>)> {
        if plan.groups() > 0 || plan.retries() > 0 {
            self.owner.shared.require_import_physical()?;
        }

        let slot = Arc::new(Mutex::new(None));
        let output = slot.clone();
        let input_source = source.clone();
        let input_plan = plan.clone();
        let attempt = self
            .retained_write(caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                *output.lock().map_err(|_| backend("state receipt lock"))? =
                    Some(unit.state_progress(&input_source, &input_plan)?);
                Ok(())
            }))
            .await?;
        let progress = slot
            .lock()
            .map_err(|_| backend("state receipt lock"))?
            .take();
        let session = if attempt.outcome == crate::sqlite::WriteOutcome::Committed
            && attempt.result.is_ok()
        {
            progress.map(|progress| ImportStateSession {
                owner: self.owner.clone(),
                caller,
                source,
                statement: next_statement(&plan, 0, progress.groups),
                plan,
                progress,
                valid: true,
            })
        } else {
            None
        };
        Ok((attempt, session))
    }
    /// Write one statement that a resume owes a committed group (R119), as one
    /// transaction. The caller admits it as it admits a state step, and writes
    /// nothing further unless this receipt confirms it.
    pub async fn import_state_session_statement(
        &self,
        session: &mut ImportStateSession,
    ) -> store::Result<WriteAttempt> {
        self.owner.shared.require_import_physical()?;
        if !session.valid || !Arc::ptr_eq(&session.owner, &self.owner) {
            return Err(backend("invalid locked import state session"));
        }
        let Some(index) = session.statement else {
            return Err(backend("no owner statement remains"));
        };
        session.valid = false;
        let plan = session.plan.clone();
        let attempt = self
            .retained_write(session.caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                unit.catch_up_statement(&plan.source.sha256, &plan.changes[index].id)
            }))
            .await?;
        if attempt.outcome == crate::sqlite::WriteOutcome::Committed && attempt.result.is_ok() {
            session.statement = next_statement(&session.plan, index + 1, session.progress.groups);
            session.valid = true;
        }
        Ok(attempt)
    }
    /// Trust committed work inside the same locked invocation, without reading
    /// the growing prefix. Cold resume and W2/W3 still perform full validation.
    pub async fn import_state_session_step(
        &self,
        session: &mut ImportStateSession,
        rows: Vec<crate::import::ImportRow>,
    ) -> store::Result<WriteAttempt> {
        if session.plan.groups() > 0 || session.plan.retries() > 0 {
            self.owner.shared.require_import_physical()?;
        }

        for row in &rows {
            self.owner.shared.check_import_entity(&row.entity)?;
        }

        if !session.valid || !Arc::ptr_eq(&session.owner, &self.owner) {
            return Err(backend("invalid locked import state session"));
        }
        session.valid = false;
        let progress = session.progress.clone();
        let source = session.source.clone();
        let plan = session.plan.clone();
        let slot = Arc::new(Mutex::new(None));
        let output = slot.clone();
        let attempt = self
            .retained_write(session.caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let next = unit.apply_state_step_checked(&source, &plan, rows, Some(progress))?;
                *output.lock().map_err(|_| backend("state receipt lock"))? = Some(next);
                Ok(())
            }))
            .await?;
        if attempt.outcome == crate::sqlite::WriteOutcome::Committed && attempt.result.is_ok() {
            session.progress = slot
                .lock()
                .map_err(|_| backend("state receipt lock"))?
                .take()
                .ok_or_else(|| backend("missing state receipt"))?;
            session.valid = true;
        }
        Ok(attempt)
    }
}

impl SqliteStorage {
    /// Verify retained state-owned rows before the caller validates every entity
    /// against the committed recovery prefix. This method never changes rows.
    pub async fn check_import_state(
        &self,
        caller: Caller,
        source: String,
        plan: Arc<crate::import::StatePlan>,
    ) -> store::Result<(WriteAttempt, (usize, usize, bool))> {
        let status = Arc::new(Mutex::new((0, 0, false)));
        let result = status.clone();
        let attempt = self
            .retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let progress = unit.state_progress(&source, &plan)?;
                *result.lock().map_err(|_| backend("state receipt lock"))? =
                    (progress.groups, progress.retries, progress.complete);
                Ok(())
            }))
            .await?;
        let result = *status.lock().map_err(|_| backend("state receipt lock"))?;
        Ok((attempt, result))
    }

    /// A previously recovered row has exactly the revision dictated by the
    /// state checkpoint; accepting either the source or target would hide drift.
    pub async fn validate_recovered_import_row(
        &self,
        caller: Caller,
        source: String,
        plan: Arc<crate::import::StatePlan>,
        row: crate::import::ImportRow,
    ) -> store::Result<WriteAttempt> {
        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let progress = unit.state_checkpoint(&source, &plan)?;
                let group = plan
                    .group_for(&row.entity)
                    .ok_or_else(|| backend("row has no state group"))?;
                if group >= progress.groups {
                    return Err(backend("state group has not committed"));
                }
                unit.verify_state_entity(&row, &plan.target(&row.entity), true)
            }))
            .await
    }

    /// Apply exactly one intact recovery group, a bounded retry suffix, or the
    /// final absolute initialization. The caller rechecks the whole prefix and
    /// confined source before each call and retains locks until its receipt drains.
    pub async fn import_state_step(
        &self,
        caller: Caller,
        source: String,
        plan: Arc<crate::import::StatePlan>,
        rows: Vec<crate::import::ImportRow>,
    ) -> store::Result<WriteAttempt> {
        if plan.groups() > 0 || plan.retries() > 0 {
            self.owner.shared.require_import_physical()?;
        }

        for row in &rows {
            self.owner.shared.check_import_entity(&row.entity)?;
        }

        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                unit.apply_state_step(&source, &plan, rows)
            }))
            .await
    }
}
impl Unit<'_, '_> {
    fn state_checkpoint(
        &self,
        source: &str,
        plan: &crate::import::StatePlan,
    ) -> store::Result<StateProgress> {
        port(self.ensure_committable())?;
        port((|| -> Result<StateProgress> {
            if !matches!(self.caller().principal, Principal::Owner { .. })
                || !std::path::Path::new(source).is_absolute()
            {
                return Err(backend("state import requires owner and absolute source").into());
            }
            let project = &self.caller().project;
            let marker: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [format!("import:{project}")],
                    |r| progress_bounds::row(r, 0, source),
                )
                .optional()?;
            let unfinished = ImportProgress::parse(marker.as_deref(), source)?;

            let stored: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [format!("import-state:{project}")],
                    |r| progress_bounds::checkpoint_row(r, 0, source, "state"),
                )
                .optional()?;
            if stored.is_some() && marker.is_none() {
                return Err(backend("state checkpoint has no unfinished project barrier").into());
            }
            let digest = state_digest(plan)?;
            let progress: StateProgress = match stored {
                Some(value) => {
                    serde_json::from_str(&value).map_err(|_| backend("invalid state progress"))?
                }
                None => StateProgress {
                    version: 1,
                    source: plan.source.clone(),
                    plan: digest.clone(),
                    groups: 0,
                    retries: 0,
                    complete: false,
                },
            };
            if progress.version != 1
                || progress.source != plan.source
                || progress.plan != digest
                || progress.groups > plan.groups
                || progress.retries > plan.retries.len()
                || (progress.retries > 0 && progress.groups != plan.groups)
                || (progress.complete
                    && (progress.groups != plan.groups || progress.retries != plan.retries.len()))
            {
                return Err(backend("state source, plan or checkpoint differs").into());
            }
            // An unrelated appended Task may be staged after state recovery.
            // Read-only prefix checks never hydrate it; apply_state_step still
            // requires all Tasks sealed before performing any recovery writes.
            if unfinished.task.as_ref().is_some_and(|stage| {
                plan.change_for_id(EntityKind::Task, &stage.id)
                    .is_some_and(|change| change.group < progress.groups)
            }) {
                return Err(backend("Task cursor overlaps committed state recovery").into());
            }
            Ok(progress)
        })())
    }

    fn state_progress(
        &self,
        source: &str,
        plan: &crate::import::StatePlan,
    ) -> store::Result<StateProgress> {
        port(self.ensure_committable())?;
        port((|| -> Result<StateProgress> {
            crate::import::work::add(crate::import::work::Counter::StateColdTransitions, 1);
            let progress = self.state_checkpoint(source, plan)?;
            let project = &self.caller().project;
            let proofs: i64 = self.tx.compiled_row("SELECT count(*) FROM import_manifest WHERE project_id=?1 AND entity IN ('state_task','state_run','state_agent')", [project], |r|r.get(0))?;
            let committed = plan
                .changes
                .iter()
                .take_while(|change| {
                    crate::import::work::add(
                        crate::import::work::Counter::StatePrefixRowsRevisited,
                        1,
                    );
                    change.group < progress.groups
                })
                .count();
            if proofs != committed as i64 {
                return Err(backend("state recovery proof prefix differs").into());
            }
            for change in &plan.changes[..committed] {
                crate::import::work::add(crate::import::work::Counter::StatePrefixRowsRevisited, 1);
                let family = state_family(change.kind)?;
                let record = self
                    .import_get(change.kind, &change.id)?
                    .ok_or_else(|| backend("committed recovery row missing"))?;
                if change.kind == EntityKind::Task {
                    self.check_state_task_metadata(&change.id)?;
                }
                let hash: String = self.tx.compiled_row("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity=?2 AND entity_id=?3",params![project,format!("state_{family}"),change.id], |r|r.get(0))?;
                let original: String = self.tx.compiled_row("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity=?2 AND entity_id=?3",params![project,family,change.id], |r|r.get(0))?;
                if hash != self.recovery_digest(&original, &record)? {
                    return Err(backend("committed recovery payload or provenance differs").into());
                }
            }
            // Claims in 1.0 are reservations only. This offline conversion never
            // creates native claims, leases or effects, nor borrows existing ones.
            let effects: bool = self.tx.compiled_row("SELECT EXISTS(SELECT 1 FROM leases WHERE project_id=?1) OR EXISTS(SELECT 1 FROM intents WHERE project_id=?1)", [project], |r|r.get(0))?;
            if effects {
                return Err(backend("state destination has leases or intents").into());
            }
            let orphan_refs: bool = self.tx.compiled_row("SELECT EXISTS(SELECT 1 FROM retry_blob_refs r LEFT JOIN retry_queue q ON q.project_id=r.project_id AND q.task_id=r.task_id WHERE r.project_id=?1 AND q.task_id IS NULL)",[project],|r|r.get(0))?;
            if orphan_refs {
                return Err(backend("unaccounted state retry reference").into());
            }
            use orch_core::store::retries::RetryWrite;
            let count: i64 = self.tx.compiled_row(
                "SELECT count(*) FROM retry_queue WHERE project_id=?1",
                [project],
                |r| r.get(0),
            )?;
            if count != progress.retries as i64 {
                return Err(backend("state retry prefix count differs").into());
            }
            for retry in &plan.retries[..progress.retries] {
                crate::import::work::add(crate::import::work::Counter::StatePrefixRowsRevisited, 1);
                if self.get_retry(&retry.task)?.as_ref() != Some(retry) {
                    return Err(backend("state retry payload or references differ").into());
                }
            }
            let totals: i64 = self.tx.compiled_row(
                "SELECT count(*) FROM counters WHERE project_id=?1 AND name LIKE 'total:%'",
                [project],
                |r| r.get(0),
            )?;
            if totals != if progress.complete { 9 } else { 0 } {
                return Err(backend("state totals presence differs").into());
            }
            for (name, expected) in &plan.totals {
                let actual: Option<i64> = self
                    .tx
                    .compiled_row(
                        "SELECT value FROM counters WHERE project_id=?1 AND name=?2",
                        params![project, name],
                        |r| r.get(0),
                    )
                    .optional()?;
                if actual != progress.complete.then_some(*expected as i64) {
                    return Err(backend("state absolute total differs").into());
                }
            }
            let setting = self.get(EntityKind::Config, "onboarding_completed")?;
            if progress.complete {
                let Some(record) = setting else {
                    return Err(backend("state onboarding missing").into());
                };
                if record.entity
                    != Entity::Config(store::ConfigEntry {
                        key: "onboarding_completed".into(),
                        value: plan.onboarding.to_string(),
                    })
                    || record.revision != Revision::ONE
                    || record.position != plan.onboarding_position
                {
                    return Err(backend("state onboarding differs").into());
                }
                let last: i64 = self.tx.compiled_row(
                    "SELECT value FROM counters WHERE project_id=?1 AND name='position:config'",
                    [project],
                    |r| r.get(0),
                )?;
                if last != record.position as i64 {
                    return Err(backend("state onboarding position differs").into());
                }
            } else if setting.is_some() {
                return Err(backend("unaccounted state onboarding").into());
            }
            // Completion is a closed family: no keys before the final commit,
            // exactly state.json with the pinned source hash afterwards.
            let manifests: i64 = self.tx.compiled_row(
                "SELECT count(*) FROM import_manifest WHERE project_id=?1 AND entity='state'",
                [project],
                |r| r.get(0),
            )?;
            if manifests != i64::from(progress.complete) {
                return Err(backend("state completion provenance count differs").into());
            }
            let manifest: Option<String> = self.tx.compiled_row("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity='state' AND entity_id='state.json'", [project], |r|r.get(0)).optional()?;
            if manifest != progress.complete.then(|| plan.source.sha256.clone()) {
                return Err(backend("state completion provenance differs").into());
            }
            // An owner's statement stands only beside the committed closure of its
            // own run, about the same `state.json` (R119).
            let mut statements = self.tx.compiled_prepare("SELECT entity_id,source_sha256,imported_at FROM import_manifest WHERE project_id=?1 AND entity='assume_stopped'")?;
            let mut rows = statements.query([project])?;
            while let Some(row) = rows.next()? {
                let (run, source_sha256): (String, String) = (row.get(0)?, row.get(1)?);
                let recorded_at: i64 = row.get(2)?;
                let closed = plan
                    .change_for_id(EntityKind::Run, &run)
                    .is_some_and(|change| !change.orphan_run && change.group < progress.groups);
                if !closed || source_sha256 != plan.source.sha256 || recorded_at <= 0 {
                    return Err(backend("retained owner statement differs").into());
                }
            }
            Ok(progress)
        })())
    }

    fn verify_state_entity(
        &self,
        row: &crate::import::ImportRow,
        expected: &Entity,
        recovered: bool,
    ) -> store::Result<()> {
        port((|| -> Result<()> {
            let project = &self.caller().project;
            let family = match row.entity.kind() {
                EntityKind::Task => "task",
                EntityKind::Run => "run",
                EntityKind::Agent => "agent",
                _ => return Err(backend("invalid state group entity").into()),
            };
            let manifest: Option<String> = self.tx.compiled_row("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity=?2 AND entity_id=?3", params![project,family,row.entity.id()], |r|r.get(0)).optional()?;
            if manifest.as_ref() != Some(&row.source_sha256) {
                return Err(backend("state group source provenance differs").into());
            }
            let actual = self
                .import_get(row.entity.kind(), row.entity.id())?
                .ok_or_else(|| backend("state native entity missing"))?;
            let revision = if recovered && expected != &row.entity {
                Revision::ONE.next()?
            } else {
                Revision::ONE
            };
            if actual.entity != *expected || actual.revision != revision {
                return Err(
                    backend("state native payload or revision differs from checkpoint").into(),
                );
            }
            if row.entity.kind() == EntityKind::Task {
                self.check_state_task_metadata(row.entity.id())?;
            }
            if let Some(pin) = &row.task_source
                && pin.rank != actual.position
            {
                return Err(backend("state Task source position differs").into());
            }
            if let (Entity::Run(run), Some(metadata)) = (&actual.entity, &row.run) {
                self.check_import_run(run, metadata)?;
            }
            Ok(())
        })())
    }

    fn apply_state_step(
        &mut self,
        source: &str,
        plan: &crate::import::StatePlan,
        rows: Vec<crate::import::ImportRow>,
    ) -> store::Result<()> {
        self.apply_state_step_checked(source, plan, rows, None)
            .map(|_| ())
    }
    fn apply_state_step_checked(
        &mut self,
        source: &str,
        plan: &crate::import::StatePlan,
        rows: Vec<crate::import::ImportRow>,
        checked: Option<StateProgress>,
    ) -> store::Result<StateProgress> {
        port(self.ensure_committable())?;
        let result: Result<StateProgress> = (|| {
            let cold = checked.is_none();
            let mut progress = match checked {
                Some(progress) => progress,
                None => self.state_progress(source, plan)?,
            };
            if progress.complete {
                return Ok(progress);
            }
            let project = self.caller().project.clone();
            let marker: String = self.tx.compiled_row(
                "SELECT value FROM daemon_config WHERE key=?1",
                [format!("import:{project}")],
                |r| progress_bounds::row(r, 0, source),
            )?;
            if ImportProgress::parse(Some(&marker), source)?.task.is_some() {
                return Err(backend("state requires sealed source Tasks").into());
            }
            let before = self.tx.total_changes();
            // The changes this transaction closes, if it closes a group.
            let mut closing: &[crate::import::StateChange] = &[];
            if progress.groups < plan.groups {
                let expected = plan.group_changes(progress.groups);
                closing = expected;
                if rows.len() != expected.len()
                    || rows.iter().zip(expected).any(|(row, change)| {
                        row.entity.kind() != change.kind || row.entity.id() != change.id
                    })
                {
                    return Err(backend("state group is incomplete or reordered").into());
                }
                // The locked session already authenticated the original rows
                // before entering recovery. Direct callers stay cold; final
                // validation still checks the entire committed target prefix.
                if cold {
                    for row in &rows {
                        self.verify_state_entity(row, &row.entity, false)?;
                    }
                }
                // The owner's statements commit or roll back with the closure they
                // cover. They go first, so the Task leaf's reservation counts them.
                for change in expected.iter().filter(|change| change.stated) {
                    self.record_statement(&plan.source.sha256, &change.id)?;
                }
                // Native Run/Agent updates preserve allocation/position metadata.
                // Charge their actual writes before reserving the Task leaf.
                for row in rows
                    .iter()
                    .filter(|row| row.entity.kind() != EntityKind::Task)
                {
                    let mut target = plan.target_or_original(&row.entity);
                    if target.as_ref() != &row.entity {
                        #[cfg(test)]
                        let original = state_tests::target_allocation(&target);
                        // Native update returns the original owned target. This
                        // supplies expected values, not strict hydration.
                        target = std::borrow::Cow::Owned(
                            self.update(target.into_owned(), Revision::ONE)?.entity,
                        );
                        #[cfg(test)]
                        state_tests::observe_target_update(original, &target);
                    }
                    if cold {
                        self.verify_state_entity(row, &target, true)?;
                    }
                }
                for (index, row) in rows.iter().enumerate() {
                    let record = if row.entity.kind() == EntityKind::Task {
                        let Entity::Task(target) = plan.target(&row.entity) else {
                            unreachable!()
                        };
                        let position = row
                            .task_source
                            .as_ref()
                            .ok_or_else(|| backend("state Task source rank missing"))?
                            .rank;
                        // Prior manifests are in total_changes already. Reserve
                        // only the remaining manifests and final checkpoint.
                        let reserved =
                            self.tx.total_changes() - before + (rows.len() - index) as u64 + 1;
                        let record =
                            self.recover_import_task(source, row, position, &target, reserved)?;
                        if cold {
                            self.verify_state_entity(row, &Entity::Task(target), true)?;
                        }
                        // The leaf strictly hydrated this result on this same
                        // transaction. Digest it before moving to the next row.
                        record
                    } else {
                        self.import_get(row.entity.kind(), row.entity.id())?
                            .ok_or_else(|| backend("recovery target missing"))?
                    };
                    let hash = self.recovery_digest(&row.source_sha256, &record)?;
                    self.tx.execute("INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) VALUES(?1,?2,?3,?4,?5)",params![project,format!("state_{}",state_family(row.entity.kind())?),row.entity.id(),hash,self.now])?;
                }
                progress.groups += 1;
            } else if progress.retries < plan.retries.len() {
                if !rows.is_empty() {
                    return Err(backend("unexpected state rows during retry phase").into());
                }
                use orch_core::store::retries::RetryWrite;
                while let Some(retry) = plan.retries.get(progress.retries) {
                    // Production source state is <=16 MiB, below one object.
                    // Use the general chunk upper bound, charging registrations
                    // per occurrence even when the protocol deduplicates hashes.
                    let chunks = (retry.error.len() as u64).div_ceil(crate::blob::MAX_BLOB_BYTES);
                    let cost = if retry.error.len() <= crate::blob::INLINE_TEXT_MAX_BYTES {
                        1
                    } else {
                        1 + 2 * chunks
                    };
                    if self.tx.total_changes() - before + cost + 1 > 1000 {
                        break;
                    }
                    self.put_retry(retry)?;
                    if self.get_retry(&retry.task)?.as_ref() != Some(retry) {
                        return Err(backend("state retry verification differs").into());
                    }
                    progress.retries += 1;
                }
            } else {
                if !rows.is_empty() {
                    return Err(backend("unexpected state rows at completion").into());
                }
                for (name, value) in &plan.totals {
                    let value = i64::try_from(*value)
                        .map_err(|_| backend("state total is outside signed range"))?;
                    self.tx.execute(
                        "INSERT INTO counters(project_id,name,value) VALUES(?1,?2,?3)",
                        params![project, name, value],
                    )?;
                }
                self.create(Entity::Config(store::ConfigEntry {
                    key: "onboarding_completed".into(),
                    value: plan.onboarding.to_string(),
                }))?;
                self.tx.execute("INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) VALUES(?1,'state','state.json',?2,?3)", params![project,plan.source.sha256,self.now])?;
                progress.complete = true;
            }
            let encoded = serde_json::to_string(&progress)
                .map_err(|_| backend("cannot encode state checkpoint"))?;
            self.tx.execute("INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1) ON CONFLICT(key) DO UPDATE SET value=excluded.value,revision=daemon_config.revision+1", params![format!("import-state:{project}"),encoded])?;
            for change in closing.iter().filter(|change| change.stated) {
                self.check_statement(&plan.source.sha256, &change.id)?;
            }
            let changes = self.tx.total_changes() - before;
            if changes > 1000 {
                return Err(backend("state group exceeded physical transaction bound").into());
            }
            tracing::debug!(
                physical_mutations = changes,
                groups = progress.groups,
                retries = progress.retries,
                complete = progress.complete,
                "bounded state import step"
            );
            if cold {
                self.state_progress(source, plan)?;
            }
            Ok(progress)
        })();
        self.observed(result)
    }
}

/// The first change at or after `from`, within the `committed` groups, that the
/// invocation names (R119). Changes are ordered by group.
fn next_statement(plan: &crate::import::StatePlan, from: usize, committed: usize) -> Option<usize> {
    plan.changes
        .get(from..)?
        .iter()
        .take_while(|change| change.group < committed)
        .position(|change| change.stated)
        .map(|at| from + at)
}

fn state_family(kind: EntityKind) -> store::Result<&'static str> {
    match kind {
        EntityKind::Task => Ok("task"),
        EntityKind::Run => Ok("run"),
        EntityKind::Agent => Ok("agent"),
        _ => Err(backend("invalid state entity kind")),
    }
}

impl Unit<'_, '_> {
    /// Keep one `--assume-stopped` statement in the import manifest, bound to the
    /// `state.json` it was made about. The first recording stands.
    fn record_statement(&self, source_sha256: &str, run: &str) -> store::Result<()> {
        port((|| -> Result<()> {
            self.tx.execute(
                "INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) VALUES(?1,'assume_stopped',?2,?3,?4) ON CONFLICT(project_id,entity,entity_id) DO NOTHING",
                params![self.caller().project, run, source_sha256, self.now],
            )?;
            Ok(())
        })())
    }

    /// The persisted statement about `run`, as the transaction now holds it: there,
    /// about the same `state.json`, and with the time of a recording (R119). A write
    /// that reported success and stored something else is refused here.
    fn check_statement(&self, source_sha256: &str, run: &str) -> store::Result<()> {
        port((|| -> Result<()> {
            let row: Option<(String, i64)> = self.tx.compiled_row("SELECT source_sha256,imported_at FROM import_manifest WHERE project_id=?1 AND entity='assume_stopped' AND entity_id=?2", params![self.caller().project, run], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
            if !row.is_some_and(|(hash, recorded_at)| hash == source_sha256 && recorded_at > 0) {
                return Err(backend("retained owner statement differs").into());
            }
            Ok(())
        })())
    }

    /// One statement as a whole transaction, held to the bound of a state step.
    fn catch_up_statement(&mut self, source_sha256: &str, run: &str) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            let before = self.tx.total_changes();
            self.record_statement(source_sha256, run)?;
            self.check_statement(source_sha256, run)?;
            if self.tx.total_changes() - before > 1000 {
                return Err(backend("state group exceeded physical transaction bound").into());
            }
            Ok(())
        })();
        self.observed(result)
    }

    fn recovery_digest(&self, source_hash: &str, record: &store::Record) -> store::Result<String> {
        use sha2::{Digest, Sha256};
        port((|| -> Result<String> {
            let table = match record.entity.kind() {
                EntityKind::Task => "tasks",
                EntityKind::Run => "runs",
                EntityKind::Agent => "agents",
                _ => return Err(backend("invalid recovery family").into()),
            };
            let encoded = serde_json::to_vec(&(1, source_hash, record))
                .map_err(|_| backend("cannot encode recovery proof"))?;
            let mut digest = Sha256::new();
            digest.update(encoded);
            // Bind non-domain bootstrap/ownership/observation columns too. All
            // table and column choices are compiled, never source SQL.
            let form = if record.entity.kind() == EntityKind::Task {
                ""
            } else {
                " AND id_form=0"
            };
            let mut statement = self.tx.compiled_prepare(&format!(
                "SELECT * FROM {table} WHERE project_id=?1 AND id=?2{form}"
            ))?;
            let columns = statement.column_count();
            let values =
                statement.query_row(params![self.caller().project, record.entity.id()], |row| {
                    (0..columns)
                        .map(|i| row.get::<_, rusqlite::types::Value>(i))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })?;
            for value in values {
                use rusqlite::types::Value;
                match value {
                    Value::Null => digest.update([0]),
                    Value::Integer(value) => {
                        digest.update([1]);
                        digest.update(value.to_be_bytes());
                    }
                    Value::Text(value) => {
                        digest.update([2]);
                        digest.update((value.len() as u64).to_be_bytes());
                        digest.update(value.as_bytes());
                    }
                    _ => return Err(backend("unexpected recovery scalar").into()),
                }
            }
            if let Entity::Run(run) = &record.entity {
                self.import_run_watermarks(run)?;
            }
            Ok(format!("{:x}", digest.finalize()))
        })())
    }
    fn check_state_task_metadata(&self, id: &str) -> store::Result<()> {
        port((|| -> Result<()> {
            let valid: bool = self.tx.compiled_row("SELECT created_by_kind='owner' AND created_by_run_id IS NULL AND landing_state IS CASE WHEN status='done' THEN 'skipped' ELSE NULL END AND review IS NULL AND legacy_proof IS NULL AND outputs IS NULL AND accepted_by IS NULL AND accepted_at IS NULL AND accepted_run_id IS NULL AND landed_commit IS NULL AND landed_into IS NULL AND landed_at IS NULL AND landing_attempts=0 AND landing_conflict_paths IS NULL AND attention_reason IS NULL AND attention_since IS NULL FROM tasks WHERE project_id=?1 AND id=?2", params![self.caller().project,id], |r|r.get(0))?;
            if !valid {
                return Err(backend("state Task ownership or landing metadata differs").into());
            }
            let watermark: i64 = self.tx.compiled_row(
                "SELECT value FROM counters WHERE project_id=?1 AND name='position:task'",
                [&self.caller().project],
                |r| r.get(0),
            )?;
            let highest: i64 = self.tx.compiled_row(
                "SELECT max(position) FROM tasks WHERE project_id=?1",
                [&self.caller().project],
                |r| r.get(0),
            )?;
            if watermark != highest {
                return Err(backend("state Task position watermark differs").into());
            }
            Ok(())
        })())
    }
}

#[cfg(test)]
mod state_tests {
    use super::*;
    use crate::import::preflight;
    use orch_core::store::Storage;
    use serde_json::json;
    use std::sync::atomic::AtomicU64;

    fn caller() -> Caller {
        Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "local_owner".into(),
            },
        }
    }
    fn open(data: Arc<crate::data_dir::DataDir>, changes: Arc<AtomicU64>) -> SqliteStorage {
        let mut options = StorageOptions {
            clock: Arc::new(orch_core::test_support::FixedClock::at(1_735_689_600_000)),
            ..StorageOptions::default()
        };
        let mut previous = 0;
        options.writer_commit_probe = Some(Box::new(move |tx| {
            let current = tx.total_changes();
            changes.store(current - previous, Ordering::SeqCst);
            previous = current;
            None
        }));
        SqliteStorage::open(data, options).unwrap()
    }
    async fn prepared(
        root: &std::path::Path,
        snapshot: serde_json::Value,
        matched: bool,
    ) -> Arc<preflight::PreparedImport> {
        let orch = root.join(".orchestry");
        std::fs::create_dir_all(&orch).unwrap();
        if matched {
            let mut task = orch_core::test_support::make_task();
            task.status = orch_domain::TaskStatus::InProgress;
            task.labels = (0..1001).map(|i| format!("label{i}")).collect();
            let mut agent = orch_core::test_support::make_agent();
            agent.config.approval_policy = None;
            agent.status = orch_domain::AgentStatus::Running;
            agent.current_task = Some(task.id.clone());
            let mut run = orch_core::test_support::make_run();
            run.status = orch_domain::RunStatus::Running;
            run.prompt = "é".repeat(40000);
            for (dir, id, value, extension) in [
                (
                    "tasks",
                    task.id.clone(),
                    serde_json::to_value(task).unwrap(),
                    "yml",
                ),
                (
                    "agents",
                    agent.id.clone(),
                    serde_json::to_value(agent).unwrap(),
                    "yml",
                ),
                (
                    "runs",
                    run.id.clone(),
                    serde_json::to_value(run).unwrap(),
                    "json",
                ),
            ] {
                std::fs::create_dir_all(orch.join(dir)).unwrap();
                std::fs::write(
                    orch.join(dir).join(format!("{id}.{extension}")),
                    serde_json::to_vec(&value).unwrap(),
                )
                .unwrap();
            }
        }
        std::fs::write(
            orch.join("state.json"),
            serde_json::to_vec(&snapshot).unwrap(),
        )
        .unwrap();
        let plan = preflight::prepare(
            root.into(),
            preflight::Options::default(),
            Arc::new(preflight::SystemProbe),
        )
        .await
        .unwrap();
        assert!(!plan.report.refused(), "{:?}", plan.report);
        Arc::new(plan)
    }
    fn snapshot() -> serde_json::Value {
        json!({"version":77,"pid":1,"started_at":"ignored former daemon","onboardingCompleted":true,
            "running":{"tsk_test1":{"task_id":"tsk_test1","run_id":"run_test1","agent_id":"agt_test1","pid":2147483647u32,"started_at":"opaque","last_event_at":"opaque"}},
            "claimed":["stale"],"retry_queue":[
                {"task_id":"tsk_test1","attempt":1,"due_at":"bad","error":"closed"},
                {"task_id":"survivor","attempt":3,"due_at":"1970-01-01T00:00:00.000000001Z","error":"é".repeat(40000)}],
            "stats":{"total_runs":7,"total_tasks_completed":2,"total_tasks_failed":1,"total_runtime_ms":99,"total_tokens":{"input":5,"output":6,"reasoning":7,"total":18,"cache_read":8,"cache_write":9}}})
    }
    async fn originals(
        storage: &SqliteStorage,
        source: &str,
        prepared: Arc<preflight::PreparedImport>,
    ) {
        for index in 0..prepared.row_count() {
            let input = prepared.clone();
            let row = tokio::task::spawn_blocking(move || input.load_row(index))
                .await
                .unwrap()
                .unwrap();
            if row.entity.kind() == EntityKind::Task {
                loop {
                    let (attempt, sealed) = storage
                        .stage_import_task(caller(), source.into(), row.clone(), false)
                        .await
                        .unwrap();
                    attempt.result.unwrap();
                    if sealed {
                        break;
                    }
                }
            } else {
                storage
                    .import_batch(
                        caller(),
                        ImportBatch {
                            source: source.into(),
                            rows: vec![row],
                        },
                    )
                    .await
                    .unwrap()
                    .result
                    .unwrap();
            }
        }
    }
    async fn step(
        storage: &SqliteStorage,
        source: &str,
        prepared: Arc<preflight::PreparedImport>,
    ) -> WriteAttempt {
        let plan = prepared.state_plan();
        let (attempt, status) = storage
            .check_import_state(caller(), source.into(), plan.clone())
            .await
            .unwrap();
        attempt.result.unwrap();
        let rows = if status.0 < plan.groups {
            let input = prepared.clone();
            tokio::task::spawn_blocking(move || input.load_state_group(status.0))
                .await
                .unwrap()
                .unwrap()
        } else {
            Vec::new()
        };
        storage
            .import_state_step(caller(), source.into(), plan, rows)
            .await
            .unwrap()
    }
    fn dump(data: &crate::data_dir::DataDir) -> String {
        dump_inner(data, false)
    }
    fn dump_inner(data: &crate::data_dir::DataDir, omit_lineage: bool) -> String {
        let conn = rusqlite::Connection::open_with_flags(
            data.database_path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        // Independent logical SQL observation omits clocks, generation and blob
        // garbage; those neither order nor describe imported state.
        let mut out = String::new();
        for table in [
            "tasks",
            "task_details",
            "task_blob_refs",
            "task_labels",
            "runs",
            "agents",
            "entity_details",
            "entity_blob_refs",
            "retry_queue",
            "retry_blob_refs",
            "counters",
            "project_config",
            "import_manifest",
            "daemon_config",
            "projects",
        ] {
            let query = if omit_lineage && table == "daemon_config" {
                "SELECT * FROM daemon_config WHERE key != 'lineage'".to_owned()
            } else {
                format!("SELECT * FROM {table}")
            };
            let mut statement = conn.prepare(&query).unwrap();
            let columns = statement.column_count();
            let mut rows: Vec<_> = statement
                .query_map([], |row| {
                    Ok((0..columns)
                        .map(|i| format!("{:?}", row.get_ref(i).unwrap()))
                        .collect::<Vec<_>>()
                        .join("|"))
                })
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            rows.sort();
            out.push_str(table);
            out.push_str(&rows.join("\n"));
        }
        out
    }

    #[tokio::test]
    async fn completion_commits_manifest_policy_and_visibility_atomically() {
        let source = tempfile::tempdir().unwrap();
        orch_core::test_support::assert_hermetic(source.path());
        let prepared = prepared(source.path(), json!({"onboardingCompleted":false}), false).await;
        let path = source.path().to_str().unwrap();
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let changes = Arc::new(AtomicU64::new(0));
        let storage = open(data.clone(), changes.clone());
        storage
            .pin_import_legacy(caller(), path.into(), prepared.legacy_pins())
            .await
            .unwrap()
            .result
            .unwrap();
        originals(&storage, path, prepared.clone()).await;
        step(&storage, path, prepared.clone()).await.result.unwrap();
        let input = || crate::import::completion::FinishImport {
            source: path.into(),
            inventory: prepared.inventory(),
            state: prepared.state_plan(),
            events: prepared.event_inventory(),
            attachments: prepared.attachment_inventory(),
            directory: prepared.project_identity().unwrap(),
            preapproval: true,
        };
        let connection = rusqlite::Connection::open(data.database_path()).unwrap();
        connection.execute_batch("CREATE TRIGGER fail_complete BEFORE INSERT ON daemon_config WHEN NEW.key LIKE 'import-complete:%' BEGIN SELECT RAISE(ABORT,'completion fault'); END").unwrap();
        let before = dump(&data);
        assert!(!before.contains("project-directory"));
        let failed = storage.finish_import(caller(), input()).await.unwrap();
        assert!(failed.result.is_err());
        assert_eq!(
            before,
            dump(&data),
            "final manifest and policy must roll back with marker failure"
        );
        connection
            .execute_batch("DROP TRIGGER fail_complete")
            .unwrap();
        connection
            .execute_batch(
                "CREATE TRIGGER change_binding AFTER INSERT ON daemon_config
                 WHEN NEW.key LIKE 'import-complete:%' BEGIN
                     UPDATE daemon_config SET value='/invented/wrong', revision=2
                     WHERE key='project-directory';
                 END",
            )
            .unwrap();
        let failed = storage.finish_import(caller(), input()).await.unwrap();
        assert!(
            failed
                .result
                .unwrap_err()
                .to_string()
                .contains("project directory check failed")
        );
        assert_eq!(before, dump(&data));
        connection
            .execute_batch("DROP TRIGGER change_binding")
            .unwrap();
        connection
            .execute_batch(
                "CREATE TRIGGER change_catalogue AFTER INSERT ON daemon_config
                 WHEN NEW.key LIKE 'import-complete:%' BEGIN
                     UPDATE projects SET name='invented wrong';
                 END",
            )
            .expect("the catalogue fault trigger");
        let failed = storage
            .finish_import(caller(), input())
            .await
            .expect("a storage answer");
        assert!(
            failed
                .result
                .expect_err("a changed catalogue row is refused")
                .to_string()
                .contains("project registration check failed")
        );
        assert_eq!(before, dump(&data));
        connection
            .execute_batch("DROP TRIGGER change_catalogue")
            .expect("the fault trigger is dropped");
        // The completion names the row from the stored setting, which must be
        // a non-blank string. Written through the port: a raw edit is damage.
        let rename = async |value: &'static str| {
            storage
                .retained_write(caller(), store::Lane::Entities, None)
                .attempt_unit(Box::new(move |unit| {
                    let row = unit
                        .get(EntityKind::Config, "project.name")?
                        .expect("the imported setting");
                    let setting = Entity::Config(store::ConfigEntry {
                        key: "project.name".into(),
                        value: value.into(),
                    });
                    unit.update(setting, row.revision)?;
                    Ok(())
                }))
                .await
                .expect("a storage answer")
                .result
                .expect("the setting is stored");
        };
        for invalid in ["7", r#""  ""#] {
            rename(invalid).await;
            let unnamed = dump(&data);
            let failed = storage
                .finish_import(caller(), input())
                .await
                .expect("a storage answer");
            let refused = failed.result.expect_err("an unusable name").to_string();
            assert!(refused.contains("requires a project name"), "{refused}");
            assert_eq!(unnamed, dump(&data));
        }
        rename(r#""my-project""#).await;
        let before = dump(&data);
        // A row already there is never replaced.
        connection
            .execute_batch(
                "INSERT INTO projects VALUES('synthetic','synthetic','invented prior','active',0,7)",
            )
            .expect("an invented prior row");
        let occupied = dump(&data);
        let failed = storage
            .finish_import(caller(), input())
            .await
            .expect("a storage answer");
        assert!(failed.result.is_err());
        assert_eq!(occupied, dump(&data), "the prior row must stand unchanged");
        connection
            .execute_batch("DELETE FROM projects")
            .expect("the prior row is removed");
        connection.execute_batch("CREATE TRIGGER amplify_complete AFTER INSERT ON import_manifest WHEN NEW.entity='legacy_file_v1' BEGIN INSERT INTO daemon_config(key,value,revision) WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1001) SELECT 'completion-amplify:'||i,'0',1 FROM n; END").unwrap();
        let failed = storage.finish_import(caller(), input()).await.unwrap();
        assert!(
            failed
                .result
                .unwrap_err()
                .to_string()
                .contains("physical transaction bound")
        );
        assert_eq!(
            before,
            dump(&data),
            "amplified completion must roll back every row"
        );
        connection
            .execute_batch("DROP TRIGGER amplify_complete")
            .unwrap();
        connection
            .execute_batch(
                "CREATE TRIGGER ignore_dispatch_origin BEFORE INSERT ON daemon_config
                 WHEN NEW.key = 'dispatch-reason' BEGIN SELECT RAISE(IGNORE); END",
            )
            .expect("ignore the import origin write");
        let failed = storage
            .finish_import(caller(), input())
            .await
            .expect("completion attempt");
        assert!(
            failed
                .result
                .expect_err("missing origin refuses completion")
                .to_string()
                .contains("dispatch state did not persist")
        );
        assert_eq!(
            before,
            dump(&data),
            "no import effect survives the failed pair write"
        );
        connection
            .execute_batch("DROP TRIGGER ignore_dispatch_origin")
            .expect("remove the synthetic trigger");
        // SQLite total_changes includes rolled-back trigger effects. Advance
        // the observer baseline before measuring the successful transaction.
        storage
            .retained_write(caller(), store::Lane::Entities, None)
            .attempt_unit(Box::new(|_| Ok(())))
            .await
            .unwrap()
            .result
            .unwrap();
        storage
            .finish_import(caller(), input())
            .await
            .unwrap()
            .result
            .unwrap();
        assert!(changes.load(Ordering::SeqCst) <= 1000);
        assert_eq!(
            connection
                .query_row(
                    "SELECT count(*) FROM daemon_config WHERE key='import:synthetic'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        let value: String = connection.query_row("SELECT value FROM project_config WHERE project_id='synthetic' AND key='preapproval'",[],|r|r.get(0)).unwrap();
        assert_eq!(value, "true");
        let bound: (String, i64) = connection
            .query_row(
                "SELECT value,revision FROM daemon_config WHERE key='project-directory'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(bound, (path.to_owned(), 1));
        let pair: (String, i64, String, i64) = connection
            .query_row(
                "SELECT state.value, state.revision, reason.value, reason.revision
               FROM daemon_config AS state, daemon_config AS reason
              WHERE state.key = 'dispatch' AND reason.key = 'dispatch-reason'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .expect("read both rows from the completed import");
        assert_eq!(pair, ("off".into(), 1, "import".into(), 1));
        let registered: String = connection
            .query_row(
                "SELECT group_concat(project_id||'|'||id||'|'||name||'|'||status||'|'||revision) FROM projects",
                [],
                |row| row.get(0),
            )
            .expect("the catalogue row");
        assert_eq!(registered, "synthetic|synthetic|my-project|active|1");
        drop(connection);
        storage.close().await.unwrap();
        let (complete, files) = crate::import::completion::read_completion(
            data.database_path().parent().unwrap(),
            "synthetic",
            source.path(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].path, "state.json");
        assert_eq!(
            files[0].size,
            std::fs::metadata(source.path().join(".orchestry/state.json"))
                .unwrap()
                .len()
        );
        assert_eq!(complete.legacy_files, vec!["state.json"]);
    }

    thread_local! {
        static RECOVERY_TASK_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    thread_local! {
        static TARGET_UPDATES: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    }

    pub(super) fn target_allocation(entity: &Entity) -> (usize, usize) {
        match entity {
            Entity::Agent(agent) => (
                agent.as_ref() as *const _ as usize,
                agent.name.as_ptr() as usize,
            ),
            Entity::Run(run) => (
                run.as_ref() as *const _ as usize,
                run.prompt.as_ptr() as usize,
            ),
            _ => unreachable!(),
        }
    }

    pub(super) fn observe_target_update(original: (usize, usize), returned: &Entity) {
        if let Some(count) = TARGET_UPDATES.get() {
            assert_eq!(
                target_allocation(returned),
                original,
                "state update must return original target allocations"
            );
            TARGET_UPDATES.set(Some(count + 1));
        }
    }

    async fn fixed_point_fixture(
        budget: &crate::import::memory::Budget,
    ) -> (tempfile::TempDir, Arc<preflight::PreparedImport>) {
        let source = tempfile::tempdir().unwrap();
        let tasks = source.path().join(".orchestry/tasks");
        std::fs::create_dir_all(&tasks).unwrap();
        let task = orch_core::test_support::make_task();
        std::fs::write(
            tasks.join(format!("{}.yml", task.id)),
            serde_json::to_vec(&task).unwrap(),
        )
        .unwrap();
        let prepared = Arc::new(
            preflight::prepare(
                source.path().into(),
                preflight::Options::new(budget.clone()),
                Arc::new(preflight::SystemProbe),
            )
            .await
            .unwrap(),
        );
        assert!(!prepared.report.refused());
        (source, prepared)
    }

    #[tokio::test]
    async fn fixed_point_refuses_busy_window_and_inline_objects_before_source_access() {
        let budget = crate::import::memory::Budget::new(Default::default());
        let source = tempfile::tempdir().unwrap();
        let templates = source.path().join(".orchestry/templates");
        std::fs::create_dir_all(&templates).unwrap();
        std::fs::write(templates.join("probe.md"), "small").unwrap();
        let prepared = Arc::new(
            preflight::prepare(
                source.path().into(),
                preflight::Options::new(budget.clone()),
                Arc::new(preflight::SystemProbe),
            )
            .await
            .unwrap(),
        );
        assert!(!prepared.report.refused());
        let source_path = source.path().to_str().unwrap().to_owned();
        let window = Arc::new(ImportReadWindow::inline_only(&budget));
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open_with_memory(
            data.clone(),
            StorageOptions {
                import_read_window: Some(window.clone()),
                ..Default::default()
            },
            SqliteMemory::new(budget.clone()).unwrap(),
        )
        .unwrap();
        originals(&storage, &source_path, prepared.clone()).await;
        for objects in [false, true] {
            let (attempt, session) = storage
                .begin_import_tasks(caller(), source_path.clone())
                .await
                .unwrap();
            attempt.result.unwrap();
            let mut session = session.unwrap();
            let reader = (!objects).then(|| window.borrow(&budget).unwrap());
            if objects {
                rusqlite::Connection::open(data.database_path())
                    .unwrap()
                    .execute(
                        "INSERT INTO blobs VALUES('synthetic',?1,0,'disk',0,NULL)",
                        ["a".repeat(64)],
                    )
                    .unwrap();
            }
            // A bad source must not mask a custody refusal from the queued callback.
            let task_path = source.path().join(".orchestry/templates/probe.md");
            let bytes = std::fs::read(&task_path).unwrap();
            std::fs::remove_file(&task_path).unwrap();
            let result = storage
                .validate_import_source_in_session(&mut session, prepared.clone())
                .await
                .unwrap();
            let detail = result.result.unwrap_err().to_string();
            assert!(
                detail.contains(if objects {
                    "inline import cannot read physical objects"
                } else {
                    "import reader window busy"
                }),
                "{detail}"
            );
            assert!(!session.valid);
            drop(reader);
            std::fs::write(task_path, bytes).unwrap();
            if objects {
                rusqlite::Connection::open(data.database_path())
                    .unwrap()
                    .execute("DELETE FROM blobs WHERE project_id='synthetic'", [])
                    .unwrap();
            }
            assert!(
                window.borrow(&budget).is_ok(),
                "early return releases lease"
            );
        }
        storage.close().await.unwrap();
    }

    async fn fixed_point_ledger(shared: bool) {
        use crate::import::memory::Budget;
        let budget = Budget::new(Default::default());
        let (source, prepared) = fixed_point_fixture(&budget).await;
        let source_path = source.path().to_str().unwrap().to_owned();
        let window = shared.then(|| Arc::new(ImportReadWindow::new(&budget).unwrap()));
        let (_root, data) = crate::sqlite::test_data();
        let armed = Arc::new(AtomicBool::new(false));
        let baseline = Arc::new(AtomicU64::new(0));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (watch, start, observations) = (armed.clone(), baseline.clone(), seen.clone());
        let (ledger, lease) = (budget.clone(), window.clone());
        let storage = SqliteStorage::open_with_memory(
            Arc::new(data),
            StorageOptions {
                import_read_window: window.clone(),
                writer_setup: Some(Box::new(move |connection| {
                    connection
                        .progress_handler(
                            1,
                            Some(move || {
                                if watch.load(Ordering::SeqCst) {
                                    let charge = start
                                        .load(Ordering::SeqCst)
                                        .saturating_sub(ledger.remaining().unwrap());
                                    let busy =
                                        lease.as_ref().is_some_and(|w| w.borrow(&ledger).is_err());
                                    observations.lock().unwrap().push((charge, busy));
                                }
                                false
                            }),
                        )
                        .unwrap();
                })),
                ..Default::default()
            },
            SqliteMemory::new(budget.clone()).unwrap(),
        )
        .unwrap();
        originals(&storage, &source_path, prepared.clone()).await;
        let (attempt, session) = storage
            .begin_import_tasks(caller(), source_path)
            .await
            .unwrap();
        attempt.result.unwrap();
        let mut session = session.unwrap();
        let input = prepared.clone();
        let row = tokio::task::spawn_blocking(move || {
            (0..input.row_count())
                .map(|i| input.load_row(i).unwrap())
                .find(|r| matches!(r.entity, Entity::Task(_)))
                .unwrap()
        })
        .await
        .unwrap();
        let envelope = task_envelope(&row.entity, !shared).unwrap();
        assert_ne!(envelope, task_envelope(&row.entity, shared).unwrap());
        // The window is charged while the session's lease reads, beside the row.
        let capacity = if shared {
            ImportReadWindow::bytes().unwrap()
        } else {
            0
        };
        let expected = capacity + envelope + row._custody.as_ref().unwrap().bytes();
        drop(row);
        // Observe the real row custody and codec charges together at SQL entry.

        baseline.store(budget.remaining().unwrap(), Ordering::SeqCst);
        armed.store(true, Ordering::SeqCst);
        let result = storage
            .validate_import_source_in_session(&mut session, prepared)
            .await
            .unwrap();
        armed.store(false, Ordering::SeqCst);
        result.result.unwrap();
        {
            let samples = seen.lock().unwrap();
            let row_samples: Vec<_> = samples
                .iter()
                .filter(|(charge, _)| *charge == expected)
                .collect();
            assert!(
                !row_samples.is_empty(),
                "missing exact row charge {expected}"
            );
            assert!(
                row_samples.iter().all(|(_, busy)| *busy == shared),
                "row reads lost custody"
            );
        }
        assert!(window.as_ref().is_none_or(|w| w.borrow(&budget).is_ok()));
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn fixed_point_default_session_charges_its_own_window() {
        fixed_point_ledger(false).await;
    }

    #[tokio::test]
    async fn fixed_point_shared_session_holds_window_through_row_reads_without_double_charge() {
        fixed_point_ledger(true).await;
    }

    #[tokio::test]
    async fn fixed_point_projects_each_recovered_target_once_and_reads_native_rows() {
        let source = tempfile::tempdir().unwrap();
        let _fixture = prepared(source.path(), snapshot(), true).await;
        let budget = crate::import::memory::Budget::new(Default::default());
        let prepared = Arc::new(
            preflight::prepare(
                source.path().into(),
                preflight::Options::new(budget.clone()),
                Arc::new(preflight::SystemProbe),
            )
            .await
            .unwrap(),
        );
        assert!(!prepared.report.refused());
        let source_path = source.path().to_str().unwrap().to_owned();
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = SqliteStorage::open_with_memory(
            data.clone(),
            StorageOptions::default(),
            super::super::SqliteMemory::new(budget).unwrap(),
        )
        .unwrap();
        originals(&storage, &source_path, prepared.clone()).await;
        step(&storage, &source_path, prepared.clone())
            .await
            .result
            .unwrap();
        let (attempt, session) = storage
            .begin_import_tasks(caller(), source_path)
            .await
            .unwrap();
        attempt.result.unwrap();
        let mut session = session.unwrap();
        storage
            .retained_write(caller(), store::Lane::Entities, None)
            .attempt_unit(Box::new(|_| {
                crate::import::StatePlan::target_projection_count(Some(0));
                Ok(())
            }))
            .await
            .unwrap()
            .result
            .unwrap();
        storage
            .validate_import_source_in_session(&mut session, prepared.clone())
            .await
            .unwrap()
            .result
            .unwrap();
        let count = Arc::new(AtomicU64::new(0));
        let observed = count.clone();
        storage
            .retained_write(caller(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |_| {
                observed.store(
                    crate::import::StatePlan::target_projection_count(None).unwrap(),
                    Ordering::SeqCst,
                );
                Ok(())
            }))
            .await
            .unwrap()
            .result
            .unwrap();
        assert_eq!(
            count.load(Ordering::SeqCst),
            3,
            "one expected projection for each recovered Task, Agent and Run"
        );
        let before = dump(&data);
        let connection = rusqlite::Connection::open(data.database_path()).unwrap();
        connection
            .execute("UPDATE runs SET branch='corrupted-native-branch'", [])
            .unwrap();
        drop(connection);
        assert_ne!(before, dump(&data));
        let failed = storage
            .validate_import_source_in_session(&mut session, prepared)
            .await
            .unwrap();
        assert!(
            failed.result.is_err(),
            "fixed-point validation must strictly hydrate the native row"
        );
        assert!(!session.valid);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn preserved_state_targets_borrow_original_allocations() {
        let source = tempfile::tempdir().unwrap();
        let prepared = prepared(source.path(), snapshot(), true).await;
        let mut plan = (*prepared.state_plan()).clone();
        let rows = tokio::task::spawn_blocking(move || prepared.load_state_group(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rows.len(), 3);
        for row in &rows {
            let changed = plan.target_or_original(&row.entity);
            assert!(matches!(changed, std::borrow::Cow::Owned(_)));
            assert_ne!(changed.as_ref(), &row.entity);
        }
        for change in &mut plan.changes {
            change.preserve = true;
        }
        for row in &rows {
            let target = plan.target_or_original(&row.entity);
            assert!(
                std::ptr::eq(target.as_ref(), &row.entity),
                "preserved target must borrow original"
            );
            assert_eq!(target.as_ref(), &row.entity);
            assert_eq!(plan.target(&row.entity), row.entity);
        }
        plan.changes.clear();
        plan.index = None;
        for row in &rows {
            let target = plan.target_or_original(&row.entity);
            assert!(
                std::ptr::eq(target.as_ref(), &row.entity),
                "absent change must borrow original"
            );
            assert_eq!(target.as_ref(), &row.entity);
            assert_eq!(plan.target(&row.entity), row.entity);
        }
    }

    #[tokio::test]
    async fn state_update_keeps_original_agent_and_run_targets() {
        let source = tempfile::tempdir().unwrap();
        let prepared = prepared(source.path(), snapshot(), true).await;
        let source_path = source.path().to_str().unwrap().to_owned();
        let (_root, data) = crate::sqlite::test_data();
        let storage = open(Arc::new(data), Arc::new(AtomicU64::new(0)));
        originals(&storage, &source_path, prepared.clone()).await;
        let input = prepared.clone();
        let rows = tokio::task::spawn_blocking(move || input.load_state_group(0))
            .await
            .unwrap()
            .unwrap();
        let plan = prepared.state_plan();
        storage
            .retained_write(caller(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                TARGET_UPDATES.set(Some(0));
                let result = unit.apply_state_step(&source_path, &plan, rows);
                assert_eq!(
                    TARGET_UPDATES.take(),
                    Some(2),
                    "both Agent and Run updates must be observed"
                );
                result
            }))
            .await
            .unwrap()
            .result
            .unwrap();
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn warm_state_digest_uses_the_verified_task_recovery_record() {
        let source = tempfile::tempdir().unwrap();
        let prepared = prepared(source.path(), snapshot(), true).await;
        let source_path = source.path().to_str().unwrap();
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let reads = Arc::new(AtomicU64::new(0));
        let observed = reads.clone();
        let changes = Arc::new(AtomicU64::new(0));
        let measured_changes = changes.clone();
        let mut previous = 0;
        let options = StorageOptions {
            writer_setup: Some(Box::new(|connection| {
                connection.trace_v2(
                rusqlite::trace::TraceEventCodes::SQLITE_TRACE_STMT,
                Some(|event: rusqlite::trace::TraceEvent<'_>| {
                    if let rusqlite::trace::TraceEvent::Stmt(_, sql) = event
                        && sql.starts_with("SELECT id,goal_id,title,description,status,priority,assignee_agent_id,")
                    {
                        RECOVERY_TASK_READS.with(|reads| reads.set(reads.get() + 1));
                    }
                }),
            ).unwrap();
            })),
            writer_commit_probe: Some(Box::new(move |tx| {
                observed.store(
                    RECOVERY_TASK_READS.with(|reads| reads.replace(0)),
                    Ordering::SeqCst,
                );
                measured_changes.store(tx.total_changes() - previous, Ordering::SeqCst);
                previous = tx.total_changes();
                None
            })),
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        originals(&storage, source_path, prepared.clone()).await;
        let (attempt, session) = storage
            .begin_import_state(caller(), source_path.into(), prepared.state_plan())
            .await
            .unwrap();
        attempt.result.unwrap();
        let mut session = session.unwrap();
        let input = prepared.clone();
        let rows = tokio::task::spawn_blocking(move || input.load_state_group_in_session(0))
            .await
            .unwrap()
            .unwrap();
        storage
            .import_state_session_step(&mut session, rows)
            .await
            .unwrap()
            .result
            .unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            2,
            "digest must consume the strictly verified recovery result without a third Task hydration"
        );
        assert!(changes.load(Ordering::SeqCst) <= 1000);
        assert_eq!(session.status().0, 1);
        storage.close().await.unwrap();
        // Cold validation still authenticates the durable recovered checkpoint.
        let storage = open(data.clone(), changes);
        let (attempt, status) = storage
            .check_import_state(caller(), source_path.into(), prepared.state_plan())
            .await
            .unwrap();
        attempt.result.unwrap();
        assert_eq!(status.0, 1);
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        assert_eq!(
            conn.query_row("SELECT status FROM tasks", [], |row| row
                .get::<_, String>(0))
                .unwrap(),
            "cancelled"
        );
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM import_manifest WHERE entity='state_task'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            1
        );
        drop(conn);
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn state_matched_group_reopens_preserves_outcome_absence_and_replay_writes_zero() {
        let source = tempfile::tempdir().unwrap();
        let prepared = prepared(source.path(), snapshot(), true).await;
        let source_path = source.path().to_str().unwrap();
        let (_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let changes = Arc::new(AtomicU64::new(0));
        let mut storage = open(data.clone(), changes.clone());
        originals(&storage, source_path, prepared.clone()).await;
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        conn.execute_batch("UPDATE counters SET value=value+100 WHERE name LIKE 'claimed_run:%' OR name='position:run'; UPDATE task_epochs SET next_epoch=next_epoch+100;").unwrap();
        drop(conn);
        let mut budgets = Vec::new();
        loop {
            let (attempt, status) = storage
                .check_import_state(caller(), source_path.into(), prepared.state_plan())
                .await
                .unwrap();
            attempt.result.unwrap();
            if status.2 {
                break;
            }
            step(&storage, source_path, prepared.clone())
                .await
                .result
                .unwrap();
            budgets.push(changes.load(Ordering::SeqCst));
            assert!(*budgets.last().unwrap() <= 1000);
            storage.close().await.unwrap();
            storage = open(data.clone(), changes.clone());
        }
        let plan = prepared.state_plan();
        let rows = {
            let p = prepared.clone();
            tokio::task::spawn_blocking(move || p.load_state_group(0))
                .await
                .unwrap()
                .unwrap()
        };
        for row in rows {
            storage
                .validate_recovered_import_row(caller(), source_path.into(), plan.clone(), row)
                .await
                .unwrap()
                .result
                .unwrap();
        }
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_retry("survivor").await.unwrap(),
            Some(plan.retries[0].clone())
        );
        assert!(view.read_retry("tsk_test1").await.unwrap().is_none());
        assert!(view.get(EntityKind::Task, "tsk_test1").await.is_err());
        drop(view);
        let before = dump(&data);
        step(&storage, source_path, prepared.clone())
            .await
            .result
            .unwrap();
        assert_eq!(changes.load(Ordering::SeqCst), 0);
        assert_eq!(dump(&data), before);
        storage.close().await.unwrap();
        let conn = rusqlite::Connection::open_with_flags(
            data.database_path(),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(
            conn.query_row("SELECT status FROM tasks", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "cancelled"
        );
        assert_eq!(
            conn.query_row("SELECT status FROM runs", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "cancelled"
        );
        assert_eq!(conn.query_row("SELECT count(*) FROM runs WHERE finished_at IS NULL AND tokens_input IS NULL AND tokens_output IS NULL AND tokens_reasoning IS NULL AND tokens_cache_read IS NULL AND tokens_cache_write IS NULL AND model IS NULL AND adapter_version IS NULL",[],|r|r.get::<_,i64>(0)).unwrap(),1);
        assert_eq!(
            conn.query_row("SELECT count(*) FROM task_labels", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1001
        );
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM counters WHERE name LIKE 'total:%'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            9
        );
        assert_eq!(
            conn.query_row(
                "SELECT value FROM counters WHERE name='total:runs'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            7
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM leases", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            conn.query_row("SELECT count(*) FROM intents", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(conn.query_row("SELECT min(value) FROM counters WHERE name LIKE 'claimed_run:%' OR name='position:run'",[],|r|r.get::<_,i64>(0)).unwrap(),101);
        assert_eq!(
            conn.query_row("SELECT next_epoch FROM task_epochs", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            102
        );
        drop(conn);
        // A separate disposable SQL observation opens the ordinary typed reader
        // only after removing the unpublished barrier in this test destination.
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        conn.execute_batch("DELETE FROM daemon_config WHERE key='import:synthetic'")
            .unwrap();
        drop(conn);
        let storage = open(data.clone(), changes);
        let view = storage.read(caller()).await.unwrap();
        let record = view
            .get(EntityKind::Task, "tsk_test1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(record.revision.get(), 2);
        assert_eq!(record.position, 1);
        let Entity::Task(task) = record.entity else {
            panic!()
        };
        assert_eq!(task.status, orch_domain::TaskStatus::Cancelled);
        assert_eq!(task.labels.len(), 1001);
        let run = view
            .get(EntityKind::Run, "run_test1")
            .await
            .unwrap()
            .unwrap();
        let Entity::Run(run) = run.entity else {
            panic!()
        };
        assert_eq!(run.error.as_deref(), Some("Orchestrator restarted"));
        assert!(run.finished_at.is_none());
        let config = view
            .get(EntityKind::Config, "onboarding_completed")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(config.position, plan.onboarding_position);
        assert_eq!(config.revision, Revision::ONE);
        drop(view);
        storage.close().await.unwrap();
        eprintln!("state matched physical commits={budgets:?}");
    }

    #[tokio::test]
    async fn retry_batches_count_exactly_1000_physical_rows_and_finish_above_1000() {
        for count in [999, 1000, 1998] {
            let source = tempfile::tempdir().unwrap();
            let queue: Vec<_> = (0..count).map(|i|json!({"task_id":format!("retry{i}"),"attempt":1,"due_at":"bad","error":""})).collect();
            let stats = if count == 999 {
                json!({"total_runs":i64::MAX,"total_tasks_completed":i64::MAX,"total_tasks_failed":i64::MAX,"total_runtime_ms":i64::MAX,"total_tokens":{"input":i64::MAX,"output":0,"reasoning":0,"total":i64::MAX,"cache_read":i64::MAX,"cache_write":i64::MAX}})
            } else {
                json!({})
            };
            let prepared = prepared(
                source.path(),
                json!({"retry_queue":queue,"onboardingCompleted":"true","stats":stats}),
                false,
            )
            .await;
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let changes = Arc::new(AtomicU64::new(0));
            let storage = open(data.clone(), changes.clone());
            let path = source.path().to_str().unwrap();
            originals(&storage, path, prepared.clone()).await;
            let mut budgets = Vec::new();
            loop {
                let (attempt, status) = storage
                    .check_import_state(caller(), path.into(), prepared.state_plan())
                    .await
                    .unwrap();
                attempt.result.unwrap();
                if status.2 {
                    break;
                }
                step(&storage, path, prepared.clone()).await.result.unwrap();
                budgets.push(changes.load(Ordering::SeqCst));
            }
            assert_eq!(budgets[0], 1000);
            assert!(budgets.iter().sum::<u64>() > 1000);
            assert!(budgets.iter().all(|v| *v <= 1000));
            step(&storage, path, prepared.clone()).await.result.unwrap();
            assert_eq!(changes.load(Ordering::SeqCst), 0);
            storage.close().await.unwrap();
            let conn = rusqlite::Connection::open_with_flags(
                data.database_path(),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            assert_eq!(
                conn.query_row("SELECT count(*) FROM retry_queue", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                count
            );
            assert_eq!(
                conn.query_row(
                    "SELECT count(*) FROM counters WHERE name LIKE 'total:%' AND value=0",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
                if count == 999 { 2 } else { 9 }
            );
            assert_eq!(conn.query_row("SELECT count(*) FROM counters WHERE name LIKE 'total:%' AND value=9223372036854775807",[],|r|r.get::<_,i64>(0)).unwrap(),if count==999 {7}else{0});
            eprintln!("state retries={count} physical commits={budgets:?}");
        }
    }

    #[tokio::test]
    async fn group_and_final_checkpoint_faults_roll_back_and_committed_prefix_drift_refuses() {
        for fault in ["group", "final", "prefix"] {
            let source = tempfile::tempdir().unwrap();
            let prepared = prepared(source.path(), snapshot(), true).await;
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let changes = Arc::new(AtomicU64::new(0));
            let mut storage = open(data.clone(), changes.clone());
            let path = source.path().to_str().unwrap();
            originals(&storage, path, prepared.clone()).await;
            storage.close().await.unwrap();
            let conn = rusqlite::Connection::open(data.database_path()).unwrap();
            if fault == "group" {
                conn.execute_batch("CREATE TRIGGER fail_state BEFORE INSERT ON import_manifest WHEN NEW.entity='state_task' BEGIN SELECT RAISE(ABORT,'state group fault'); END;").unwrap();
            }
            drop(conn);
            storage = open(data.clone(), changes.clone());
            if fault == "group" {
                let before = dump(&data);
                let attempt = step(&storage, path, prepared.clone()).await;
                assert!(attempt.result.is_err());
                assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::RolledBack);
                assert_eq!(dump(&data), before);
                storage.close().await.unwrap();
                let conn = rusqlite::Connection::open(data.database_path()).unwrap();
                conn.execute_batch("DROP TRIGGER fail_state").unwrap();
                drop(conn);
                storage = open(data.clone(), changes.clone());
            }
            step(&storage, path, prepared.clone()).await.result.unwrap();
            if fault == "prefix" {
                storage.close().await.unwrap();
                let conn = rusqlite::Connection::open(data.database_path()).unwrap();
                conn.execute_batch("UPDATE tasks SET revision=revision+1")
                    .unwrap();
                drop(conn);
                storage = open(data.clone(), changes);
                let before = dump(&data);
                let (attempt, _) = storage
                    .check_import_state(caller(), path.into(), prepared.state_plan())
                    .await
                    .unwrap();
                assert!(attempt.result.is_err());
                assert_eq!(dump(&data), before);
                storage.close().await.unwrap();
                continue;
            }
            step(&storage, path, prepared.clone()).await.result.unwrap();
            storage.close().await.unwrap();
            let conn = rusqlite::Connection::open(data.database_path()).unwrap();
            if fault == "final" {
                conn.execute_batch("CREATE TRIGGER fail_state BEFORE UPDATE ON daemon_config WHEN NEW.key='import-state:synthetic' BEGIN SELECT RAISE(ABORT,'state final fault'); END;").unwrap();
            }
            drop(conn);
            storage = open(data.clone(), changes.clone());
            if fault == "final" {
                let before = dump(&data);
                let attempt = step(&storage, path, prepared.clone()).await;
                assert!(attempt.result.is_err());
                assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::RolledBack);
                assert_eq!(dump(&data), before);
                storage.close().await.unwrap();
                let conn = rusqlite::Connection::open(data.database_path()).unwrap();
                conn.execute_batch("DROP TRIGGER fail_state").unwrap();
                drop(conn);
                storage = open(data.clone(), changes);
            }
            step(&storage, path, prepared.clone()).await.result.unwrap();
            storage.close().await.unwrap();
        }
    }
    #[tokio::test]
    async fn state_session_matches_cold_steps_and_rejects_failed_or_foreign_authority() {
        let source = tempfile::tempdir().unwrap();
        let prepared = prepared(source.path(), snapshot(), true).await;
        let path = source.path().to_str().unwrap();
        let (_cold_root, cold_data) = crate::sqlite::test_data();
        let cold_data = Arc::new(cold_data);
        let cold = open(cold_data.clone(), Arc::new(AtomicU64::new(0)));
        originals(&cold, path, prepared.clone()).await;
        while !cold
            .check_import_state(caller(), path.into(), prepared.state_plan())
            .await
            .unwrap()
            .1
            .2
        {
            step(&cold, path, prepared.clone()).await.result.unwrap();
        }
        cold.close().await.unwrap();

        let (_warm_root, warm_data) = crate::sqlite::test_data();
        let warm_data = Arc::new(warm_data);
        let mutations = Arc::new(AtomicU64::new(0));
        let warm = open(warm_data.clone(), mutations.clone());
        originals(&warm, path, prepared.clone()).await;
        let (attempt, session) = warm
            .begin_import_state(caller(), path.into(), prepared.state_plan())
            .await
            .unwrap();
        attempt.result.unwrap();
        let mut session = session.unwrap();
        while !session.status().2 {
            let rows = if session.status().0 < prepared.state_plan().groups {
                let input = prepared.clone();
                let group = session.status().0;
                tokio::task::spawn_blocking(move || input.load_state_group_in_session(group))
                    .await
                    .unwrap()
                    .unwrap()
            } else {
                Vec::new()
            };
            warm.import_state_session_step(&mut session, rows)
                .await
                .unwrap()
                .result
                .unwrap();
            assert!(mutations.load(Ordering::SeqCst) <= 1000);
        }
        warm.check_import_state(caller(), path.into(), prepared.state_plan())
            .await
            .unwrap()
            .0
            .result
            .unwrap();
        warm.close().await.unwrap();
        // Separate fresh destinations intentionally have different lineage.
        // The fixed test clock leaves every imported value comparable.
        assert_eq!(dump_inner(&cold_data, true), dump_inner(&warm_data, true));

        // A session is tied to one opened storage owner, even after completion.
        let reopened = open(warm_data.clone(), Arc::new(AtomicU64::new(0)));
        let before = dump(&warm_data);
        assert!(
            reopened
                .import_state_session_step(&mut session, Vec::new())
                .await
                .is_err()
        );
        assert_eq!(dump(&warm_data), before);
        reopened.close().await.unwrap();

        // A rollback poisons authority; cold resume can rebuild after repair.
        let (_fault_root, fault_data) = crate::sqlite::test_data();
        let fault_data = Arc::new(fault_data);
        let storage = open(fault_data.clone(), Arc::new(AtomicU64::new(0)));
        originals(&storage, path, prepared.clone()).await;
        let (_, session) = storage
            .begin_import_state(caller(), path.into(), prepared.state_plan())
            .await
            .unwrap();
        let mut session = session.unwrap();
        let before = dump(&fault_data);
        let attempt = storage
            .import_state_session_step(&mut session, Vec::new())
            .await
            .unwrap();
        assert!(attempt.result.is_err());
        assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::RolledBack);
        assert!(!session.valid);
        assert!(
            storage
                .import_state_session_step(&mut session, {
                    let input = prepared.clone();
                    tokio::task::spawn_blocking(move || input.load_state_group(0))
                        .await
                        .unwrap()
                        .unwrap()
                })
                .await
                .is_err()
        );
        assert_eq!(dump(&fault_data), before);
        storage.close().await.unwrap();
        let storage = open(fault_data, Arc::new(AtomicU64::new(0)));
        let (attempt, session) = storage
            .begin_import_state(caller(), path.into(), prepared.state_plan())
            .await
            .unwrap();
        attempt.result.unwrap();
        assert_eq!(session.unwrap().status(), (0, 0, false));
        storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn state_session_retry_work_scales_and_cold_transitions_stay_constant() {
        use crate::import::work::{self, Counter};
        let mut evidence = Vec::new();
        for count in [1000, 2000, 4000] {
            work::reset();
            let source = tempfile::tempdir().unwrap();
            let queue: Vec<_> = (0..count).map(|i| json!({"task_id":format!("retry{i}"),"attempt":1,"due_at":"bad","error":""})).collect();
            let prepared = prepared(source.path(), json!({"retry_queue":queue}), false).await;
            let path = source.path().to_str().unwrap();
            let (_root, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let mutations = Arc::new(AtomicU64::new(0));
            let storage = open(data.clone(), mutations.clone());
            originals(&storage, path, prepared.clone()).await;
            let (attempt, session) = storage
                .begin_import_state(caller(), path.into(), prepared.state_plan())
                .await
                .unwrap();
            attempt.result.unwrap();
            let mut session = session.unwrap();
            while !session.status().2 {
                storage
                    .import_state_session_step(&mut session, Vec::new())
                    .await
                    .unwrap()
                    .result
                    .unwrap();
                assert!(mutations.load(Ordering::SeqCst) <= 1000);
            }
            storage.close().await.unwrap();
            let storage = open(data, Arc::new(AtomicU64::new(0)));
            let (attempt, status) = storage
                .check_import_state(caller(), path.into(), prepared.state_plan())
                .await
                .unwrap();
            attempt.result.unwrap();
            assert_eq!(status, (0, count, true));
            evidence.push((
                work::get(Counter::StatePrefixRowsRevisited),
                work::get(Counter::StateColdTransitions),
            ));
            storage.close().await.unwrap();
        }
        eprintln!("state retry-only work/cold 1x/2x/4x={evidence:?}");
        assert_eq!(evidence, [(1000, 2), (2000, 2), (4000, 2)]);
    }

    // Native recovery must not search all identities or revalidate all committed
    // groups at every step. Retry-only scaling cannot catch those regressions.
    #[tokio::test]
    async fn native_state_work_scales_and_cold_transitions_stay_constant() {
        use crate::import::work::{self, Counter};
        for matched in [true, false] {
            let mut evidence = Vec::new();
            for count in [64, 128, 256] {
                work::reset();
                let source = tempfile::tempdir().unwrap();
                let orch = source.path().join(".orchestry");
                for dir in ["tasks", "agents", "runs"] {
                    std::fs::create_dir_all(orch.join(dir)).unwrap();
                }
                let mut running = serde_json::Map::new();
                for i in (0..count).rev() {
                    let mut task = orch_core::test_support::make_task();
                    task.id = format!("tsk_native{i:04}");
                    task.status = orch_domain::TaskStatus::InProgress;
                    task.labels = (0..if i == 0 { 1001 } else { 2 })
                        .map(|j| format!("label{j}"))
                        .collect();
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = format!("agt_native{i:04}");
                    agent.config.approval_policy = None;
                    agent.status = orch_domain::AgentStatus::Running;
                    agent.current_task = Some(task.id.clone());
                    let mut run = orch_core::test_support::make_run();
                    run.id = format!("run_native{i:04}");
                    run.task_id = task.id.clone();
                    run.agent_id = agent.id.clone();
                    run.status = if matched {
                        orch_domain::RunStatus::Running
                    } else {
                        orch_domain::RunStatus::Preparing
                    };
                    running.insert(
                        task.id.clone(),
                        json!({"task_id":task.id,"agent_id":agent.id,"run_id":run.id,
                    "pid":2147483647u32,"started_at":"opaque","last_event_at":"opaque"}),
                    );
                    for (dir, id, value, ext) in [
                        (
                            "tasks",
                            task.id.clone(),
                            serde_json::to_value(task).unwrap(),
                            "yml",
                        ),
                        (
                            "agents",
                            agent.id.clone(),
                            serde_json::to_value(agent).unwrap(),
                            "yml",
                        ),
                        (
                            "runs",
                            run.id.clone(),
                            serde_json::to_value(run).unwrap(),
                            "json",
                        ),
                    ] {
                        std::fs::write(
                            orch.join(dir).join(format!("{id}.{ext}")),
                            serde_json::to_vec(&value).unwrap(),
                        )
                        .unwrap();
                    }
                }
                let queue: Vec<_> = (0..count).map(|i| json!({"task_id":format!("retry{i:04}"),"attempt":1,"due_at":"bad","error":"retry"})).collect();
                if matched {
                    std::fs::write(
                        orch.join("state.json"),
                        serde_json::to_vec(&json!({"running":running,"retry_queue":queue}))
                            .unwrap(),
                    )
                    .unwrap();
                }
                let dry = preflight::preflight(
                    source.path().into(),
                    Default::default(),
                    Arc::new(preflight::SystemProbe),
                )
                .await
                .unwrap();
                assert!(!dry.refused(), "{dry:?}");
                let input = Arc::new(
                    preflight::prepare(
                        source.path().into(),
                        Default::default(),
                        Arc::new(preflight::SystemProbe),
                    )
                    .await
                    .unwrap(),
                );
                assert!(!input.report.refused(), "{:?}", input.report);
                let plan = input.state_plan();
                assert_eq!(
                    (plan.groups, plan.changes.len()),
                    (count, if matched { count * 3 } else { count })
                );
                let path = source.path().to_str().unwrap();
                let (_root, data) = crate::sqlite::test_data();
                let data = Arc::new(data);
                let mutations = Arc::new(AtomicU64::new(0));
                let storage = open(data.clone(), mutations.clone());
                let (attempt, tasks) = storage
                    .begin_import_tasks(caller(), path.into())
                    .await
                    .unwrap();
                attempt.result.unwrap();
                let mut tasks = tasks.unwrap();
                storage
                    .check_import_state(caller(), path.into(), plan.clone())
                    .await
                    .unwrap()
                    .0
                    .result
                    .unwrap();
                input.verify_state_source().unwrap();
                for index in 0..input.row_count() {
                    let p = input.clone();
                    let row = tokio::task::spawn_blocking(move || p.load_row(index))
                        .await
                        .unwrap()
                        .unwrap();
                    if row.entity.kind() == EntityKind::Run
                        || (matched
                            && matches!(row.entity.kind(), EntityKind::Task | EntityKind::Agent))
                    {
                        assert!(plan.group_for(&row.entity).is_some());
                        assert_ne!(plan.target(&row.entity), row.entity);
                    }
                    if row.entity.kind() == EntityKind::Task {
                        let (attempt, mut sealed) = storage
                            .stage_import_task_in_session(&mut tasks, row, false)
                            .await
                            .unwrap();
                        attempt.result.unwrap();
                        while !sealed {
                            let (attempt, done) = storage
                                .continue_import_task_in_session(&mut tasks)
                                .await
                                .unwrap();
                            attempt.result.unwrap();
                            sealed = done;
                        }
                    } else {
                        storage
                            .import_batch(
                                caller(),
                                ImportBatch {
                                    source: path.into(),
                                    rows: vec![row],
                                },
                            )
                            .await
                            .unwrap()
                            .result
                            .unwrap();
                    }
                    assert!(mutations.load(Ordering::SeqCst) <= 1000);
                }
                let (attempt, session) = storage
                    .begin_import_state(caller(), path.into(), plan.clone())
                    .await
                    .unwrap();
                attempt.result.unwrap();
                let mut session = session.unwrap();
                while !session.status().2 {
                    let rows = if session.status().0 < count {
                        let p = input.clone();
                        let group = session.status().0;
                        tokio::task::spawn_blocking(move || p.load_state_group_in_session(group))
                            .await
                            .unwrap()
                            .unwrap()
                    } else {
                        Vec::new()
                    };
                    storage
                        .import_state_session_step(&mut session, rows)
                        .await
                        .unwrap()
                        .result
                        .unwrap();
                    assert!(mutations.load(Ordering::SeqCst) <= 1000);
                }
                storage
                    .check_import_state(caller(), path.into(), plan)
                    .await
                    .unwrap()
                    .0
                    .result
                    .unwrap();
                input.verify_state_source().unwrap();
                storage.close().await.unwrap();
                let resumed = Arc::new(
                    preflight::prepare(
                        source.path().into(),
                        Default::default(),
                        Arc::new(preflight::SystemProbe),
                    )
                    .await
                    .unwrap(),
                );
                let storage = open(data.clone(), mutations.clone());
                storage
                    .check_import_source(caller(), path.into(), resumed.inventory())
                    .await
                    .unwrap()
                    .result
                    .unwrap();
                storage
                    .begin_import_tasks(caller(), path.into())
                    .await
                    .unwrap()
                    .0
                    .result
                    .unwrap();
                let plan = resumed.state_plan();
                let (attempt, status) = storage
                    .check_import_state(caller(), path.into(), plan.clone())
                    .await
                    .unwrap();
                attempt.result.unwrap();
                assert_eq!(status, (count, if matched { count } else { 0 }, true));
                for index in 0..resumed.row_count() {
                    let p = resumed.clone();
                    let row = tokio::task::spawn_blocking(move || p.load_row(index))
                        .await
                        .unwrap()
                        .unwrap();
                    if plan.group_for(&row.entity).is_some() {
                        storage
                            .validate_recovered_import_row(caller(), path.into(), plan.clone(), row)
                            .await
                            .unwrap()
                            .result
                            .unwrap();
                    } else {
                        storage
                            .validate_import_batch(
                                caller(),
                                ImportBatch {
                                    source: path.into(),
                                    rows: vec![row],
                                },
                            )
                            .await
                            .unwrap()
                            .result
                            .unwrap();
                    }
                    assert_eq!(mutations.load(Ordering::SeqCst), 0);
                }
                resumed.verify_state_source().unwrap();
                // A staged appended Task must not overlap a committed recovery key.
                // Check first/last matching keys and an unrelated key through the
                // production checkpoint path, including its retained cursor parser.
                let input = resumed.clone();
                let row = tokio::task::spawn_blocking(move || {
                    (0..input.row_count())
                        .map(|i| input.load_row(i).unwrap())
                        .find(|row| row.entity.kind() == EntityKind::Task)
                        .unwrap()
                })
                .await
                .unwrap();
                let pin = row.task_source.unwrap();
                for (id, overlap) in [
                    ("tsk_native0000".to_owned(), matched),
                    (format!("tsk_native{:04}", count - 1), matched),
                    ("unrelated".to_owned(), false),
                ] {
                    let conn = rusqlite::Connection::open(data.database_path()).unwrap();
                    let value: String = conn
                        .query_row(
                            "SELECT value FROM daemon_config WHERE key='import:synthetic'",
                            [],
                            |r| r.get(0),
                        )
                        .unwrap();
                    let mut progress: super::ImportProgress = serde_json::from_str(&value).unwrap();
                    progress.version = Some(1);
                    progress.task_rank = Some(pin.rank);
                    progress.task_inventory = Some(pin.inventory.clone());
                    progress.task = Some(super::TaskStage {
                        id,
                        sha256: "0".repeat(64),
                        source: pin.clone(),
                        position: pin.rank,
                        phase: "labels".into(),
                        next: 0,
                        encoding: "test".into(),
                    });
                    conn.execute(
                        "UPDATE daemon_config SET value=?1 WHERE key='import:synthetic'",
                        [progress.encode().unwrap()],
                    )
                    .unwrap();
                    drop(conn);
                    let before = dump(&data);
                    let plan = plan.clone();
                    let source = path.to_owned();
                    let attempt = storage
                        .retained_write(caller(), store::Lane::Entities, None)
                        .attempt_unit(Box::new(move |unit| {
                            unit.state_checkpoint(&source, &plan).map(|_| ())
                        }))
                        .await
                        .unwrap();
                    assert_eq!(attempt.result.is_err(), overlap);
                    assert_eq!(dump(&data), before);
                }
                storage.close().await.unwrap();
                let conn = rusqlite::Connection::open(data.database_path()).unwrap();
                for table in ["tasks", "runs"] {
                    assert_eq!(
                        conn.query_row(
                            &format!("SELECT count(*) FROM {table} WHERE status='cancelled'"),
                            [],
                            |r| r.get::<_, i64>(0)
                        )
                        .unwrap(),
                        if table == "runs" || matched {
                            count as i64
                        } else {
                            0
                        }
                    );
                }
                assert_eq!(
                    conn.query_row(
                        "SELECT count(*) FROM agents WHERE status='idle' AND current_task IS NULL",
                        [],
                        |r| r.get::<_, i64>(0)
                    )
                    .unwrap(),
                    if matched { count as i64 } else { 0 }
                );
                assert_eq!(
                    conn.query_row("SELECT count(*) FROM retry_queue", [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    if matched { count as i64 } else { 0 }
                );
                evidence.push((
                    work::get(Counter::StatePrefixRowsRevisited),
                    work::get(Counter::StatePlanRowsEncoded),
                    work::get(Counter::StateSourceBytesHashed),
                    work::get(Counter::StateLookupRowsVisited),
                    work::get(Counter::StateColdTransitions),
                    work::get(Counter::ColdTransitions),
                    work::get(Counter::StateIndexKeyBytes),
                    work::get(Counter::StageRowsRevisited),
                    work::get(Counter::PlanRowsEncoded),
                    work::get(Counter::AccountingScans),
                ));
            }
            eprintln!(
                "native state matched={matched} prefix/plan/source/scan/state-cold/task-cold/key-bytes/stage/task-plan/accounting 1x/2x/4x={evidence:?}"
            );
            for row in &evidence {
                assert_eq!(row.3, 0, "source-sized identity lookup remains");
                assert!(row.4 <= 4 && row.5 <= 2, "spurious cold transition");
            }
            for pair in evidence.windows(2) {
                assert!(pair[1].0 <= 2 * pair[0].0 + 64);
                assert!(pair[1].1 <= 2 * pair[0].1 + 64);
                assert!(pair[1].2 <= 2 * pair[0].2 + 1024);
                assert!(pair[1].6 <= 2 * pair[0].6 + 1024);
                assert!(pair[1].7 <= 2 * pair[0].7 + 1024);
                assert!(pair[1].8 <= 2 * pair[0].8 + 1024);
                assert_eq!(pair[0].9, pair[1].9);
                assert_eq!((pair[0].4, pair[0].5), (pair[1].4, pair[1].5));
            }
        }
    }

    #[tokio::test]
    async fn state_streamed_digest_preserves_legacy_checkpoint_bytes() {
        use sha2::{Digest, Sha256};
        let source = tempfile::tempdir().unwrap();
        let prepared = prepared(source.path(), snapshot(), true).await;
        let plan = prepared.state_plan();
        let changes: Vec<_> = plan
            .changes
            .iter()
            .map(|c| (c.kind, &c.id, c.group, c.orphan_run, c.preserve))
            .collect();
        let retries: Vec<_> = plan
            .retries
            .iter()
            .map(|r| (&r.task, r.attempt, r.due_at, &r.error))
            .collect();
        let bytes = serde_json::to_vec(&(
            1,
            &plan.source,
            changes,
            plan.groups,
            retries,
            &plan.totals,
            plan.onboarding,
            plan.onboarding_position,
        ))
        .unwrap();
        let expected = format!("{:x}", Sha256::digest(bytes));
        assert_eq!(plan.digest().unwrap(), expected);
        let mut uncached = (*plan).clone();
        uncached.fingerprint = None;
        assert_eq!(uncached.digest().unwrap(), expected);
        assert_eq!(plan.group_changes(0).len(), 3);
        assert!(plan.group_changes(plan.groups).is_empty());
    }
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct EventProgress {
    source: String,
    hash: String,
    run: String,
    items: u64,
    events: u64,
    gaps: u64,
    last: u64,
    complete: bool,
}
fn event_key(project: &str, run: &str) -> store::Result<String> {
    serde_json::to_string(&(project, run))
        .map(|key| format!("import-events:{key}"))
        .map_err(|_| backend("event progress key encoding failed"))
}
impl SqliteStorage {
    /// Validate every retained event source and physical prefix before new rows.
    pub async fn check_import_events(
        &self,
        caller: Caller,
        source: String,
        inventory: crate::import::EventInventory,
    ) -> store::Result<WriteAttempt> {
        let inventory = crate::import::AdmittedEventInventory::build(
            self.owner.shared.memory.budget(),
            inventory.iter(),
        )
        .map_err(catalogue_error)?;
        self.check_import_events_with_inventory(caller, source, inventory)
            .await
    }

    /// Selected event catalogue, distinct from entity and attachment keys.
    pub async fn check_import_events_with_inventory(
        &self,
        caller: Caller,
        source: String,
        inventory: crate::import::AdmittedEventInventory,
    ) -> store::Result<WriteAttempt> {
        if !inventory.uses_budget(self.owner.shared.memory.budget()) {
            return Err(backend("inventory belongs to another import invocation"));
        }

        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                unit.check_event_inventory(&source, inventory.as_catalogue())
            }))
            .await
    }
    /// Offline historical import. This never creates a lease or calls the
    /// ordinary collector's lease-authorized append operation.
    pub async fn import_events(
        &self,
        caller: Caller,
        batch: crate::import::ImportEventBatch,
        check_only: bool,
    ) -> store::Result<WriteAttempt> {
        self.owner.shared.require_import_physical()?;
        let shared = self.owner.shared.clone();
        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                unit.apply_event_batch(batch, check_only, &shared.disk)
            }))
            .await
    }
}
impl Unit<'_, '_> {
    fn check_event_inventory(
        &mut self,
        source: &str,
        inventory: &crate::import::EventInventory,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            if !matches!(self.caller().principal, Principal::Owner { .. }) {
                return Err(backend("event import requires owner").into());
            }
            let mut statement = self.tx.compiled_prepare(
                "SELECT key,value FROM daemon_config WHERE substr(key,1,14)='import-events:'",
            )?;
            let rows = statement.query_map([], |r| {
                Ok((
                    progress_bounds::bounded_column(r, 0, 4096)?,
                    progress_bounds::checkpoint_row(r, 1, source, "event")?,
                ))
            })?;
            for row in rows {
                let (key, value) = row?;
                let p: EventProgress =
                    serde_json::from_str(&value).map_err(|_| backend("invalid event progress"))?;
                if key != event_key(&self.caller().project, &p.run)?
                    || p.source != source
                    || inventory.get(&p.run) != Some(&p.hash)
                    || Some(p.items) != p.events.checked_add(p.gaps)
                    || [p.items, p.events, p.gaps, p.last]
                        .iter()
                        .any(|v| *v > i64::MAX as u64)
                {
                    return Err(backend("event source/progress changed").into());
                }
                let counts:(i64,i64)=self.tx.compiled_row("SELECT (SELECT count(*) FROM run_events WHERE project_id=?1 AND run_id=?2),(SELECT count(*) FROM run_event_gaps WHERE project_id=?1 AND run_id=?2)",params![self.caller().project,p.run],|r|Ok((r.get(0)?,r.get(1)?)))?;
                if counts != (p.events as i64, p.gaps as i64) {
                    return Err(backend("event prefix rows missing or unaccounted").into());
                }
                let last: i64 = self.tx.compiled_row("SELECT max(coalesce((SELECT max(seq) FROM run_events WHERE project_id=?1 AND run_id=?2),0),coalesce((SELECT max(after_seq+dropped) FROM run_event_gaps WHERE project_id=?1 AND run_id=?2),0))",params![self.caller().project,p.run],|r|r.get(0))?;
                if last != p.last as i64 {
                    return Err(backend("event last physical line differs").into());
                }
            }
            let mut statement=self.tx.compiled_prepare("SELECT run_id FROM run_events WHERE project_id=?1 UNION SELECT run_id FROM run_event_gaps WHERE project_id=?1")?;
            for row in statement.query_map([&self.caller().project], |r| r.get::<_, String>(0))? {
                let run = row?;
                let known: bool = self.tx.compiled_row(
                    "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",
                    [event_key(&self.caller().project, &run)?],
                    |r| r.get(0),
                )?;
                if !known || !inventory.contains_key(&run) {
                    return Err(backend("unaccounted event rows").into());
                }
            }
            Ok(())
        })();
        self.observed(result)
    }
    fn apply_event_batch(
        &mut self,
        batch: crate::import::ImportEventBatch,
        check_only: bool,
        disk: &crate::blob::DiskBlobStore,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            use super::super::events::encoded::EncodedEvent;
            use crate::import::ImportEvent;
            if !matches!(self.caller().principal, Principal::Owner { .. })
                || !std::path::Path::new(&batch.source).is_absolute()
                || batch.items.len() > 64
                || batch.sha256.len() != 64
                || !batch
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(backend("invalid event import batch").into());
            }
            let project = self.caller().project.clone();
            let marker: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [format!("import:{project}")],
                    |r| progress_bounds::row(r, 0, &batch.source),
                )
                .optional()?;
            let progress = ImportProgress::parse(marker.as_deref(), &batch.source)?;
            if !check_only && (marker.is_none() || progress.task.is_some()) {
                return Err(backend("event import requires sealed unfinished native rows").into());
            }
            let key = event_key(&project, &batch.run)?;
            let raw: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [&key],
                    |r| progress_bounds::checkpoint_row(r, 0, &batch.source, "event"),
                )
                .optional()?;
            let mut p: EventProgress = match raw {
                Some(raw) => {
                    serde_json::from_str(&raw).map_err(|_| backend("invalid event progress"))?
                }
                None => EventProgress {
                    source: batch.source.clone(),
                    hash: batch.sha256.clone(),
                    run: batch.run.clone(),
                    ..Default::default()
                },
            };
            if p.source != batch.source
                || p.hash != batch.sha256
                || p.run != batch.run
                || batch.offset > p.items && !check_only
            {
                return Err(backend("event source or prefix changed").into());
            }
            let before = self.tx.total_changes();
            for (index, item) in batch.items.iter().enumerate() {
                let ordinal = batch.offset + index as u64;
                let retained = ordinal < p.items;
                if p.complete && !retained {
                    return Err(backend("complete event prefix is shorter than source").into());
                }
                let (first, last) = match item {
                    ImportEvent::Event { line, .. } => (*line, *line),
                    ImportEvent::Gap { first, last } => (*first, *last),
                };
                if first == 0 || last < first || last > i64::MAX as u64 {
                    return Err(backend("invalid event line interval").into());
                }
                match item {
                    ImportEvent::Event { line, value } => {
                        let encoded = EncodedEvent::encode(
                            &store::events::SequencedEvent {
                                seq: *line,
                                event: value.clone(),
                            },
                            1_048_576,
                        )
                        .ok_or_else(|| backend("event encoding exceeded bound"))?;
                        let found = super::super::events::encoded::matches(
                            self.tx, &project, &batch.run, &encoded, disk,
                        )
                        .map_err(super::super::events::execution)?;
                        if retained && found != Some(true) || !retained && found.is_some() {
                            return Err(backend("event bytes or prefix differ").into());
                        }
                        if !retained && !check_only {
                            let payload = if encoded.rows() == 1 {
                                encoded.payload.to_string()
                            } else {
                                let hash = disk
                                    .put(encoded.payload.as_bytes())
                                    .map_err(|e| backend(&e.to_string()))?;
                                crate::blob::BlobReferences::register_published(
                                    self.tx,
                                    &project,
                                    &hash,
                                    encoded.payload.len() as i64,
                                    self.now,
                                )
                                .map_err(|e| backend(&e.to_string()))?;
                                serde_json::to_string(&["orch.event.blob.v1", &hash.to_string()])
                                    .map_err(|_| backend("event reference encoding"))?
                            };
                            self.tx.execute("INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES(?1,?2,?3,?4,?5,?6)",params![project,batch.run,*line as i64,encoded.at,encoded.kind,payload])?;
                            p.events += 1;
                        }
                    }
                    ImportEvent::Gap { first, last } => {
                        let found:Option<i64>=self.tx.compiled_row("SELECT dropped FROM run_event_gaps WHERE project_id=?1 AND run_id=?2 AND after_seq=?3",params![project,batch.run,(first-1) as i64],|r|r.get(0)).optional()?;
                        if retained && found != Some((last - first + 1) as i64)
                            || !retained && found.is_some()
                        {
                            return Err(backend("gap bytes or prefix differ").into());
                        }
                        if !retained && !check_only {
                            self.tx.execute("INSERT INTO run_event_gaps(project_id,run_id,after_seq,dropped) VALUES(?1,?2,?3,?4)",params![project,batch.run,(first-1) as i64,(last-first+1) as i64])?;
                            p.gaps += 1;
                        }
                    }
                }
                if !retained && !check_only {
                    if p.complete || first != p.last + 1 {
                        return Err(backend("event physical prefix is not contiguous").into());
                    }
                    p.items += 1;
                    p.last = last;
                }
            }
            if batch.eof {
                if batch.offset + (batch.items.len() as u64) < p.items {
                    return Err(backend("event source ended before retained prefix").into());
                }
                if !check_only {
                    p.complete = true;
                }
            }
            if !check_only {
                self.tx.execute("INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1) ON CONFLICT(key) DO UPDATE SET value=excluded.value,revision=daemon_config.revision+1 WHERE value!=excluded.value",params![key,serde_json::to_string(&p).map_err(|_|backend("event progress encoding"))?])?;
            }
            if self.tx.total_changes() - before > 1000 {
                return Err(backend("event import exceeded physical transaction bound").into());
            }
            Ok(())
        })();
        self.observed(result)
    }
}

#[cfg(test)]
mod event_import_tests {
    use super::*;
    use crate::data_dir::{DataDir, Holder, LockKind};
    use crate::import::{ImportEvent, ImportEventBatch};

    #[tokio::test]
    async fn authenticated_events_reject_in_place_mutation_after_commit_and_resume_original() {
        use crate::import::preflight::{Options, SystemProbe, prepare};
        use sha2::Digest;
        use std::io::{Seek, SeekFrom, Write};
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let runs = source.join(".orchestry/runs");
        std::fs::create_dir_all(&runs).unwrap();
        let path = runs.join("run_test.jsonl");
        let line = b"{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":null}\n";
        let original = line.repeat(30_000);
        std::fs::write(&path, &original).unwrap();
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "authenticated event test".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        };
        let source_name = source.to_str().unwrap().to_owned();
        storage
            .import_batch(
                caller.clone(),
                ImportBatch {
                    source: source_name.clone(),
                    rows: vec![crate::import::ImportRow {
                        _custody: None,
                        entity: Entity::Config(orch_core::store::ConfigEntry {
                            key: "synthetic".into(),
                            value: "true".into(),
                        }),
                        source_sha256: "a".repeat(64),
                        run: None,
                        task_source: None,
                    }],
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
        let prepared = prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap();
        let mut stream = prepared.open_events(0).unwrap();
        let first = stream.next_batch().unwrap().unwrap();
        assert_eq!(first.items.len(), 64);
        storage
            .import_events(caller.clone(), first, false)
            .await
            .unwrap()
            .result
            .unwrap();
        let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.seek(SeekFrom::Start((20_000 * line.len()) as u64))
            .unwrap();
        file.write_all(b"{\"timestamp\":\"opaque\",\"type\":\"done\",\"data\":true}\n")
            .unwrap();
        file.sync_all().unwrap();
        let mut refused = false;
        loop {
            match stream.next_batch() {
                Err(_) => {
                    refused = true;
                    break;
                }
                Ok(None) => break,
                Ok(Some(batch)) => {
                    storage
                        .import_events(caller.clone(), batch, false)
                        .await
                        .unwrap()
                        .result
                        .unwrap();
                }
            }
        }
        assert!(refused);
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        let (count, last, wrong): (i64,i64,i64) = conn.query_row("SELECT count(*),max(seq),sum(json_extract(payload,'$.data') IS NOT NULL) FROM run_events", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert!((64..20_001).contains(&count));
        assert_eq!(last, count);
        assert_eq!(wrong, 0);
        let progress: String = conn
            .query_row(
                "SELECT value FROM daemon_config WHERE key LIKE 'import-events:%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let progress: serde_json::Value = serde_json::from_str(&progress).unwrap();
        assert_eq!(progress["items"], count);
        assert_eq!(progress["last"], count);
        assert_eq!(progress["complete"], false);
        drop(conn);
        std::fs::write(path, &original).unwrap();
        drop(stream);
        drop(prepared);
        let prepared = prepare(source, Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap();
        storage
            .check_import_events(caller.clone(), source_name, prepared.event_inventory())
            .await
            .unwrap()
            .result
            .unwrap();
        for check_only in [true, false] {
            let mut stream = prepared.open_events(0).unwrap();
            while let Some(batch) = stream.next_batch().unwrap() {
                storage
                    .import_events(caller.clone(), batch, check_only)
                    .await
                    .unwrap()
                    .result
                    .unwrap();
            }
        }
        storage.close().await.unwrap();
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        let (count, last): (i64, i64) = conn
            .query_row("SELECT count(*),max(seq) FROM run_events", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!((count, last), (30_000, 30_000));
        let progress: String = conn
            .query_row(
                "SELECT value FROM daemon_config WHERE key LIKE 'import-events:%'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let progress: serde_json::Value = serde_json::from_str(&progress).unwrap();
        assert_eq!(progress["items"], 30_000);
        assert_eq!(progress["last"], 30_000);
        assert_eq!(progress["complete"], true);
        assert_eq!(
            progress["hash"],
            format!("{:x}", sha2::Sha256::digest(&original))
        );
    }

    #[tokio::test]
    async fn event_import_charges_blob_registration_rows_and_rolls_back_checkpoint_failure() {
        let root = tempfile::tempdir().unwrap();
        let data = Arc::new(
            DataDir::acquire(
                &root.path().join("data"),
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "event import proof".into(),
                },
            )
            .unwrap(),
        );
        let counts = Arc::new(Mutex::new(Vec::new()));
        let observed = counts.clone();
        let mut last = 0;
        let options = StorageOptions {
            writer_commit_probe: Some(Box::new(move |tx| {
                let next = tx.total_changes();
                observed.lock().unwrap().push(next - last);
                last = next;
                None
            })),
            ..StorageOptions::default()
        };
        let storage = SqliteStorage::open(data.clone(), options).unwrap();
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        };
        storage
            .import_batch(
                caller.clone(),
                ImportBatch {
                    source: "/synthetic".into(),
                    rows: vec![crate::import::ImportRow {
                        _custody: None,
                        entity: Entity::Config(orch_core::store::ConfigEntry {
                            key: "synthetic".into(),
                            value: "true".into(),
                        }),
                        source_sha256: "a".repeat(64),
                        run: None,
                        task_source: None,
                    }],
                },
            )
            .await
            .unwrap()
            .result
            .unwrap();
        let items = (1..=64)
            .map(|line| ImportEvent::Event {
                line,
                value: orch_domain::RunEvent {
                    timestamp: "opaque".into(),
                    event_type: orch_domain::RunEventType::AgentOutput,
                    data: serde_json::json!("é".repeat(40000)),
                },
            })
            .collect();
        storage
            .import_events(
                caller.clone(),
                ImportEventBatch {
                    source: "/synthetic".into(),
                    run: "run_test".into(),
                    sha256: "b".repeat(64),
                    offset: 0,
                    items,
                    eof: false,
                },
                false,
            )
            .await
            .unwrap()
            .result
            .unwrap();
        assert_eq!(*counts.lock().unwrap().last().unwrap(), 129);
        storage.close().await.unwrap();
        let connection = rusqlite::Connection::open(data.database_path()).unwrap();
        connection.execute_batch("CREATE TRIGGER fail_event_checkpoint BEFORE UPDATE ON daemon_config WHEN NEW.key LIKE 'import-events:%' BEGIN SELECT RAISE(ABORT,'synthetic checkpoint fault'); END;").unwrap();
        drop(connection);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let attempt = storage
            .import_events(
                caller,
                ImportEventBatch {
                    source: "/synthetic".into(),
                    run: "run_test".into(),
                    sha256: "b".repeat(64),
                    offset: 64,
                    items: vec![ImportEvent::Gap {
                        first: 65,
                        last: 70,
                    }],
                    eof: true,
                },
                false,
            )
            .await
            .unwrap();
        assert_eq!(attempt.outcome, crate::sqlite::WriteOutcome::RolledBack);
        assert!(attempt.result.is_err());
        storage.close().await.unwrap();
        let connection = rusqlite::Connection::open(data.database_path()).unwrap();
        assert_eq!(
            connection
                .query_row("SELECT count(*) FROM run_event_gaps", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            connection
                .query_row("SELECT count(*) FROM run_events", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            64
        );
        assert_eq!(
            connection
                .query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct AttachmentProgress {
    source: String,
    task: String,
    name: String,
    hash: String,
    bytes: u64,
}
fn attachment_key(project: &str, task: &str, name: &str) -> store::Result<String> {
    serde_json::to_string(&(project, task, name))
        .map(|key| format!("import-attachments:{key}"))
        .map_err(|_| backend("attachment progress key encoding failed"))
}
impl SqliteStorage {
    /// Strict source/reference inventory validation before any new import write.
    pub async fn check_import_attachments(
        &self,
        caller: Caller,
        source: String,
        inventory: crate::import::AttachmentInventory,
    ) -> store::Result<WriteAttempt> {
        let inventory = crate::import::AdmittedAttachmentInventory::build(
            self.owner.shared.memory.budget(),
            inventory.iter(),
        )
        .map_err(catalogue_error)?;
        self.check_import_attachments_with_inventory(caller, source, inventory)
            .await
    }

    /// Selected attachment catalogue with exact task/name byte identity.
    pub async fn check_import_attachments_with_inventory(
        &self,
        caller: Caller,
        source: String,
        inventory: crate::import::AdmittedAttachmentInventory,
    ) -> store::Result<WriteAttempt> {
        if !inventory.uses_budget(self.owner.shared.memory.budget()) {
            return Err(backend("inventory belongs to another import invocation"));
        }

        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                unit.check_attachment_inventory(&source, inventory.as_catalogue())
            }))
            .await
    }
    /// One verified attachment is one retained transaction. T11 publishes the
    /// object before registration and the reference/checkpoint commit together.
    pub async fn import_attachment(
        &self,
        caller: Caller,
        attachment: crate::import::ImportAttachment,
        check_only: bool,
    ) -> store::Result<WriteAttempt> {
        self.owner.shared.require_import_physical()?;
        let shared = self.owner.shared.clone();
        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                let result = unit.apply_attachment(
                    attachment,
                    check_only,
                    &shared.disk,
                    &shared.import_declaration,
                    shared.memory.budget(),
                );
                if result.is_err() {
                    // A refusal or fault: the next attachment starts cold.
                    DeclarationSlot::lock(&shared.import_declaration).witness = None;
                }
                result
            }))
            .await
    }
}
/// What hydrating one stored Task needs while it is read: the detail text and the copy
/// made of it to check and parse, a tree of the detail with the parser's scratch (up to
/// three times the longest text, which is no longer than the detail), the long texts behind
/// it (read as chunks, then assembled), the three text projections of the native row (at
/// most 64 KiB each) and the Task itself.
///
/// The tree is bounded twice and the lesser bound is charged. A tree costs at most 192 bytes
/// per byte of the text it is parsed from (the event path's rate), and at most
/// [`TASK_TREE_BYTES_PER_NODE`] for each of its nodes. A Task comes from one YAML source
/// document, whose nodes are bounded at the source (`Limits::YAML.nodes`, with room for the
/// members the stored form adds), so a detail that is mostly text or white space is not
/// charged as though every byte were a node. A source-based working bound, not a
/// measurement of RSS.
fn hydration_bytes(detail: u64, texts: u64) -> Option<u64> {
    use crate::import::document::Limits;
    use crate::import::event::charge::TREE_BYTES_PER_SOURCE_BYTE;
    let per_byte = detail.checked_mul(TREE_BYTES_PER_SOURCE_BYTE)?;
    let per_node = (Limits::YAML.nodes + TASK_STORED_NODES)
        .checked_mul(TASK_TREE_BYTES_PER_NODE)?
        .checked_add(detail)?;
    detail
        .checked_mul(2)?
        .checked_add(per_byte.min(per_node))?
        .checked_add(detail.checked_mul(3)?)?
        .checked_add(texts.checked_mul(2)?)?
        .checked_add(3 * crate::blob::INLINE_TEXT_MAX_BYTES as u64)?
        .checked_add(std::mem::size_of::<orch_domain::Task>() as u64)
}
/// The most one node of a parsed `serde_json::Value` owns: an object of one member is two
/// nodes and 516 bytes, an allocator block for the text of a scalar is at most 32 more.
const TASK_TREE_BYTES_PER_NODE: u64 = 258 + 38;
/// The members the stored form of a Task has beyond its source's nodes.
const TASK_STORED_NODES: u64 = 1024;

/// The attachment names one Task declares, hydrated once for the consecutive run
/// of that Task's attachments inside one locked import invocation (IN-LOCK FAULT
/// CLASS RULE: the importer may rely on what it wrote and read). The slot lives
/// as long as the locked storage handle, so a restart or resume is always cold.
/// It is valid only for the stored Task revision it was read at, and is dropped
/// on any attachment refusal or fault.
///
/// The retained names are one Task document's declaration, one witness at a
/// time, and are reserved on the invocation's ledger before they are kept; the
/// reservation ends with the witness.
#[derive(Default)]
pub(super) struct DeclarationSlot {
    witness: Option<DeclarationWitness>,
    /// Hydrations and orch-side name visits, for the scaling tests only.
    #[cfg(test)]
    hydrations: u64,
    #[cfg(test)]
    visits: u64,
}
struct DeclarationWitness {
    project: String,
    task: String,
    revision: i64,
    names: Vec<String>,
    _charge: crate::import::memory::Reservation,
}
impl DeclarationSlot {
    fn lock(slot: &Mutex<Self>) -> std::sync::MutexGuard<'_, Self> {
        slot.lock().unwrap_or_else(|poisoned| {
            let mut guard = poisoned.into_inner();
            guard.witness = None;
            guard
        })
    }
}
impl Unit<'_, '_> {
    /// `index` is where the source preflight found the first declaration of
    /// `name`. It is only a claim: the stored Task must list exactly `name`
    /// there, so each attachment costs one comparison, and the Task is hydrated
    /// again only when the run moves to another Task or the stored row changed.
    fn require_declared(
        &self,
        slot: &Mutex<DeclarationSlot>,
        budget: &crate::import::memory::Budget,
        task: &str,
        name: &str,
        index: usize,
    ) -> Result<()> {
        let project = &self.caller().project;
        let revision: i64 = self
            .tx
            .compiled_row(
                "SELECT revision FROM tasks WHERE project_id=?1 AND id=?2",
                params![project, task],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| backend("attachment task missing"))?;
        let mut slot = DeclarationSlot::lock(slot);
        if !slot
            .witness
            .as_ref()
            .is_some_and(|w| w.project == *project && w.task == task && w.revision == revision)
        {
            slot.witness = None;
            // The stored Task is rebuilt from its detail row, the long texts behind it and
            // a tree of the detail. That is admitted before any of it is read, and kept
            // until the hydrated Task is gone, which is after the witness below holds its
            // own, smaller reservation.
            let _hydration = self.admit_hydration(task, budget)?;
            let record = self
                .import_get(store::EntityKind::Task, task)?
                .ok_or_else(|| backend("attachment task missing"))?;
            let Entity::Task(stored) = record.entity else {
                return Err(backend("attachment owner is not a Task").into());
            };
            let names = stored.attachments.unwrap_or_default();
            // The previous witness and its reservation are already gone.
            use crate::import::memory::Mechanism;
            let held = names
                .iter()
                .try_fold(0u64, |total, n| total.checked_add(n.len() as u64))
                .and_then(|text| {
                    let slots = (names.capacity() as u64)
                        .checked_mul(std::mem::size_of::<String>() as u64)?;
                    let own =
                        (project.len() + task.len() + std::mem::size_of::<DeclarationWitness>())
                            as u64;
                    text.checked_add(slots)?.checked_add(own)
                })
                .ok_or_else(|| budget.overflow(Mechanism::Orch))
                .and_then(|bytes| budget.reserve(Mechanism::Orch, bytes))
                // The typed failure is latched in the budget, as for every other
                // storage reservation; the port keeps its bounded message.
                .map_err(|_| backend("SQLite storage operation failed"))?;
            #[cfg(test)]
            {
                slot.hydrations += 1;
                slot.visits += names.len() as u64;
            }
            slot.witness = Some(DeclarationWitness {
                project: project.clone(),
                task: task.to_owned(),
                revision,
                names,
                _charge: held,
            });
        }
        #[cfg(test)]
        {
            slot.visits += 1;
        }
        if slot
            .witness
            .as_ref()
            .and_then(|w| w.names.get(index))
            .is_some_and(|declared| declared == name)
        {
            return Ok(());
        }
        Err(backend("attachment is not declared by its Task").into())
    }
    /// Reserve what hydrating the stored Task `task` needs, from the sizes the detail row
    /// and its object references declare (the schema ties an inline detail's length to
    /// its declared size). A Task that is not there costs nothing: `import_get` reports it.
    fn admit_hydration(
        &self,
        task: &str,
        budget: &crate::import::memory::Budget,
    ) -> Result<crate::import::memory::Reservation> {
        use crate::import::memory::Mechanism;
        let project = &self.caller().project;
        let sizes: Option<(i64, i64)> = self
            .tx
            .compiled_row(
                "SELECT d.detail_bytes,
                        COALESCE((SELECT SUM(r.size) FROM task_blob_refs r
                                  WHERE r.project_id=d.project_id AND r.task_id=d.task_id), 0)
                 FROM task_details d WHERE d.project_id=?1 AND d.task_id=?2",
                params![project, task],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (detail, texts) = sizes.unwrap_or((0, 0));
        let need = u64::try_from(detail)
            .ok()
            .zip(u64::try_from(texts).ok())
            .and_then(|(detail, texts)| hydration_bytes(detail, texts));
        need.ok_or_else(|| budget.overflow(Mechanism::Orch))
            .and_then(|bytes| budget.reserve(Mechanism::Orch, bytes))
            // The typed failure is latched in the budget, as for every other storage
            // reservation; the port keeps its bounded message.
            .map_err(|_| backend("SQLite storage operation failed").into())
    }
    fn check_attachment_inventory(
        &mut self,
        source: &str,
        inventory: &crate::import::AttachmentInventory,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            if !matches!(self.caller().principal, Principal::Owner { .. }) {
                return Err(backend("attachment import requires owner").into());
            }
            let project = &self.caller().project;
            let mut statement = self.tx.compiled_prepare(
                "SELECT key,value FROM daemon_config WHERE substr(key,1,19)='import-attachments:'",
            )?;
            for row in statement.query_map([], |r| {
                Ok((
                    progress_bounds::bounded_column(r, 0, 4096)?,
                    progress_bounds::checkpoint_row(r, 1, source, "attachment")?,
                ))
            })? {
                let (key, value) = row?;
                let p: AttachmentProgress = serde_json::from_str(&value)
                    .map_err(|_| backend("invalid attachment progress"))?;
                // As with event progress, offline destination is bound to one project/source.
                if key != attachment_key(project, &p.task, &p.name)?
                    || p.source != source
                    || inventory.get_key(&(p.task.as_str(), p.name.as_str())) != Some(&p.hash)
                    || p.bytes > crate::blob::MAX_BLOB_BYTES
                {
                    return Err(backend("attachment source/progress changed").into());
                }
                let found: Option<(String,i64,String)> = self.tx.compiled_row("SELECT a.sha256,b.size,b.storage_location FROM task_attachments a JOIN blobs b ON b.project_id=a.project_id AND b.sha256=a.sha256 WHERE a.project_id=?1 AND a.task_id=?2 AND a.name=?3", params![project,p.task,p.name], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
                if found != Some((p.hash, p.bytes as i64, "disk".into())) {
                    return Err(backend("attachment reference or registration changed").into());
                }
            }
            let mut statement = self.tx.compiled_prepare(
                "SELECT task_id,name FROM task_attachments WHERE project_id=?1",
            )?;
            for row in statement.query_map([project], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })? {
                let (task, name) = row?;
                let exists: bool = self.tx.compiled_row(
                    "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",
                    [attachment_key(project, &task, &name)?],
                    |r| r.get(0),
                )?;
                if !exists || !inventory.get_key(&(task.as_str(), name.as_str())).is_some() {
                    return Err(backend("unaccounted attachment reference").into());
                }
            }
            Ok(())
        })();
        self.observed(result)
    }
    fn apply_attachment(
        &mut self,
        input: crate::import::ImportAttachment,
        check_only: bool,
        disk: &crate::blob::DiskBlobStore,
        declaration: &Mutex<DeclarationSlot>,
        budget: &crate::import::memory::Budget,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            use crate::blob::{BlobHash, BlobReferences};
            if !matches!(self.caller().principal, Principal::Owner { .. })
                || !std::path::Path::new(&input.source).is_absolute()
                || input.bytes.len() as u64 > crate::blob::MAX_BLOB_BYTES
                || BlobHash::of(&input.bytes).to_string() != input.sha256
            {
                return Err(backend("invalid verified attachment input").into());
            }
            let project = &self.caller().project;
            let marker: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [format!("import:{project}")],
                    |r| progress_bounds::row(r, 0, &input.source),
                )
                .optional()?;
            let progress = ImportProgress::parse(marker.as_deref(), &input.source)?;
            if !check_only && (marker.is_none() || progress.task.is_some()) {
                return Err(backend("attachment import requires sealed native rows").into());
            }
            let key = attachment_key(project, &input.task, &input.name)?;
            let raw: Option<String> = self
                .tx
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [&key],
                    |r| progress_bounds::checkpoint_row(r, 0, &input.source, "attachment"),
                )
                .optional()?;
            let reference: Option<String> = self.tx.compiled_row("SELECT sha256 FROM task_attachments WHERE project_id=?1 AND task_id=?2 AND name=?3", params![project,input.task,input.name], |r|r.get(0)).optional()?;
            let expected = AttachmentProgress {
                source: input.source,
                task: input.task.clone(),
                name: input.name.clone(),
                hash: input.sha256.clone(),
                bytes: input.bytes.len() as u64,
            };
            if let Some(raw) = raw {
                let prior: AttachmentProgress = serde_json::from_str(&raw)
                    .map_err(|_| backend("invalid attachment checkpoint"))?;
                if prior != expected || reference.as_deref() != Some(&input.sha256) {
                    return Err(backend("attachment prefix differs").into());
                }
                let equal = BlobReferences::new(disk, project)
                    .matches_attachment(self.tx, &input.task, &input.name, &input.bytes)
                    .map_err(|_| backend("attachment object validation failed"))?;
                if !equal {
                    return Err(backend("attachment bytes differ").into());
                }
                return Ok(());
            }
            if reference.is_some() {
                return Err(backend("unaccounted attachment reference").into());
            }
            if check_only {
                return Ok(());
            }
            self.require_declared(
                declaration,
                budget,
                &input.task,
                &input.name,
                input.declaration,
            )?;
            let before = self.tx.total_changes();
            let hash = disk
                .put(&input.bytes)
                .map_err(|_| backend("attachment publication failed"))?;
            BlobReferences::register_published(
                self.tx,
                project,
                &hash,
                input.bytes.len() as i64,
                self.now,
            )
            .map_err(|_| backend("attachment registration failed"))?;
            self.tx.execute(
                "INSERT INTO task_attachments(project_id,task_id,name,sha256) VALUES(?1,?2,?3,?4)",
                params![project, input.task, input.name, input.sha256],
            )?;
            let encoded = serde_json::to_string(&expected)
                .map_err(|_| backend("attachment checkpoint encoding failed"))?;
            self.tx.execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
                params![key, encoded],
            )?;
            if self.tx.total_changes() - before > 1000 {
                return Err(backend("attachment import exceeds mutation bound").into());
            }
            Ok(())
        })();
        self.observed(result)
    }
}

// The completion record is intentionally separate from the unfinished barrier:
// ordinary Task readers refuse the latter by key existence, not by its value.
impl SqliteStorage {
    /// Check the original baseline before holder publication or opening a writer.
    /// The caller retains its read-only ImportGuard throughout this operation.
    pub fn check_import_baseline_at(
        destination: &std::path::Path,
        project: &str,
        source: &str,
        pins: &[crate::import::completion::LegacyPin],
        _scratch: &std::path::Path,
    ) -> store::Result<()> {
        let memory =
            super::super::SqliteMemory::new(crate::import::memory::Budget::new(Default::default()))
                .map_err(|_| backend("cannot inspect locked import snapshot"))?;
        port(
            Self::check_import_baseline_at_with_memory(destination, project, source, pins, &memory)
                .map(drop),
        )
    }
    /// Structured baseline admission using the context retained by the facade.
    /// `true` when the unfinished import already stored a `run_cap` setting, so
    /// that the caller can refuse a source that no longer sets one.
    pub fn check_import_baseline_at_with_memory(
        destination: &std::path::Path,
        project: &str,
        source: &str,
        pins: &[crate::import::completion::LegacyPin],
        memory: &super::super::SqliteMemory,
    ) -> Result<bool> {
        let raw = progress_bounds::raw_limit(source).map_err(|_| {
            memory
                .budget()
                .overflow(crate::import::memory::Mechanism::Orch)
        })?;
        let bytes = raw
            .checked_mul(4)
            .and_then(|n| n.checked_add(16384))
            .ok_or_else(|| {
                memory
                    .budget()
                    .overflow(crate::import::memory::Mechanism::Orch)
            })?;
        let _working = memory
            .budget()
            .reserve(crate::import::memory::Mechanism::Orch, bytes as u64)?;
        let check = || -> Result<bool> {
            use crate::data_dir::confined::{ConfinedDir, ConfinedError, FileAccess};
            let root = ConfinedDir::open(destination)?;
            match root.check_file("orch.db", FileAccess::Untrusted) {
                Ok(()) => (),
                Err(ConfinedError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(false);
                }
                Err(e) => return Err(e.into()),
            }
            let mut snapshot =
                crate::import::completion::ImportSnapshot::open_with_memory(destination, memory)
                    .map_err(|_| match memory.budget().failure() {
                        Some(error) => super::super::SqliteError::Memory(error),
                        None => backend("cannot inspect locked import snapshot").into(),
                    })?;
            let connection = snapshot.connection.transaction()?;
            let table: bool = connection.compiled_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='daemon_config')",[],|r|r.get(0))?;
            if !table {
                return Ok(false);
            }
            let value: Option<String> = connection
                .compiled_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [format!("import:{project}")],
                    |r| progress_bounds::row(r, 0, source),
                )
                .optional()?;
            let Some(value) = value else {
                return Ok(false);
            };
            let progress = ImportProgress::parse(Some(&value), source)?;
            if progress.legacy_files.as_ref().is_none_or(|stored| {
                stored.len() != pins.len()
                    || !stored
                        .iter()
                        .zip(pins)
                        .all(|(old, current)| old.matches_baseline(current))
            }) {
                return Err(backend("legacy baseline changed or missing").into());
            }
            Ok(connection.compiled_row(
                "SELECT EXISTS(SELECT 1 FROM import_manifest WHERE project_id=?1 AND entity='config' AND entity_id='run_cap')",
                [project],
                |r| r.get(0),
            )?)
        };
        let result = check();
        if let Err(error) = &result {
            memory.observe(error);
        }
        result
    }

    pub async fn pin_import_legacy(
        &self,
        caller: Caller,
        source: String,
        pins: Vec<crate::import::completion::LegacyPin>,
    ) -> store::Result<WriteAttempt> {
        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window
                    .as_ref()
                    .map(|window| window.borrow(unit.shared.memory.budget()))
                    .transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

                port(unit.ensure_committable())?;
                let result: Result<()> = (|| {
                    if !matches!(unit.caller().principal, Principal::Owner { .. })
                        || !std::path::Path::new(&source).is_absolute()
                    {
                        return Err(backend("import requires owner and absolute source").into());
                    }
                    let project = &unit.caller().project;
                    if pins.iter().map(|pin| pin.path.as_str()).collect::<Vec<_>>()
                        != crate::import::completion::LEGACY_PATHS
                    {
                        return Err(backend("invalid legacy inventory").into());
                    }
                    for pin in &pins {
                        if let Some(file) = pin.manifest() {
                            file.validate().map_err(backend)?;
                        } else if pin.size != 0 || !pin.sha256.is_empty() {
                            return Err(backend("invalid absent legacy file").into());
                        }
                    }
                    let completed: bool = unit.tx.compiled_row(
                        "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",
                        [crate::import::completion::ImportComplete::key(project)],
                        |r| r.get(0),
                    )?;
                    if completed {
                        return Err(backend("import already complete").into());
                    }
                    let key = format!("import:{project}");
                    let prior: Option<String> = unit
                        .tx
                        .compiled_row(
                            "SELECT value FROM daemon_config WHERE key=?1",
                            [&key],
                            |r| progress_bounds::row(r, 0, &source),
                        )
                        .optional()?;
                    let mut progress = ImportProgress::parse(prior.as_deref(), &source)?;
                    if let Some(existing) = &progress.legacy_files {
                        if existing.len() != pins.len()
                            || !existing
                                .iter()
                                .zip(&pins)
                                .all(|(old, current)| old.matches_baseline(current))
                        {
                            return Err(
                                backend("legacy source changed since original check").into()
                            );
                        }
                    } else {
                        // Older unfinished candidates have no baseline. Do not retroactively
                        // claim they preserved one across interruption.
                        if prior.is_some() {
                            return Err(backend(
                                "unfinished import lacks original legacy baseline",
                            )
                            .into());
                        }
                        progress.legacy_files = Some(pins);
                        unit.tx.execute(
                            "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
                            params![key, progress.encode()?],
                        )?;
                    }
                    Ok(())
                })();
                unit.observed(result)
            }))
            .await
    }

    pub async fn finish_import(
        &self,
        caller: Caller,
        input: crate::import::completion::FinishImport,
    ) -> store::Result<WriteAttempt> {
        let budget = self.owner.shared.memory.budget();
        let inventory =
            crate::import::AdmittedImportInventory::build(budget, input.inventory.iter())
                .map_err(catalogue_error)?;
        let events = crate::import::AdmittedEventInventory::build(budget, input.events.iter())
            .map_err(catalogue_error)?;
        let attachments =
            crate::import::AdmittedAttachmentInventory::build(budget, input.attachments.iter())
                .map_err(catalogue_error)?;
        self.finish_import_with_inventory(
            caller,
            crate::import::completion::AdmittedFinishImport {
                source: input.source,
                inventory,
                state: input.state,
                events,
                attachments,
                directory: input.directory,
                preapproval: input.preapproval,
            },
        )
        .await
    }

    /// No inventory clone allocation in the final transaction. All catalogue
    /// owners and reservations move into the same retained durability attempt.
    pub async fn finish_import_with_inventory(
        &self,
        caller: Caller,
        input: crate::import::completion::AdmittedFinishImport,
    ) -> store::Result<WriteAttempt> {
        let budget = self.owner.shared.memory.budget();
        if !input.inventory.uses_budget(budget)
            || !input.events.uses_budget(budget)
            || !input.attachments.uses_budget(budget)
        {
            return Err(backend("inventory belongs to another import invocation"));
        }

        let crate::import::completion::AdmittedFinishImport {
            source,
            inventory,
            state,
            events,
            attachments,
            directory,
            preapproval,
        } = input;
        self.retained_write(caller,store::Lane::Entities,None).attempt_unit(Box::new(move |unit| {
                let import_window = unit.shared.import_read_window.clone();
                let _import_read = import_window.as_ref().map(|window| window.borrow(unit.shared.memory.budget())).transpose()?;
                if let Some(lease) = &_import_read {
                    lease.check_objects(unit.tx, &unit.caller().project)?;
                }

            let before = unit.tx.total_changes();
            unit.check_import_source(&source,inventory.as_catalogue())?;
            unit.check_event_inventory(&source,events.as_catalogue())?;
            unit.check_attachment_inventory(&source,attachments.as_catalogue())?;
            let progress = unit.state_progress(&source,&state)?;
            let result: Result<()> = (|| {
                if !matches!(unit.caller().principal, Principal::Owner { .. }) || !progress.complete {
                    return Err(backend("completion requires owner and complete state").into());
                }
                if !std::path::Path::new(&source).is_absolute() || source.contains('\0') {
                    return Err(backend("completion requires an absolute source path").into());
                }
                let project = unit.caller().project.clone();
                let key = format!("import:{project}");
                let marker: String = unit.tx.compiled_row("SELECT value FROM daemon_config WHERE key=?1",[&key],|r|progress_bounds::row(r,0,&source))?;
                let unfinished = ImportProgress::parse(Some(&marker),&source)?;
                if unfinished.task.is_some() { return Err(backend("Task still staging").into()); }
                let accounted: bool = unit.tx.compiled_row("SELECT (SELECT count(*) FROM tasks WHERE project_id=?1)=(SELECT count(*) FROM import_manifest WHERE project_id=?1 AND entity='task')",[&project],|r|r.get(0))?;
                if !accounted { return Err(backend("unaccounted Task parents; completion refused").into()); }
                let pins = unfinished.legacy_files.ok_or_else(||backend("missing legacy baseline"))?;
                let count: i64 = unit.tx.compiled_row("SELECT count(*) FROM import_manifest WHERE project_id=?1 AND entity IN ('task','agent','goal','team','run','message','context','config','template')",[&project],|r|r.get(0))?;
                if count != inventory.len() as i64 { return Err(backend("source inventory incomplete").into()); }
                for run in events.keys() {
                    let value: String = unit.tx.compiled_row("SELECT value FROM daemon_config WHERE key=?1",[event_key(&project,run)?],|r|progress_bounds::checkpoint_row(r,0,&source,"event"))?;
                    let event: EventProgress = serde_json::from_str(&value).map_err(|_|backend("invalid event completion"))?;
                    if !event.complete { return Err(backend("event stream incomplete").into()); }
                }
                for (task,name) in attachments.keys() {
                    let present: bool = unit.tx.compiled_row("SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1)",[attachment_key(&project,task,name)?],|r|r.get(0))?;
                    if !present { return Err(backend("attachment incomplete").into()); }
                }
                let files: Vec<_> = pins.iter().filter_map(|pin| pin.manifest()).collect();
                let complete = crate::import::completion::ImportComplete {
                    version:1,project_id:project.clone(),project_dir_dev:directory.0,project_dir_ino:directory.1,
                    completed_at:unit.now,legacy_files:files.iter().map(|file|file.path.clone()).collect(),
                };
                complete.validate(&project,&files).map_err(backend)?;
                for file in &files {
                    unit.tx.execute("INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at) VALUES(?1,'legacy_file_v1',?2,?3,?4)",params![project,file.entity_id().map_err(backend)?,file.sha256,unit.now])?;
                }
                let policy = Entity::Config(store::ConfigEntry {key:"preapproval".into(),value:preapproval.to_string()});
                if let Some(existing) = unit.import_get(EntityKind::Config,"preapproval")? {
                    if existing.entity != policy { unit.update(policy,existing.revision)?; }
                } else { unit.create(policy)?; }
                // Use the same binding as SQLite init. A pre-existing row is a
                // conflict: the importer must never replace it.
                unit.tx.execute(
                    "INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",
                    (crate::sqlite::init::PROJECT_DIRECTORY, &source),
                )?;
                // Backup and restore bind the database to this row. Same shape as
                // SQLite init, named by the imported setting; never replaced.
                let name = match unit.import_get(EntityKind::Config,"project.name")?.map(|row| row.entity) {
                    Some(Entity::Config(row)) => serde_json::from_str::<String>(&row.value).ok(),
                    _ => None,
                }.filter(|name| !name.trim().is_empty()).ok_or_else(|| backend("completion requires a project name"))?;
                unit.tx.execute(
                    "INSERT INTO projects(project_id,id,name,status,created_at,revision) VALUES(?1,?1,?2,'active',?3,1)",
                    params![project, name, unit.now],
                )?;
                unit.tx.execute("INSERT INTO daemon_config(key,value,revision) VALUES(?1,?2,1)",params![crate::import::completion::ImportComplete::key(&project),serde_json::to_string(&complete).map_err(|_|backend("invalid completion"))?])?;
                if unit.tx.execute("DELETE FROM daemon_config WHERE key=?1",[key])? != 1 { return Err(backend("unfinished marker disappeared").into()); }
                super::save_dispatch_off(unit.tx, Some("import"))?;
                if unit.tx.total_changes() - before > 1000 { return Err(backend("completion exceeded physical transaction bound").into()); }
                // Validate the completed transaction, including policy/marker
                // writes and trigger effects, before committing any of them.
                let data = unit.shared.restart_owner.upgrade().ok_or_else(|| backend("import data directory closed"))?;
                crate::import::completion::verify_transaction_with_window(unit.tx,data.root(),&project,unit.shared.memory.budget(),_import_read.as_ref())
                    .map_err(|_| backend("import completion integrity check failed"))?;
                // The marker, unfinished-marker absence and legacy manifests the
                // native passes do not cover, as persisted after the final writes.
                crate::import::completion::verify_records(unit.tx,&project,&complete,&files)
                    .map_err(|_| backend("import completion integrity check failed"))?;
                let bound: bool = unit.tx.compiled_row(
                    "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key=?1 AND value=?2 AND revision=1)",
                    (crate::sqlite::init::PROJECT_DIRECTORY, &source),
                    |row| row.get(0),
                )?;
                if !bound {
                    return Err(backend("import completion project directory check failed").into());
                }
                let registered: bool = unit.tx.compiled_row(
                    "SELECT (SELECT count(*) FROM projects)=1 AND EXISTS(SELECT 1 FROM projects WHERE project_id=?1 AND id=?1 AND name=?2 AND status='active' AND created_at=?3 AND revision=1)",
                    params![project, name, unit.now],
                    |row| row.get(0),
                )?;
                if !registered {
                    return Err(backend("import completion project registration check failed").into());
                }
                // R119: every run this invocation names stands recorded.
                for change in state.changes.iter().filter(|change| change.stated) {
                    unit.check_statement(&state.source.sha256, &change.id)?;
                }
                Ok(())
            })();
            unit.observed(result)
        })).await
    }
}

#[cfg(test)]
mod attachment_declaration_tests {
    use super::*;
    use crate::data_dir::{DataDir, Holder, LockKind};
    use crate::import::preflight::{Options, PreparedImport, SystemProbe, prepare};

    struct Fixture {
        _root: tempfile::TempDir,
        storage: SqliteStorage,
        prepared: Arc<PreparedImport>,
        caller: Caller,
        db: std::path::PathBuf,
    }

    /// One sealed Task per `(id, names)`, each declaring `names` in order and
    /// listing every name as a one-byte file.
    async fn fixture(tasks: &[(&str, Vec<String>)]) -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let orchestry = root.path().join("source/.orchestry");
        std::fs::create_dir_all(orchestry.join("tasks")).unwrap();
        for (id, names) in tasks {
            let mut task = orch_core::test_support::make_task();
            task.id = (*id).into();
            task.created_at = "2025-01-01T00:00:00.000Z".into();
            task.updated_at = task.created_at.clone();
            task.attachments = Some(names.clone());
            std::fs::write(
                orchestry.join(format!("tasks/{id}.yml")),
                serde_yaml_ng::to_string(&task).unwrap(),
            )
            .unwrap();
            let dir = orchestry.join("attachments").join(id);
            std::fs::create_dir_all(&dir).unwrap();
            for name in names {
                std::fs::write(dir.join(name), b"x").unwrap();
            }
        }
        let data_root = root.path().join("data");
        let data = Arc::new(
            DataDir::acquire(
                &data_root,
                &Holder {
                    kind: LockKind::Import,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "attachment declaration test".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        };
        let source = root.path().join("source");
        let prepared = prepare(source.clone(), Options::default(), Arc::new(SystemProbe))
            .await
            .unwrap();
        assert!(!prepared.report.refused(), "{:?}", prepared.report);
        let prepared = Arc::new(prepared);
        for index in 0..prepared.row_count() {
            let input = prepared.clone();
            let row = tokio::task::spawn_blocking(move || input.load_row(index))
                .await
                .unwrap()
                .unwrap();
            if !matches!(row.entity, Entity::Task(_)) {
                storage
                    .import_batch(
                        caller.clone(),
                        ImportBatch {
                            source: source.to_str().unwrap().into(),
                            rows: vec![row],
                        },
                    )
                    .await
                    .unwrap()
                    .result
                    .unwrap();
                continue;
            }
            loop {
                let (attempt, sealed) = storage
                    .stage_import_task(
                        caller.clone(),
                        source.to_str().unwrap().into(),
                        row.clone(),
                        false,
                    )
                    .await
                    .unwrap();
                attempt.result.unwrap();
                if sealed {
                    break;
                }
            }
        }
        let db = data_root.join("orch.db");
        let db = if db.exists() {
            db
        } else {
            std::fs::read_dir(&data_root)
                .unwrap()
                .map(|e| e.unwrap().path().join("orch.db"))
                .find(|p| p.exists())
                .unwrap()
        };
        Fixture {
            _root: root,
            storage,
            prepared,
            caller,
            db,
        }
    }

    impl Fixture {
        async fn load(&self, index: usize) -> crate::import::ImportAttachment {
            let input = self.prepared.clone();
            tokio::task::spawn_blocking(move || input.load_attachment(index))
                .await
                .unwrap()
                .unwrap()
        }
        async fn import(&self, index: usize) -> store::Result<()> {
            let attachment = self.load(index).await;
            self.storage
                .import_attachment(self.caller.clone(), attachment, false)
                .await?
                .result
        }
        fn work(&self) -> (u64, u64) {
            let slot = DeclarationSlot::lock(&self.storage.owner.shared.import_declaration);
            (slot.hydrations, slot.visits)
        }
        fn rows(&self) -> i64 {
            let conn = rusqlite::Connection::open_with_flags(
                &self.db,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .unwrap();
            conn.query_row("SELECT count(*) FROM task_attachments", [], |r| r.get(0))
                .unwrap()
        }
    }

    fn names(count: usize) -> Vec<String> {
        // Declared in reverse of the listing's order, so only a position the
        // source preflight reports, not luck, can match a name.
        (0..count).rev().map(|n| format!("a{n:04}.bin")).collect()
    }

    #[tokio::test]
    async fn declaration_work_is_linear_at_1x_2x_4x_with_ordinary_attachments() {
        let mut measured = Vec::new();
        for count in [32, 64, 128] {
            let fixture = fixture(&[("one", names(count))]).await;
            assert_eq!(fixture.prepared.attachment_count(), count);
            for index in 0..count {
                fixture.import(index).await.unwrap();
            }
            assert_eq!(fixture.rows(), count as i64);
            let (hydrations, visits) = fixture.work();
            // One hydration of the whole declaration for the run, then one
            // comparison per attachment.
            assert_eq!(hydrations, 1, "{count} attachments");
            assert_eq!(visits, 2 * count as u64, "{count} attachments");
            measured.push(visits);
        }
        assert_eq!(measured, [64, 128, 256], "work grows linearly 1x/2x/4x");
    }

    #[tokio::test]
    async fn a_run_moving_to_another_task_hydrates_that_task_once() {
        let fixture = fixture(&[("one", names(8)), ("two", names(8))]).await;
        for index in 0..16 {
            fixture.import(index).await.unwrap();
        }
        assert_eq!(fixture.work(), (2, 2 * (8 + 8)));
    }

    #[tokio::test]
    async fn a_wrong_position_is_refused_cold_and_changes_nothing() {
        let fixture = fixture(&[("one", names(4))]).await;
        let remaining = || {
            fixture
                .storage
                .owner
                .shared
                .memory
                .budget()
                .remaining()
                .unwrap()
        };
        let free = remaining();
        fixture.import(0).await.unwrap();
        // The retained declaration is reserved on the ledger while it is held.
        assert!(remaining() < free);
        let attachment = fixture.load(1).await;
        // A position naming another declared entry, and one past the list.
        for wrong in [attachment.declaration ^ 1, 4, usize::MAX] {
            let attempt = fixture
                .storage
                .import_attachment(
                    fixture.caller.clone(),
                    crate::import::ImportAttachment {
                        source: attachment.source.clone(),
                        task: attachment.task.clone(),
                        name: attachment.name.clone(),
                        sha256: attachment.sha256.clone(),
                        declaration: wrong,
                        bytes: attachment.bytes.clone(),
                        _custody: None,
                    },
                    false,
                )
                .await
                .unwrap();
            assert!(attempt.result.is_err(), "position {wrong}");
            assert_eq!(fixture.rows(), 1);
            // A refusal drops the witness and releases its reservation.
            assert_eq!(remaining(), free);
        }
        // The refusal dropped the witness; the genuine attachment starts cold
        // and still succeeds.
        let before = fixture.work().0;
        fixture.import(1).await.unwrap();
        assert_eq!(fixture.work().0, before + 1);
        assert_eq!(fixture.rows(), 2);
    }

    /// Whether the second attachment imports with exactly `headroom` bytes left on the
    /// ledger. With `warm` the Task's declaration is already held, by the first.
    async fn imports_within(headroom: u64, warm: bool) -> bool {
        use crate::import::memory::Mechanism;
        let fixture = fixture(&[("one", names(2))]).await;
        let budget = fixture.storage.owner.shared.memory.budget().clone();
        if warm {
            fixture.import(0).await.unwrap();
        }
        let held = budget
            .reserve(Mechanism::Orch, budget.remaining().unwrap() - headroom)
            .unwrap();
        let free = budget.remaining().unwrap();
        let outcome = fixture.import(1).await;
        if outcome.is_err() {
            assert_eq!(fixture.rows(), i64::from(warm), "a refusal stores nothing");
            assert_eq!(
                budget.remaining().unwrap(),
                free,
                "a refusal releases everything"
            );
            assert_eq!(fixture.work().0, u64::from(warm), "no hydration happened");
        }
        drop(held);
        outcome.is_ok()
    }

    async fn least_headroom(warm: bool) -> u64 {
        let (mut refused, mut admitted) = (0u64, 1u64 << 20);
        assert!(imports_within(admitted, warm).await);
        while refused + 1 < admitted {
            let middle = refused + (admitted - refused) / 2;
            if imports_within(middle, warm).await {
                admitted = middle;
            } else {
                refused = middle;
            }
        }
        admitted
    }

    #[tokio::test]
    async fn hydrating_a_declared_task_is_admitted_exactly_and_overlaps_the_witness() {
        let (cold, warm) = (least_headroom(false).await, least_headroom(true).await);

        // What the stored rows declare, and what the witness holds once the Task is read.
        let fixture = fixture(&[("one", names(2))]).await;
        let budget = fixture.storage.owner.shared.memory.budget().clone();
        let free = budget.remaining().unwrap();
        fixture.import(0).await.unwrap();
        let witness = free - budget.remaining().unwrap();
        let (detail, texts): (i64, i64) = rusqlite::Connection::open(&fixture.db)
            .unwrap()
            .query_row(
                "SELECT detail_bytes,
                        (SELECT COALESCE(SUM(size), 0) FROM task_blob_refs) FROM task_details",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let need = hydration_bytes(detail as u64, texts as u64).unwrap();

        // The cold import's peak is the declared envelope held beside the witness's own
        // reservation, to the byte; a warm one hydrates nothing and needs only what
        // the attachment itself holds.
        assert!(witness > 0 && need > witness, "{need} {witness}");
        assert_eq!(cold, need + witness);
        assert!(warm < witness, "{warm} {witness}");
    }

    #[test]
    fn the_hydration_envelope_grows_with_the_detail_and_refuses_an_overflow() {
        let base = hydration_bytes(0, 0).unwrap();
        assert_eq!(
            hydration_bytes(1000, 0).unwrap() - base,
            1000 * (2 + crate::import::event::charge::TREE_BYTES_PER_SOURCE_BYTE + 3)
        );
        assert_eq!(hydration_bytes(0, 500).unwrap() - base, 1000);
        assert!(hydration_bytes(u64::MAX, 0).is_none());
        assert!(hydration_bytes(0, u64::MAX).is_none());
    }

    #[test]
    fn the_hydration_tree_is_charged_at_the_nodes_a_source_can_hold_not_at_every_byte() {
        // A detail that the source's own limits admit (4 MiB of expanded YAML text) is far
        // below the 1 GiB default, which a charge of 192 bytes for every byte would not be.
        let detail = 4 * 1024 * 1024;
        let capped = hydration_bytes(detail, 0).unwrap();
        let per_byte = detail * crate::import::event::charge::TREE_BYTES_PER_SOURCE_BYTE;
        assert!(
            per_byte > (1 << 29),
            "the per-byte rate alone is over half the default"
        );
        assert!(capped < (1 << 27), "{capped}");
        // Both bounds cover the tree, so the lesser is charged: the per-byte bound still
        // rules where it is the smaller.
        let nodes = (crate::import::document::Limits::YAML.nodes + TASK_STORED_NODES)
            * TASK_TREE_BYTES_PER_NODE;
        assert_eq!(
            hydration_bytes(detail, 0).unwrap() - hydration_bytes(0, 0).unwrap(),
            detail * 6 + nodes
        );
        // The charge never shrinks as the detail grows.
        let mut last = 0;
        for detail in [0, 1, 1_000, 100_000, 1 << 20, 1 << 22, 1 << 24, 1 << 30] {
            let need = hydration_bytes(detail, 0).unwrap();
            assert!(need >= last, "{detail}: {need} < {last}");
            last = need;
        }
    }

    #[tokio::test]
    async fn a_task_row_changed_since_the_witness_is_hydrated_again() {
        let fixture = fixture(&[("one", names(4))]).await;
        fixture.import(0).await.unwrap();
        assert_eq!(fixture.work().0, 1);
        {
            let conn = rusqlite::Connection::open(&fixture.db).unwrap();
            conn.execute("UPDATE tasks SET revision=revision+1 WHERE id='one'", [])
                .unwrap();
        }
        // Whether strict hydration then accepts the row or refuses it, the
        // stored Task was read again rather than trusted from the witness.
        let _ = fixture.import(1).await;
        assert_eq!(fixture.work().0, 2);
    }
}

#[cfg(test)]
mod import_custody_tests {
    use super::*;
    use crate::import::memory::{Budget, Mechanism};

    #[tokio::test]
    async fn inline_import_checks_real_queued_reads_and_zero_object_refusals() {
        let budget = Budget::new(Default::default());
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let baseline = budget.remaining().unwrap();
        let window = Arc::new(ImportReadWindow::inline_only(&budget));
        assert_eq!(budget.remaining().unwrap(), baseline);
        let (_temp, data) = crate::sqlite::test_data();
        let db = data.database_path();
        let storage = SqliteStorage::open_with_memory(
            Arc::new(data),
            StorageOptions {
                import_read_window: Some(window.clone()),
                ..Default::default()
            },
            memory.clone(),
        )
        .unwrap();
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        };
        let batch = || ImportBatch {
            source: "/synthetic/source".into(),
            rows: vec![crate::import::ImportRow {
                _custody: None,
                entity: Entity::Template(store::TemplateEntry {
                    name: "probe".into(),
                    body: "small".into(),
                }),
                source_sha256: "a".repeat(64),
                task_source: None,
                run: None,
            }],
        };
        {
            let _reader = window.borrow(&budget).unwrap();
            let refused = storage.import_batch(caller.clone(), batch()).await.unwrap();
            assert!(
                refused.result.is_err(),
                "even a no-read witness is exclusive"
            );
        }
        storage
            .import_batch(caller.clone(), batch())
            .await
            .unwrap()
            .result
            .unwrap();
        storage
            .validate_import_batch(caller.clone(), batch())
            .await
            .unwrap()
            .result
            .unwrap();
        let mut oversized = batch();
        if let Entity::Template(t) = &mut oversized.rows[0].entity {
            t.body = "x".repeat(65_537);
        }
        assert!(
            storage
                .import_batch(caller.clone(), oversized)
                .await
                .is_err()
        );
        let conn = rusqlite::Connection::open(db).unwrap();
        // A zero-byte registration still invalidates the no-object proof,
        // including when no physical file exists. Refuse before a codec read.
        conn.execute(
            "INSERT INTO blobs VALUES('p',?1,0,'disk',0,NULL)",
            ["a".repeat(64)],
        )
        .unwrap();
        let refused = storage
            .validate_import_batch(caller.clone(), batch())
            .await
            .unwrap();
        assert!(refused.result.is_err());
        conn.execute("DELETE FROM blobs WHERE project_id='p'", [])
            .unwrap();
        drop(conn);
        storage
            .validate_import_batch(caller, batch())
            .await
            .unwrap()
            .result
            .unwrap();
        let shared = Arc::downgrade(&storage.owner.shared);
        storage.close().await.unwrap();
        drop(storage);
        tokio::time::timeout(Duration::from_secs(10), async {
            while shared.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(window);
        assert_eq!(budget.remaining().unwrap(), baseline);
    }

    #[tokio::test]
    async fn queued_native_import_refuses_a_competing_reader_then_makes_progress() {
        let budget = Budget::new(Default::default());
        let memory = SqliteMemory::new(budget.clone()).unwrap();
        let baseline = budget.remaining().unwrap();
        let window = Arc::new(ImportReadWindow::new(&budget).unwrap());
        let (_temp, data) = crate::sqlite::test_data();
        let storage = SqliteStorage::open_with_memory(
            Arc::new(data),
            StorageOptions {
                import_read_window: Some(window.clone()),
                ..Default::default()
            },
            memory.clone(),
        )
        .unwrap();
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "test".into(),
            },
        };
        let row = || crate::import::ImportRow {
            _custody: None,
            entity: Entity::Run(Box::new(
                serde_json::from_value(serde_json::json!({
                    "id":"run_window", "task_id":"task_missing", "agent_id":"agent_missing",
                    "attempt":0, "status":"succeeded", "started_at":"opaque",
                    "workspace_path":"/never/open", "prompt":""
                }))
                .unwrap(),
            )),
            source_sha256: "a".repeat(64),
            task_source: None,
            run: Some(crate::import::ImportRun {
                number: 1,
                position: 1,
                attempt: None,
                branch: None,
            }),
        };
        let batch = || ImportBatch {
            source: "/synthetic/source".into(),
            rows: vec![row()],
        };
        {
            let _reader = window.borrow(&budget).unwrap();
            let refused = tokio::time::timeout(
                Duration::from_secs(10),
                storage.import_batch(caller.clone(), batch()),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                refused.result.is_err(),
                "queued native codec must not read without an exclusive lease"
            );
        }
        let written = storage.import_batch(caller.clone(), batch()).await.unwrap();
        written.result.unwrap();
        {
            let _reader = window.borrow(&budget).unwrap();
            let refused = storage
                .validate_import_batch(caller.clone(), batch())
                .await
                .unwrap();
            assert!(
                refused.result.is_err(),
                "actual native replay reader must borrow too"
            );
        }
        storage
            .validate_import_batch(caller, batch())
            .await
            .unwrap()
            .result
            .unwrap();
        storage.close().await.unwrap();
        drop(storage);
        drop(window);
        assert_eq!(budget.remaining().unwrap(), baseline);
    }

    #[test]
    fn import_custody_releases_on_each_construction_failure_and_rejects_foreign_ledger() {
        for fail_at in 0..6 {
            let budget = Budget::new(Default::default());
            let memory = SqliteMemory::new(budget.clone()).unwrap();
            let before = budget.remaining().unwrap();
            let charge = Arc::new(budget.reserve(Mechanism::Orch, 1234567).unwrap());
            let weak = Arc::downgrade(&charge);
            let window = Arc::new(ImportReadWindow::new(&budget).unwrap());
            let weak_window = Arc::downgrade(&window);
            let (_temp, data) = crate::sqlite::test_data();
            let result = SqliteStorage::open_with_memory(
                Arc::new(data),
                StorageOptions {
                    import_custody: Some(charge),
                    import_read_window: Some(window),
                    construction_probe: Some(Arc::new(ConstructionProbe {
                        fail_at: Some(fail_at),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                memory,
            );
            assert!(result.is_err(), "spawn {fail_at}");
            assert!(weak.upgrade().is_none(), "spawn {fail_at}");
            assert!(weak_window.upgrade().is_none(), "window on spawn {fail_at}");
            // Context's fixed/log guards have now dropped; heap is intentionally
            // invocation-sticky. Compare against the post-context ledger below.
            let remaining = budget.remaining().unwrap();
            let fresh = SqliteMemory::new(budget.clone()).unwrap();
            assert_eq!(budget.remaining().unwrap(), before);
            drop(fresh);
            assert_eq!(budget.remaining().unwrap(), remaining);
        }
        let budget = Budget::new(Default::default());
        let memory = SqliteMemory::new(budget).unwrap();
        let foreign = Budget::new(Default::default());
        let before = foreign.remaining().unwrap();
        let charge = Arc::new(foreign.reserve(Mechanism::Orch, 17).unwrap());
        let (_temp, data) = crate::sqlite::test_data();
        let result = SqliteStorage::open_with_memory(
            Arc::new(data),
            StorageOptions {
                import_custody: Some(charge),
                ..Default::default()
            },
            memory,
        );
        assert!(matches!(result, Err(SqliteError::InvalidCapacity)));
        assert_eq!(foreign.remaining().unwrap(), before);
        let budget = Budget::new(Default::default());
        let memory = SqliteMemory::new(budget).unwrap();
        let window = Arc::new(ImportReadWindow::new(&foreign).unwrap());
        let (_temp, data) = crate::sqlite::test_data();
        let result = SqliteStorage::open_with_memory(
            Arc::new(data),
            StorageOptions {
                import_read_window: Some(window),
                ..Default::default()
            },
            memory,
        );
        assert!(matches!(result, Err(SqliteError::InvalidCapacity)));
        assert_eq!(foreign.remaining().unwrap(), before);
    }

    // A waiter can disappear while its admitted callback is still executing.
    // Removing Shared's import custody must fail the original-ledger assertion.
    #[tokio::test]
    async fn invocation_codec_survives_abandoned_blocked_worker() {
        for (physical, outcome) in (0..6).map(|case| (case < 3, case % 3)) {
            let budget = Budget::new(Default::default());
            let memory = SqliteMemory::new(budget.clone()).unwrap();
            let baseline = budget.remaining().unwrap();
            let custody = Arc::new(budget.reserve(Mechanism::Orch, 1234567).unwrap());
            let weak = Arc::downgrade(&custody);
            let window = Arc::new(if physical {
                ImportReadWindow::new(&budget).unwrap()
            } else {
                ImportReadWindow::inline_only(&budget)
            });
            let weak_window = Arc::downgrade(&window);
            let (_temp, data) = crate::sqlite::test_data();
            let storage = SqliteStorage::open_with_memory(
                Arc::new(data),
                StorageOptions {
                    import_custody: Some(custody.clone()),
                    import_read_window: Some(window.clone()),
                    ..Default::default()
                },
                memory.clone(),
            )
            .unwrap();
            drop(custody);
            let (entered, arrived) = tokio::sync::oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            let worker = storage.clone();
            let waiter = tokio::spawn(async move {
                worker
                    .retained_write(
                        Caller {
                            project: "synthetic".into(),
                            principal: Principal::Owner {
                                identity: "test".into(),
                            },
                        },
                        store::Lane::Entities,
                        None,
                    )
                    .attempt_unit(Box::new(move |unit| {
                        let window = unit.shared.import_read_window.clone().unwrap();
                        let _lease = window.borrow(unit.shared.memory.budget())?;
                        entered.send(()).unwrap();
                        blocked.recv_timeout(Duration::from_secs(10)).unwrap();
                        match outcome {
                            0 => Ok(()),
                            1 => Err(backend("synthetic callback failure")),
                            _ => panic!("synthetic callback unwind"),
                        }
                    }))
                    .await
            });
            tokio::time::timeout(Duration::from_secs(10), arrived)
                .await
                .unwrap()
                .unwrap();
            // Actual admitted worker holds the exclusive lease even after its
            // async waiter is abandoned. No competing reader may start.
            assert!(window.borrow(&budget).is_err());
            waiter.abort();
            assert!(matches!(waiter.await, Err(error) if error.is_cancelled()));
            let shared = Arc::downgrade(&storage.owner.shared);
            // Move the thread handle out without retaining an Owner, then stop
            // the last storage client while its callback is blocked.
            let thread = storage.owner.thread.lock().unwrap().take().unwrap();
            drop(storage);
            assert!(window.borrow(&budget).is_err());
            drop(window);
            let window_held = weak_window.upgrade().is_some();
            let live = weak.upgrade();
            let charged = live
                .as_ref()
                .is_some_and(|guard| guard.belongs_to(&budget) && guard.bytes() == 1234567);
            drop(live);
            let remaining = budget.remaining().unwrap();
            release.send(()).unwrap();
            tokio::task::spawn_blocking(move || thread.join().unwrap())
                .await
                .unwrap();
            // pending receipt settlement can retain Shared briefly after join.
            // The last holder's strong count reaches zero before Shared's fields
            // drop, so also wait for what they release.
            tokio::time::timeout(Duration::from_secs(10), async {
                while shared.upgrade().is_some()
                    || weak.upgrade().is_some()
                    || weak_window.upgrade().is_some()
                    || budget.remaining().unwrap() != baseline
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("Shared, codec, window or charge still retained after the worker joined");
            assert!(
                charged,
                "codec charge released before blocked worker on outcome {outcome}"
            );
            assert!(
                window_held,
                "physical window released before blocked worker"
            );
            assert!(
                remaining
                    <= baseline
                        - 1234567
                        - if physical {
                            ImportReadWindow::bytes().unwrap()
                        } else {
                            0
                        }
            );
            assert!(weak.upgrade().is_none());
            assert!(weak_window.upgrade().is_none());
            assert_eq!(budget.remaining().unwrap(), baseline);
        }
    }
}
