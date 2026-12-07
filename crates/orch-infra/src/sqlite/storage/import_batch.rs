//! Native import batches. No completion or cutover is exposed by this slice.
use super::*;
use crate::import::ImportBatch;
use orch_core::store::{Principal, UnitOfWork};
use rusqlite::{OptionalExtension, params};

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportProgress {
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
                serde_json::from_str(value).map_err(|_| backend("invalid import progress"))?
            }
            None => Self {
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
        let input = source.clone();
        let attempt = self
            .retained_write(caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                let project = unit.caller().project.clone();
                let key = format!("import:{project}");
                let value: Option<String> = unit
                    .tx
                    .query_row(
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
        });
        Ok((attempt, session))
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
        if session.active.is_some() {
            session.valid = false;
            return Err(backend("Task session already has an unsealed Task"));
        }
        let row = Arc::new(row);
        let (attempt, sealed, plan) = self
            .stage_session_step(session, row.clone(), check_only, None)
            .await?;
        session.active = match plan {
            Some(plan)
                if !check_only
                    && !sealed
                    && attempt.outcome == crate::sqlite::WriteOutcome::Committed
                    && attempt.result.is_ok() =>
            {
                Some(ActiveTask { row, plan })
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
        let Some(active) = session.active.take() else {
            session.valid = false;
            return Err(backend("Task session has no unsealed Task"));
        };
        let (attempt, sealed, plan) = self
            .stage_session_step(session, active.row.clone(), false, Some(active.plan))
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
        let attempt = self
            .retained_write(session.caller.clone(), store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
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
                .query_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [&key],
                    |row| row.get(0),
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
            let manifest: Option<String> = self.tx.query_row("SELECT source_sha256 FROM import_manifest WHERE project_id=?1 AND entity='task' AND entity_id=?2",params![project,task.id],|row| row.get(0)).optional()?;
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
        self.tx.query_row(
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
        self.retained_write(caller, store::Lane::Entities, None)
            .attempt_unit(Box::new(move |unit| {
                unit.check_import_source(source, inventory)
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

    /// Private leaf for the forthcoming intact state-group composition. The
    /// caller retains the offline locks, rechecks the confined source and owns
    /// the Run/Agent/retry/checkpoint work in this same transaction. `reserved`
    /// includes every other physical mutation in that group. No public port or
    /// independently committing recovery operation is introduced here.
    #[allow(
        dead_code,
        reason = "Private Task leaf awaits substantive import state-group composition"
    )]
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
                .query_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [format!("import:{project}")],
                    |r| r.get(0),
                )
                .optional()?;
            let parsed = ImportProgress::parse(progress.as_deref(), source)?;
            if progress.is_none() || parsed.task.is_some() {
                return Err(
                    backend("import Task recovery requires sealed unfinished source").into(),
                );
            }
            let manifest: Option<String> = self.tx.query_row(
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
            let bootstrap: Option<bool> = self.tx.query_row(
                "SELECT coalesce(revision=1 AND position=?3 AND created_by_kind='owner' AND created_by_run_id IS NULL AND landing_state IS ?4,0) FROM tasks WHERE project_id=?1 AND id=?2",
                params![project, original.id, position, landing], |r| r.get(0),
            ).optional()?;
            if bootstrap != Some(true) {
                return Err(backend("import Task recovery bootstrap differs").into());
            }
            let watermark: Option<i64> = self
                .tx
                .query_row(
                    "SELECT value FROM counters WHERE project_id=?1 AND name='position:task'",
                    [project],
                    |r| r.get(0),
                )
                .optional()?;
            let highest: i64 = self.tx.query_row(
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
        source: String,
        inventory: crate::import::ImportInventory,
    ) -> store::Result<()> {
        port(self.ensure_committable())?;
        let result: Result<()> = (|| {
            let project = self.caller().project.clone();
            let expected_key = format!("import:{project}");

            let mut progress = self
                .tx
                .prepare("SELECT key,value FROM daemon_config WHERE key LIKE 'import:%'")?;
            let rows =
                progress.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
            for row in rows {
                let (key, value) = row?;
                let parsed = ImportProgress::parse(Some(&value), &source)?;
                if let Some(stage) = &parsed.task
                    && inventory.get(&(EntityKind::Task, stage.id.clone()))
                        != Some(&(stage.sha256.clone(), Some(stage.position)))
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
            let mut manifest = self.tx.prepare(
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
                    _ => return Err(backend("unsupported retained import family").into()),
                };
                let Some((expected_hash, position)) = inventory.get(&(kind, id.clone())) else {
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
                .query_row(
                    "SELECT value FROM daemon_config WHERE key=?1",
                    [&key],
                    |r| r.get(0),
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
                let previous: Option<String> = self.tx.query_row(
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
                    if hash != row.source_sha256 || native.is_none_or(|r| r.entity != row.entity) {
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
                    let collision: bool = self.tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM runs WHERE project_id=?1 AND position=?2)",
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
                let bootstrap = run
                    .map(|(run, metadata, watermarks)| (run.clone(), metadata.clone(), watermarks));
                self.create(row.entity)?;
                if let Some((run, metadata, watermarks)) = bootstrap {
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
        let highest_position: Option<i64> = self.tx.query_row(
            "SELECT max(position) FROM runs WHERE project_id=?1",
            [project],
            |r| r.get(0),
        )?;
        let position: Option<i64> = self
            .tx
            .query_row(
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
        let (history, highest_run, highest_attempt, highest_epoch): (i64, i64, i64, i64) = self.tx.query_row(
            "SELECT count(run_no),coalesce(max(run_no),0),coalesce(max(attempt_no),0),coalesce(max(epoch),0) FROM runs WHERE project_id=?1 AND task_id_form=?2 AND task_id=?3",
            params![project, form, task], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
        let counter = |kind: &'static str, highest| -> Result<(String, i64)> {
            let name = NativeSql::allocation_key(&run.task_id, kind);
            let value: Option<i64> = self
                .tx
                .query_row(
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
            .query_row(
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
        let matches: bool = self.tx.query_row(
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
