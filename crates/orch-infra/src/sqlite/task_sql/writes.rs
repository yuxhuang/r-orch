//! Private writes on an already authorized and fenced caller's transaction.
//! This leaf grants no authority. Composition must enforce `ensure_committable`
//! and classify every structured result before public conversion (#127).
use super::super::task_format::text::TextError;
use super::*;
use crate::blob::{BlobReferences, ReferenceError};
use orch_core::store::{EntityKind, Principal, StoreError};
use std::sync::Arc;

pub(in crate::sqlite) struct TaskWrite<'a, 'conn> {
    sql: TaskSql<'a, 'conn>,
    principal: &'a Principal,
    poisoned: bool,
}

impl<'a, 'conn> TaskWrite<'a, 'conn> {
    /// Both project and principal come from the authorized, fenced caller, never
    /// from the new task. The surrounding Storage adapter owns that check.
    pub(in crate::sqlite) fn new(sql: TaskSql<'a, 'conn>, principal: &'a Principal) -> Self {
        Self {
            sql,
            principal,
            poisoned: false,
        }
    }

    pub(in crate::sqlite) fn ensure_committable(&self) -> Result<()> {
        self.sql.state.ensure_available()?;
        if self.poisoned || self.sql.tx.is_autocommit() {
            Err(SqliteError::TransactionAborted)
        } else {
            Ok(())
        }
    }

    fn atomic<T>(&mut self, work: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        self.ensure_committable()?;
        self.sql.tx.execute_batch("SAVEPOINT task_entity")?;
        let result = work(self).and_then(|value| {
            self.sql.tx.execute_batch("RELEASE task_entity")?;
            Ok(value)
        });
        match result {
            Ok(value) => Ok(value),
            Err(operation) => match self
                .sql
                .tx
                .execute_batch("ROLLBACK TO task_entity; RELEASE task_entity")
            {
                Ok(()) => Err(operation),
                Err(rollback) => {
                    self.poisoned = true;
                    crate::sqlite::writer::contain::cleanup_failed(operation, rollback)
                }
            },
        }
    }

    fn current(&self, id: &str, expected: Revision) -> Result<(Revision, u64)> {
        self.ensure_committable()?;
        let row = stored(
            id,
            "tasks",
            self.sql
                .tx
                .query_row(
                    "SELECT revision,position FROM tasks WHERE project_id=?1 AND id=?2",
                    params![self.sql.project, id],
                    |r| Ok((r.get::<_, Value>(0)?, r.get::<_, Value>(1)?)),
                )
                .optional(),
        )?;
        let actual = row
            .map(|(revision, position)| {
                let revision =
                    positive(&revision).ok_or_else(|| corrupt(id, "counter", "revision"))?;
                let position =
                    positive(&position).ok_or_else(|| corrupt(id, "counter", "position"))?;
                let revision = serde_json::from_value(revision.into())
                    .map_err(|_| corrupt(id, "counter", "revision"))?;
                Ok::<_, SqliteError>((revision, position))
            })
            .transpose()?;
        match actual {
            Some(row) if row.0 == expected => Ok(row),
            other => Err(StoreError::StaleRevision {
                kind: EntityKind::Task,
                id: id.into(),
                expected,
                actual: other.map(|r| r.0),
            }
            .into()),
        }
    }

    pub(in crate::sqlite) fn create(&mut self, task: Task) -> Result<Record> {
        let result = self.create_inner(task);
        self.sql.observed(result)
    }

    fn create_inner(&mut self, task: Task) -> Result<Record> {
        self.ensure_committable()?;
        let existing = stored(
            &task.id,
            "id",
            self.sql
                .tx
                .query_row(
                    "SELECT id FROM tasks WHERE project_id=?1 AND id=?2 COLLATE NOCASE",
                    params![self.sql.project, task.id],
                    |r| r.get::<_, String>(0),
                )
                .optional(),
        )?;
        if let Some(existing) = existing {
            return Err(if existing == task.id {
                StoreError::AlreadyExists {
                    kind: EntityKind::Task,
                    id: task.id,
                }
            } else {
                StoreError::IdAlias {
                    existing,
                    requested: task.id,
                }
            }
            .into());
        }
        codec::validate(&task).map_err(write_error)?;
        let position = self.next_position(&task.id)?;
        let (kind, run) = match self.principal {
            Principal::Owner { .. } => ("owner", None),
            Principal::Worker { .. } => ("daemon", None),
            Principal::Task { run, .. } => ("agent", Some(run.as_str())),
        };
        let detail = codec::encode(self.sql.disk, &task).map_err(write_error)?;
        self.atomic(|this| {
            let mut values = vec![Value::Text(this.sql.project.into())];
            values.extend(projections(&task).map_err(write_error)?);
            values.extend([Value::Integer(integer(position)?), Value::Text(kind.into()), nullable(run)]);
            this.sql.tx.execute(
                "INSERT INTO tasks(project_id,id,goal_id,title,description,status,priority,assignee_agent_id,attempts,max_attempts,workspace_mode,awaiting_approval,feedback,created_at,updated_at,revision,position,created_by_kind,created_by_run_id,landing_state)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,1,?16,?17,?18,CASE WHEN ?6='done' THEN 'skipped' ELSE NULL END)",
                rusqlite::params_from_iter(values),
            )?;
            this.install(&task, &detail)?;
            this.store_position(position)?;
            Ok(Record { entity: Entity::Task(Box::new(task.clone())), revision: Revision::ONE, position })
        })
    }

    pub(in crate::sqlite) fn update(&mut self, task: Task, expected: Revision) -> Result<Record> {
        let result = self.update_inner(task, expected);
        self.sql.observed(result)
    }

    fn update_inner(&mut self, task: Task, expected: Revision) -> Result<Record> {
        let (_, position) = self.current(&task.id, expected)?;
        let revision = next_revision(expected)?;
        codec::validate(&task).map_err(write_error)?;
        let detail = codec::encode(self.sql.disk, &task).map_err(write_error)?;
        self.atomic(|this| {
            let mut values = vec![Value::Text(this.sql.project.into())];
            values.extend(projections(&task).map_err(write_error)?);
            values.push(Value::Integer(integer(revision.get())?));
            this.sql.tx.execute(
                "UPDATE tasks SET goal_id=?3,title=?4,description=?5,status=?6,priority=?7,assignee_agent_id=?8,attempts=?9,max_attempts=?10,workspace_mode=?11,awaiting_approval=?12,feedback=?13,created_at=?14,updated_at=?15,revision=?16,
                 landing_state=CASE WHEN ?6='done' AND landing_state IS NULL THEN 'skipped' ELSE landing_state END WHERE project_id=?1 AND id=?2",
                rusqlite::params_from_iter(values),
            )?;
            this.install(&task, &detail)?;
            Ok(Record { entity: Entity::Task(Box::new(task.clone())), revision, position })
        })
    }

    /// Offline-import leaf only. The caller validates source provenance, owns
    /// the complete recovery group's transaction and reserves all its other rows
    /// (including the checkpoint) in `reserved`. This never commits a group.
    /// Ordinary CRUD deliberately retains its existing replacement semantics.
    pub(in crate::sqlite) fn recover_import(
        &mut self,
        original: &Task,
        target: &Task,
        expected: Revision,
        reserved: u64,
    ) -> Result<Record> {
        let result = self.recover_import_inner(original, target, expected, reserved);
        self.sql.observed(result)
    }

    fn recover_import_inner(
        &mut self,
        original: &Task,
        target: &Task,
        expected: Revision,
        reserved: u64,
    ) -> Result<Record> {
        if reserved == 0 || reserved > 1000 {
            return Err(SqliteError::Unrepresentable(
                "import Task recovery requires reserved group/checkpoint capacity".into(),
            ));
        }
        let (_, position) = self.current(&original.id, expected)?;
        let current = self.sql.import_strict(&original.id)?;
        if original.id != target.id
            || current
                .as_ref()
                .is_none_or(|row| row.entity != Entity::Task(Box::new(original.clone())))
        {
            return Err(SqliteError::Unrepresentable(
                "import Task differs from verified original".into(),
            ));
        }
        let old = self.sql.detail(&original.id)?;
        let encoded = codec::encode(self.sql.disk, original).map_err(write_error)?;
        if old.inline != encoded.inline
            || old.bytes != encoded.bytes
            || old.sha256 != encoded.sha256
            || old.refs != encoded.refs
        {
            return Err(SqliteError::Unrepresentable(
                "import Task original physical encoding differs".into(),
            ));
        }
        if original == target {
            return current.ok_or_else(|| corrupt(&original.id, "recovered row missing", "tasks"));
        }
        let revision = next_revision(expected)?;
        let new = codec::encode(self.sql.disk, target).map_err(write_error)?;
        let detail_changed =
            old.inline != new.inline || old.bytes != new.bytes || old.sha256 != new.sha256;
        let flatten = |detail: &Detail| -> BTreeMap<(String, u64), Chunk> {
            detail
                .refs
                .iter()
                .flat_map(|(locator, chunks)| {
                    chunks
                        .iter()
                        .map(|chunk| ((locator.clone(), chunk.ordinal), chunk.clone()))
                })
                .collect()
        };
        let old_refs = flatten(&old);
        let new_refs = flatten(&new);
        let removed: Vec<_> = old_refs
            .iter()
            .filter(|(key, chunk)| new_refs.get(*key) != Some(*chunk))
            .collect();
        let added: Vec<_> = new_refs
            .iter()
            .filter(|(key, chunk)| old_refs.get(*key) != Some(*chunk))
            .collect();
        // A hash registration is shared by all occurrences. Register a new or
        // previously unreferenced object once; never rewrite an identical live
        // registration merely because another locator references it.
        let mut registrations = BTreeMap::new();
        for (_, chunk) in &added {
            let hash = chunk
                .sha256
                .parse::<BlobHash>()
                .map_err(|_| corrupt(&target.id, "published hash", "blob_ref"))?;
            let size = integer(chunk.size)?;
            let existing: Option<(i64, String, Option<i64>)> = self.sql.tx.query_row(
                "SELECT size,storage_location,unreferenced_since FROM blobs WHERE project_id=?1 AND sha256=?2",
                params![self.sql.project, chunk.sha256],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).optional()?;
            match existing {
                Some((bytes, location, unused)) if bytes == size && location == "disk" => {
                    if unused.is_some() {
                        registrations.insert(chunk.sha256.clone(), (hash, size));
                    }
                }
                None => {
                    registrations.insert(chunk.sha256.clone(), (hash, size));
                }
                _ => return Err(corrupt(&target.id, "blob registration", "blob_ref")),
            }
        }
        let short = |values: &[String]| -> BTreeSet<String> {
            values
                .iter()
                .filter(|v| v.len() <= INLINE_TEXT_MAX_BYTES)
                .cloned()
                .collect()
        };
        let memberships = [
            (
                "task_dependencies",
                "depends_on_id",
                short(&original.depends_on),
                short(&target.depends_on),
            ),
            (
                "task_labels",
                "label",
                short(&original.labels),
                short(&target.labels),
            ),
            (
                "task_scopes",
                "pattern",
                short(original.scope.as_deref().unwrap_or_default()),
                short(target.scope.as_deref().unwrap_or_default()),
            ),
        ];
        let mutations = 1
            + u64::from(detail_changed)
            + removed.len() as u64
            + added.len() as u64
            + registrations.len() as u64
            + memberships
                .iter()
                .map(|(_, _, a, b)| a.symmetric_difference(b).count() as u64)
                .sum::<u64>();
        if reserved
            .checked_add(mutations)
            .is_none_or(|total| total > 1000)
        {
            // Return the measured conflict to the composing importer/controller
            // before any affected row changes. It must not split the group.
            return Err(SqliteError::Unrepresentable(format!(
                "import Task recovery needs {mutations} physical rows plus {reserved} reserved rows"
            )));
        }
        self.atomic(|this| {
            let before = this.sql.tx.total_changes();
            let mut values = vec![Value::Text(this.sql.project.into())];
            values.extend(projections(target).map_err(write_error)?);
            values.push(Value::Integer(integer(revision.get())?));
            this.sql.tx.execute(
                "UPDATE tasks SET goal_id=?3,title=?4,description=?5,status=?6,priority=?7,assignee_agent_id=?8,attempts=?9,max_attempts=?10,workspace_mode=?11,awaiting_approval=?12,feedback=?13,created_at=?14,updated_at=?15,revision=?16,
                 landing_state=CASE WHEN ?6='done' AND landing_state IS NULL THEN 'skipped' ELSE landing_state END WHERE project_id=?1 AND id=?2",
                rusqlite::params_from_iter(values),
            )?;
            if detail_changed {
                this.sql.tx.execute(
                    "UPDATE task_details SET detail=?3,detail_bytes=?4,detail_sha256=?5 WHERE project_id=?1 AND task_id=?2",
                    params![this.sql.project, target.id, new.inline, integer(new.bytes)?, new.sha256],
                )?;
            }
            for ((locator, ordinal), _) in &removed {
                this.sql.tx.execute(
                    "DELETE FROM task_blob_refs WHERE project_id=?1 AND task_id=?2 AND locator=?3 AND ordinal=?4",
                    params![this.sql.project, target.id, locator, integer(*ordinal)?],
                )?;
            }
            let now = codec::milliseconds(&target.updated_at).map_err(write_error)?;
            for (hash, size) in registrations.values() {
                BlobReferences::register_published(this.sql.tx, this.sql.project, hash, *size, now)
                    .map_err(|error| match error {
                        ReferenceError::Sql(error) => SqliteError::Sql(error),
                        _ => corrupt(&target.id, "blob registration", "blob_ref"),
                    })?;
            }
            for ((locator, _), chunk) in &added {
                this.sql.tx.execute(
                    "INSERT INTO task_blob_refs VALUES(?1,?2,?3,?4,?5,?6)",
                    params![this.sql.project, target.id, locator, integer(chunk.ordinal)?, chunk.sha256, integer(chunk.size)?],
                )?;
            }
            // Table/column identifiers are closed compiled choices above.
            for (table, column, old, new) in &memberships {
                for value in old.difference(new) {
                    this.sql.tx.execute(
                        &format!("DELETE FROM {table} WHERE project_id=?1 AND task_id=?2 AND {column}=?3"),
                        params![this.sql.project, target.id, value],
                    )?;
                }
                for value in new.difference(old) {
                    this.sql.tx.execute(
                        &format!("INSERT INTO {table} VALUES(?1,?2,?3)"),
                        params![this.sql.project, target.id, value],
                    )?;
                }
            }
            let record = this.sql.import_strict(&target.id)?
                .ok_or_else(|| corrupt(&target.id, "recovered row missing", "tasks"))?;
            if record.entity != Entity::Task(Box::new(target.clone()))
                || record.revision != revision || record.position != position
                || this.sql.tx.total_changes() - before != mutations
            {
                return Err(SqliteError::Unrepresentable(
                    "import Task recovery physical change count or target differs".into(),
                ));
            }
            Ok(record)
        })
    }

    /// Ordering only: deliberately does not hydrate or publish any object.
    /// The caller may hydrate the result separately in this same transaction.
    pub(in crate::sqlite) fn move_to_end(
        &mut self,
        id: &str,
        expected: Revision,
    ) -> Result<(Revision, u64)> {
        let result = self.move_inner(id, expected);
        self.sql.observed(result)
    }

    fn move_inner(&mut self, id: &str, expected: Revision) -> Result<(Revision, u64)> {
        self.current(id, expected)?;
        let revision = next_revision(expected)?;
        let position = self.next_position(id)?;
        self.atomic(|this| {
            this.sql.tx.execute(
                "UPDATE tasks SET revision=?3,position=?4 WHERE project_id=?1 AND id=?2",
                params![
                    this.sql.project,
                    id,
                    integer(revision.get())?,
                    integer(position)?
                ],
            )?;
            this.store_position(position)?;
            Ok((revision, position))
        })
    }

    pub(in crate::sqlite) fn delete(&mut self, id: &str, expected: Revision) -> Result<()> {
        let result = self.delete_inner(id, expected);
        self.sql.observed(result)
    }

    fn delete_inner(&mut self, id: &str, expected: Revision) -> Result<()> {
        self.current(id, expected)?;
        self.atomic(|this| {
            for query in [
                "DELETE FROM task_attachments WHERE project_id=?1 AND task_id=?2",
                "DELETE FROM task_blob_refs WHERE project_id=?1 AND task_id=?2",
                "DELETE FROM task_details WHERE project_id=?1 AND task_id=?2",
                "DELETE FROM task_dependencies WHERE project_id=?1 AND task_id=?2",
                "DELETE FROM task_labels WHERE project_id=?1 AND task_id=?2",
                "DELETE FROM task_scopes WHERE project_id=?1 AND task_id=?2",
                "DELETE FROM tasks WHERE project_id=?1 AND id=?2",
            ] {
                this.sql.tx.execute(query, params![this.sql.project, id])?;
            }
            Ok(())
        })
    }

    fn install(&self, task: &Task, detail: &Detail) -> Result<()> {
        let tx = self.sql.tx;
        let project = self.sql.project;
        for query in [
            "DELETE FROM task_details WHERE project_id=?1 AND task_id=?2",
            "DELETE FROM task_blob_refs WHERE project_id=?1 AND task_id=?2",
            "DELETE FROM task_dependencies WHERE project_id=?1 AND task_id=?2",
            "DELETE FROM task_labels WHERE project_id=?1 AND task_id=?2",
            "DELETE FROM task_scopes WHERE project_id=?1 AND task_id=?2",
        ] {
            tx.execute(query, params![project, task.id])?;
        }
        tx.execute(
            "INSERT INTO task_details VALUES(?1,?2,1,?3,?4,?5)",
            params![
                project,
                task.id,
                detail.inline,
                integer(detail.bytes)?,
                detail.sha256
            ],
        )?;
        let now = codec::milliseconds(&task.updated_at).map_err(write_error)?;
        for (locator, chunks) in &detail.refs {
            for chunk in chunks {
                // `publish` obtained both the digest and the checked slice length
                // from the successful put. Never use the source string's length.
                let hash = chunk
                    .sha256
                    .parse::<BlobHash>()
                    .map_err(|_| corrupt(&task.id, "published hash", "blob_ref"))?;
                BlobReferences::register_published(tx, project, &hash, integer(chunk.size)?, now)
                    .map_err(|error| match error {
                    ReferenceError::Sql(error) => SqliteError::Sql(error),
                    _ => corrupt(&task.id, "blob registration", "blob_ref"),
                })?;
                tx.execute(
                    "INSERT INTO task_blob_refs VALUES(?1,?2,?3,?4,?5,?6)",
                    params![
                        project,
                        task.id,
                        locator,
                        integer(chunk.ordinal)?,
                        chunk.sha256,
                        integer(chunk.size)?
                    ],
                )?;
            }
        }
        for (query, values) in [
            (
                "INSERT INTO task_dependencies VALUES(?1,?2,?3)",
                task.depends_on.as_slice(),
            ),
            (
                "INSERT INTO task_labels VALUES(?1,?2,?3)",
                task.labels.as_slice(),
            ),
            (
                "INSERT INTO task_scopes VALUES(?1,?2,?3)",
                task.scope.as_deref().unwrap_or_default(),
            ),
        ] {
            let values: BTreeSet<_> = values
                .iter()
                .filter(|value| value.len() <= INLINE_TEXT_MAX_BYTES)
                .collect();
            for value in values {
                tx.execute(query, params![project, task.id, value])?;
            }
        }
        Ok(())
    }

    fn next_position(&self, id: &str) -> Result<u64> {
        let counter: Option<i64> = self
            .sql
            .tx
            .query_row(
                "SELECT value FROM counters WHERE project_id=?1 AND name='position:task'",
                [self.sql.project],
                |r| r.get(0),
            )
            .optional()?;
        let last = counter.unwrap_or(0);
        if last < 0 {
            return Err(SqliteError::CounterNegative {
                project: self.sql.project.into(),
                name: "position:task",
                value: last,
            });
        }
        let (minimum, maximum): (Option<i64>, Option<i64>) =
            self.sql
                .tx
                .query_row(POSITION_RANGE_SQL, [self.sql.project], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
        if minimum.is_some_and(|value| value <= 0) {
            return Err(corrupt(id, "counter", "position"));
        }
        if maximum.is_some_and(|value| value > last) {
            return Err(if counter.is_none() {
                SqliteError::CounterMissing {
                    project: self.sql.project.into(),
                    name: "position:task",
                }
            } else {
                SqliteError::CounterBehind {
                    project: self.sql.project.into(),
                    name: "position:task",
                    value: last,
                }
            });
        }
        Ok(last.checked_add(1).ok_or(StoreError::CounterExhausted)? as u64)
    }

    fn store_position(&self, position: u64) -> Result<()> {
        self.sql.tx.execute("INSERT INTO counters VALUES(?1,'position:task',?2) ON CONFLICT(project_id,name) DO UPDATE SET value=excluded.value",
            params![self.sql.project,integer(position)?])?;
        Ok(())
    }
}

fn integer(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| StoreError::CounterExhausted.into())
}

fn next_revision(value: Revision) -> Result<Revision> {
    let next = value.next()?;
    integer(next.get())?;
    Ok(next)
}

fn write_error(error: CodecError) -> SqliteError {
    match error {
        CodecError::Text(TextError::Publish(error)) => SqliteError::TaskPublication(error),
        CodecError::Text(TextError::Access(kind)) | CodecError::Access { kind, .. } => {
            SqliteError::TaskAccess(kind)
        }
        CodecError::Unrepresentable(check) => SqliteError::Unrepresentable(check.into()),
        _ => SqliteError::Unrepresentable("task encoding".into()),
    }
}

/// A deterministic native projection ordinal. Table names and SQL are compiled
/// choices; no source-controlled identifier is interpolated into SQL.
struct ImportProjection {
    table: usize,
    values: Vec<Value>,
}

const IMPORT_TABLES: [(&str, &str, &str, &str); 7] = [
    (
        "tasks",
        "project_id,id,goal_id,title,description,status,priority,assignee_agent_id,attempts,max_attempts,workspace_mode,awaiting_approval,feedback,created_at,updated_at,revision,position,created_by_kind,created_by_run_id,landing_state,review,legacy_proof,outputs,accepted_by,accepted_at,accepted_run_id,landed_commit,landed_into,landed_at,landing_attempts,landing_conflict_paths,attention_reason,attention_since",
        "id",
        "id",
    ),
    ("counters", "project_id,name,value", "name", "name"),
    (
        "task_details",
        "project_id,task_id,format,detail,detail_bytes,detail_sha256",
        "task_id",
        "task_id",
    ),
    (
        "task_blob_refs",
        "project_id,task_id,locator,ordinal,sha256,size",
        "task_id",
        "locator COLLATE BINARY,ordinal",
    ),
    (
        "task_dependencies",
        "project_id,task_id,depends_on_id",
        "task_id",
        "depends_on_id COLLATE BINARY",
    ),
    (
        "task_labels",
        "project_id,task_id,label",
        "task_id",
        "label COLLATE BINARY",
    ),
    (
        "task_scopes",
        "project_id,task_id,pattern",
        "task_id",
        "pattern COLLATE BINARY",
    ),
];

/// The lowest and highest stored position of one project. SQLite answers a
/// `MIN` or a `MAX` by one index descent only when it is the sole aggregate of
/// its query, so each is its own scalar subquery of `tasks_by_position`; the two
/// together in one aggregate would read every Task of the project on every write.
pub(in crate::sqlite) const POSITION_RANGE_SQL: &str = "SELECT (SELECT MIN(position) FROM tasks WHERE project_id=?1),(SELECT MAX(position) FROM tasks WHERE project_id=?1)";

/// The position counter and the highest stored position of one project. The
/// maximum is one descent of `tasks_by_position`; a sealed Task is checked once
/// per resume, so a project scan here would make a resume quadratic in Tasks.
pub(in crate::sqlite) const WATERMARK_SQL: &str = "SELECT (SELECT value FROM counters WHERE project_id=?1 AND name='position:task'),(SELECT coalesce(max(position),0) FROM tasks WHERE project_id=?1)";

/// One Task compiled once into its ordered physical rows and the digest of those
/// rows. The locked importer retains it, behind one owner, for every stage of the
/// same immutable source value; nothing outside the staging session can build one.
pub(in crate::sqlite) struct CompiledTaskStage {
    id: String,
    position: u64,
    plan: Vec<ImportProjection>,
    encoding: String,
}

/// Rows of the same value are equal when each column has the same type and bytes.
/// The plan only holds NULL, INTEGER and TEXT scalars, matching the STRICT tables.
fn same_scalar(actual: rusqlite::types::ValueRef<'_>, expected: &Value) -> bool {
    use rusqlite::types::ValueRef;
    match (actual, expected) {
        (ValueRef::Null, Value::Null) => true,
        (ValueRef::Integer(a), Value::Integer(b)) => a == *b,
        (ValueRef::Text(a), Value::Text(b)) => a == b.as_bytes(),
        _ => false,
    }
}

impl TaskWrite<'_, '_> {
    /// One initial-Task stage on the existing fenced transaction. The caller
    /// reserves checkpoint/seal writes, binds provenance, and commits the cursor
    /// with these rows. A false `complete` never permits ordinary hydration.
    ///
    /// `trusted` is the plan this same locked invocation compiled from the same
    /// immutable value and whose committed prefix it has already confirmed from
    /// writer receipts. It is only valid for a continuing write: the committed
    /// prefix is not read again, and the value is not encoded again. Without it
    /// every check below runs cold, so direct callers and every resumed
    /// invocation observe the retained rows from scratch.
    pub(in crate::sqlite) fn stage_import(
        &mut self,
        task: &Task,
        position: u64,
        next: Option<u64>,
        expected_encoding: Option<&str>,
        check_only: bool,
        trusted: Option<Arc<CompiledTaskStage>>,
    ) -> Result<(u64, String, bool, Arc<CompiledTaskStage>)> {
        self.ensure_committable()?;
        if !matches!(self.principal, Principal::Owner { .. }) || position == 0 {
            return Err(SqliteError::Unrepresentable(
                "invalid Task staging owner or rank".into(),
            ));
        }
        if trusted.as_ref().is_some_and(|plan| {
            check_only || next.is_none() || plan.id != task.id || plan.position != position
        }) {
            return Err(SqliteError::Unrepresentable(
                "trusted Task plan does not match this continuing write".into(),
            ));
        }
        let warm = trusted.is_some();
        let sealed_source: bool = !warm && check_only && next.is_none() && self.sql.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM import_manifest WHERE project_id=?1 AND entity='task' AND entity_id=?2)", params![self.sql.project,task.id],|row| row.get(0))?;
        let mut start =
            usize::try_from(next.unwrap_or(0)).map_err(|_| StoreError::CounterExhausted)?;
        if next.is_some() && start < 2 {
            return Err(SqliteError::Unrepresentable(
                "invalid Task staging prefix ordinal".into(),
            ));
        }
        if !warm && !check_only && start > 0 {
            crate::import::work::add(crate::import::work::Counter::ColdTransitions, 1);
        }
        let compiled = match trusted {
            Some(plan) => plan,
            None => {
                // Check already committed object bytes before encode can publish
                // any missing suffix bytes. Re-encoding must not repair a damaged
                // prefix.
                let mut refs = self.sql.tx.prepare(
                    "SELECT sha256,size FROM task_blob_refs WHERE project_id=?1 AND task_id=?2",
                )?;
                let rows = refs.query_map(params![self.sql.project, task.id], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?;
                for row in rows {
                    let (hash, size) = row?;
                    let hash = hash
                        .parse::<BlobHash>()
                        .map_err(|_| corrupt(&task.id, "staged blob hash", "blob_ref"))?;
                    let bytes = self
                        .sql
                        .disk
                        .get(&hash)
                        .map_err(|_| corrupt(&task.id, "staged blob bytes", "blob_ref"))?;
                    if size <= 0 || bytes.len() as i64 != size {
                        return Err(corrupt(&task.id, "staged blob size", "blob_ref"));
                    }
                }
                drop(refs);
                Arc::new(self.compile(task, position, &mut start, sealed_source)?)
            }
        };
        let plan = &compiled.plan;
        let encoding = &compiled.encoding;
        if expected_encoding.is_some_and(|expected| expected != encoding) || start > plan.len() {
            return Err(SqliteError::Unrepresentable(
                "Task staging encoding or ordinal differs".into(),
            ));
        }
        if !warm {
            self.check_cold_prefix(task, plan, start, check_only, sealed_source, position)?;
        } else {
            // A continuing write still refuses attachments that appeared on an
            // unsealed Task: one point lookup, independent of the prefix.
            let attachments: bool = self.sql.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM task_attachments WHERE project_id=?1 AND task_id=?2)",
                params![self.sql.project, task.id],
                |row| row.get(0),
            )?;
            if attachments {
                return Err(SqliteError::Unrepresentable(
                    "unaccounted staged Task attachment".into(),
                ));
            }
        }
        if check_only {
            return Ok((
                start as u64,
                encoding.clone(),
                start == plan.len(),
                compiled,
            ));
        }
        self.atomic(|this| {
            // Reserve the cursor and, if this stage seals, its source manifest.
            // Reserving both unconditionally keeps the admitted bound simple.
            let mut left = 998u64;
            let mut end = start;
            for row in &plan[start..] {
                let cost = if row.table == 3 { 2 } else { 1 };
                if cost > left {
                    break;
                }
                if row.table == 3 {
                    let Value::Text(hash) = &row.values[4] else {
                        unreachable!()
                    };
                    let Value::Integer(size) = row.values[5] else {
                        unreachable!()
                    };
                    let hash = hash
                        .parse::<BlobHash>()
                        .map_err(|_| corrupt(&task.id, "published hash", "blob_ref"))?;
                    BlobReferences::register_published(
                        this.sql.tx,
                        this.sql.project,
                        &hash,
                        size,
                        codec::milliseconds(&task.updated_at).map_err(write_error)?,
                    )
                    .map_err(|error| match error {
                        ReferenceError::Sql(error) => SqliteError::Sql(error),
                        _ => corrupt(&task.id, "blob registration", "blob_ref"),
                    })?;
                }
                let (table, columns, _, _) = IMPORT_TABLES[row.table];
                let marks = (1..=row.values.len())
                    .map(|i| format!("?{i}"))
                    .collect::<Vec<_>>()
                    .join(",");
                let conflict = if row.table == 1 {
                    " ON CONFLICT(project_id,name) DO UPDATE SET value=excluded.value"
                } else {
                    ""
                };
                this.sql.tx.execute(
                    &format!("INSERT INTO {table}({columns}) VALUES({marks}){conflict}"),
                    rusqlite::params_from_iter(&row.values),
                )?;
                left -= cost;
                end += 1;
            }
            let complete = end == plan.len();
            if complete {
                // Compare in place: a sealed Task is hydrated once, not cloned.
                let sealed = matches!(
                    this.sql.import_strict(&task.id)?,
                    Some(Record { entity: Entity::Task(stored), revision, position: stored_position })
                        if *stored == *task && revision == Revision::ONE && stored_position == position
                );
                if !sealed {
                    return Err(corrupt(&task.id, "Task seal differs", "tasks"));
                }
            }
            Ok((end as u64, encoding.clone(), complete, compiled.clone()))
        })
    }

    /// Encode the value once and derive its ordered physical rows. The detail
    /// working set is released before the plan is returned.
    fn compile(
        &self,
        task: &Task,
        position: u64,
        start: &mut usize,
        sealed_source: bool,
    ) -> Result<CompiledTaskStage> {
        codec::validate(task).map_err(write_error)?;
        let detail = codec::encode(self.sql.disk, task).map_err(write_error)?;
        let mut parent = vec![Value::Text(self.sql.project.into())];
        parent.extend(projections(task).map_err(write_error)?);
        parent.extend([
            Value::Integer(1),
            Value::Integer(integer(position)?),
            Value::Text("owner".into()),
            Value::Null,
            nullable((task.status == orch_domain::TaskStatus::Done).then_some("skipped")),
        ]);
        parent.extend((0..13).map(|index| {
            if index == 9 {
                Value::Integer(0)
            } else {
                Value::Null
            }
        }));
        let base = || {
            vec![
                Value::Text(self.sql.project.into()),
                Value::Text(task.id.clone()),
            ]
        };
        let mut plan = vec![
            ImportProjection {
                table: 0,
                values: parent,
            },
            ImportProjection {
                table: 1,
                values: vec![
                    Value::Text(self.sql.project.into()),
                    Value::Text("position:task".into()),
                    Value::Integer(integer(position)?),
                ],
            },
        ];
        let mut values = base();
        values.extend([
            Value::Integer(1),
            nullable(detail.inline.as_deref()),
            Value::Integer(integer(detail.bytes)?),
            Value::Text(detail.sha256.clone()),
        ]);
        plan.push(ImportProjection { table: 2, values });
        for (locator, chunks) in &detail.refs {
            for chunk in chunks {
                let mut values = base();
                values.extend([
                    Value::Text(locator.clone()),
                    Value::Integer(integer(chunk.ordinal)?),
                    Value::Text(chunk.sha256.clone()),
                    Value::Integer(integer(chunk.size)?),
                ]);
                plan.push(ImportProjection { table: 3, values });
            }
        }
        for (table, members) in [
            (4, task.depends_on.as_slice()),
            (5, task.labels.as_slice()),
            (6, task.scope.as_deref().unwrap_or_default()),
        ] {
            for member in members
                .iter()
                .filter(|value| value.len() <= INLINE_TEXT_MAX_BYTES)
                .collect::<BTreeSet<_>>()
            {
                let mut values = base();
                values.push(Value::Text(member.clone()));
                plan.push(ImportProjection { table, values });
            }
        }
        if sealed_source {
            *start = plan.len();
            let (watermark, highest): (i64, i64) =
                self.sql
                    .tx
                    .query_row(WATERMARK_SQL, [self.sql.project], |row| {
                        Ok((row.get(0)?, row.get(1)?))
                    })?;
            if watermark != highest || watermark < integer(position)? {
                return Err(SqliteError::Unrepresentable(
                    "sealed Task position watermark differs".into(),
                ));
            }
            plan[1].values[2] = Value::Integer(watermark);
        }
        // Value's Debug encoding is not a persisted codec. Hash the existing
        // deterministic native detail digest and length-prefixed SQL scalar
        // values, with an explicit version and type discriminator.
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"orch Task staging native v1");
        for row in &plan {
            hash.update((row.table as u64).to_be_bytes());
            for value in &row.values {
                match value {
                    Value::Null => hash.update([0]),
                    Value::Integer(value) => {
                        hash.update([1]);
                        hash.update(value.to_be_bytes());
                    }
                    Value::Text(value) => {
                        hash.update([2]);
                        hash.update((value.len() as u64).to_be_bytes());
                        hash.update(value.as_bytes());
                    }
                    _ => {
                        return Err(SqliteError::Unrepresentable(
                            "unexpected Task staging scalar".into(),
                        ));
                    }
                }
            }
        }
        crate::import::work::add(
            crate::import::work::Counter::PlanRowsEncoded,
            plan.len() as u64,
        );
        Ok(CompiledTaskStage {
            id: task.id.clone(),
            position,
            plan,
            encoding: format!("{:x}", hash.finalize()),
        })
    }

    /// Read the retained Task rows back, in both directions, against the plan.
    /// This is the cold observation: first use in an invocation, every resume and
    /// every direct caller. Rows stream against the plan; nothing is collected.
    fn check_cold_prefix(
        &self,
        task: &Task,
        plan: &[ImportProjection],
        start: usize,
        check_only: bool,
        sealed_source: bool,
        position: u64,
    ) -> Result<()> {
        // Exact tables, including the absent suffix, are checked in both
        // directions. This rejects extra rows as well as missing/changed rows.
        let mismatch =
            || SqliteError::Unrepresentable("Task staging prefix or absent suffix differs".into());
        for (table, (name, columns, key, order)) in IMPORT_TABLES.iter().enumerate() {
            if table == 1 && start == 0 {
                continue;
            }
            let id = if table == 1 {
                "position:task"
            } else {
                task.id.as_str()
            };
            let mut statement = self.sql.tx.prepare(&format!(
                "SELECT {columns} FROM {name} WHERE project_id=?1 AND {key}=?2 ORDER BY {order}"
            ))?;
            let count = columns.split(',').count();
            let mut rows = statement.query(params![self.sql.project, id])?;
            let mut expected = plan[..start].iter().filter(|row| row.table == table);
            let mut visited = 0u64;
            let verdict = loop {
                match (rows.next()?, expected.next()) {
                    (None, None) => break Ok(()),
                    (Some(actual), Some(want)) => {
                        visited += 1;
                        if want.values.len() != count
                            || (0..count).any(|i| {
                                actual
                                    .get_ref(i)
                                    .map(|value| !same_scalar(value, &want.values[i]))
                                    .unwrap_or(true)
                            })
                        {
                            break Err(mismatch());
                        }
                    }
                    _ => break Err(mismatch()),
                }
            };
            crate::import::work::add(crate::import::work::Counter::StageRowsRevisited, visited);
            verdict?;
        }
        let attachments: bool = self.sql.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM task_attachments WHERE project_id=?1 AND task_id=?2)",
            params![self.sql.project, task.id],
            |row| row.get(0),
        )?;
        if attachments && !sealed_source {
            return Err(SqliteError::Unrepresentable(
                "unaccounted staged Task attachment".into(),
            ));
        }
        if start == 0 {
            let alias: bool = self.sql.tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM tasks WHERE project_id=?1 AND id=?2 COLLATE NOCASE)",
                params![self.sql.project, task.id],
                |row| row.get(0),
            )?;
            let next_position = self.next_position(&task.id)?;
            if alias
                || (!check_only && next_position != position)
                || (check_only && next_position > position)
            {
                return Err(SqliteError::Unrepresentable(
                    "unaccounted Task parent, alias or source position".into(),
                ));
            }
        }
        // Every prefix ref has the exact required registration. Source bytes
        // were already checked before publication.
        for row in plan[..start].iter().filter(|row| row.table == 3) {
            let (Value::Text(hash), Value::Integer(size)) = (&row.values[4], &row.values[5]) else {
                unreachable!()
            };
            let registration: Option<(i64, String, Option<i64>)> = self
                .sql
                .tx
                .query_row(
                    "SELECT size,storage_location,unreferenced_since FROM blobs WHERE project_id=?1 AND sha256=?2",
                    params![self.sql.project, hash],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()?;
            if registration != Some((*size, "disk".into(), None)) {
                return Err(corrupt(&task.id, "staged blob registration", "blob_ref"));
            }
        }
        Ok(())
    }
}
