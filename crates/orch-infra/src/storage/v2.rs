//! File reference for the revisioned storage port ([`orch_core::store`]).
//!
//! It exists so the conformance suite can run on a backend with real files and
//! no SQLite (spec R17). It is not a product backend: nothing opens it outside
//! tests, and the 1.0 stores in this module's parent are not changed by it.
//!
//! One document per project holds every row, event, gap, intent, lease, request key and counter, and
//! is replaced by a rename, so a commit is one atomic step. Writers take one gate,
//! as the port requires. A read loads its own copy of the document, so it keeps
//! one committed state whatever commits next. Surviving a process stop mid-way
//! is required of SQLite only (R17); the rename is only there so a reader never
//! sees half a commit. A document that does not parse is an error, never an
//! empty project: a later write would turn corruption into loss.
//!
//! The daemon's lineage is daemon-wide, so it is one small file at the root, and
//! [`FileStorage::restore_to_lineage`] is the fixture's stand-in for a restore.
//!
//! Cursors are tokens into a table held by the instance: they name the sort key
//! of the last row returned and the project, filter and sort they were issued
//! for, and no snapshot. They do not outlive the instance, and the table is
//! never trimmed.
//!
//! What it does not guarantee, because it is a test reference and not a
//! product backend: it trusts the root it is given (a symlinked document or
//! project directory is followed, and the document is created 0600 in a
//! directory with the process umask); a load reads the whole document with no
//! size cap, and a write rewrites all of it; a document that was removed reads
//! as a project that was never written, so positions and lease epochs start
//! again at 1; the rename is not followed by a directory sync; and a hand-edited
//! document is checked only for a row listed twice, a position past its counter, and a
//! lease past its epoch counter or sharing an agent or a run, not for two task
//! ids with one fold key, two rows at one position, or events of no known run.

mod attention;
mod events;
mod finish;
#[cfg(test)]
mod finish_tests;
mod intents;
mod leases;
mod order;
mod request_keys;
mod retries;
#[cfg(test)]
mod tests;
mod text;

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use orch_core::Error;
use orch_core::store::attention::*;
use orch_core::store::events::{
    AppendResult, EventGap, EventRead, EventWrite, PruneResult, SequencedEvent,
};
use orch_core::store::intents::{FinishOutcome, Intent, IntentPayload, IntentRead, IntentWrite};
use orch_core::store::leases::{
    ClaimOutcome, ClaimedRunOutcome, Lease, LeaseRead, LeaseWrite, NewLease,
};
use orch_core::store::request_keys::{KeyCheck, RequestKeyWrite, RequestScope};
use orch_core::store::retries::{Retry, RetryCursor, RetryPage, RetryRead, RetryWrite};
use orch_core::store::{
    Caller, Cursor, Entity, EntityKind, Filter, Lane, Page, PageRequest, ReadSnapshot, Record,
    Result, Revision, Sort, Storage, StoreError, UnitOfWork, WriteWork,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;

use events::Events;
use intents::Intents;
use leases::{Allocations, By, Leases};
use order::{Key, check_sort, key, matches};
use request_keys::RequestKeys;
use retries::Retries;

const DOCUMENT: &str = "state.json";
const LINEAGE: &str = "lineage";
/// The lineage of a root that no restore has touched.
const FIRST_LINEAGE: &str = "file-lineage-1";

/// Rows of one project, in memory.
#[derive(Clone, Default)]
struct Project {
    rows: BTreeMap<(EntityKind, String), Record>,
    finish_usage: BTreeMap<String, finish::Usage>,
    finish_results: BTreeMap<String, String>,
    finish_totals: finish::Totals,
    /// The last position handed out per family. Never lowered, so a deletion
    /// does not free a position.
    counters: BTreeMap<EntityKind, u64>,
    attention: attention::AttentionRows,
    events: Events,
    intents: Intents,
    leases: Leases,
    allocations: Allocations,
    request_keys: RequestKeys,
    retries: Retries,
}

#[derive(Serialize, Deserialize)]
struct Document {
    #[serde(default)]
    finish_usage: BTreeMap<String, finish::Usage>,
    #[serde(default)]
    finish_results: BTreeMap<String, String>,
    #[serde(default)]
    finish_totals: finish::Totals,
    #[serde(default)]
    attention: attention::AttentionRows,
    counters: BTreeMap<EntityKind, u64>,
    records: Vec<text::StoredRecord>,
    #[serde(default)]
    events: Events,
    #[serde(default)]
    intents: Intents,
    #[serde(default)]
    leases: Leases,
    #[serde(default)]
    allocations: Allocations,
    #[serde(default)]
    request_keys: RequestKeys,
    #[serde(default)]
    retries: Retries,
}

struct Bookmark {
    project: String,
    filter: Filter,
    sort: Sort,
    key: Key,
}

#[derive(Default)]
struct Cursors {
    issued: u64,
    entries: HashMap<String, Bookmark>,
}

/// The file reference: one directory per project below `root`.
pub struct FileStorage {
    root: PathBuf,
    retry_blobs: Option<Arc<text::RetryBlobStore>>,
    retry_admission: orch_core::store::retries::stream::RetryStreamAdmission,
    writer: Arc<AsyncMutex<()>>,
    cursors: Arc<Mutex<Cursors>>,
}

impl FileStorage {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            retry_blobs: None,
            retry_admission: Default::default(),
            writer: Arc::default(),
            cursors: Arc::default(),
        }
    }

    /// The project id is data, never a path: its bytes are written in hex, so
    /// no id can name a parent, a separator or another project's directory.
    fn project_dir(&self, project: &str) -> PathBuf {
        let hex: String = project.bytes().map(|b| format!("{b:02x}")).collect();
        self.root.join(format!("p-{hex}"))
    }

    /// Fixture authority only: stands for a restore, which starts a new lineage,
    /// ends every project's leases and keeps every epoch counter (R77, R138).
    /// It takes the writer gate, so it never interleaves with a commit.
    pub async fn restore_to_lineage(&self, lineage: &str) -> Result<()> {
        let root = self.root.clone();
        let lineage = lineage.to_owned();
        let gate = self.writer.clone().lock_owned().await;
        blocking(move || {
            let _gate = gate;
            let entries = match std::fs::read_dir(&root) {
                Ok(entries) => entries.collect::<std::io::Result<Vec<_>>>(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
                Err(e) => Err(e),
            }
            .map_err(|e| io_error("cannot list", &root, e))?;
            for entry in entries {
                let dir = entry.path();
                if !entry.file_name().to_string_lossy().starts_with("p-") || !dir.is_dir() {
                    continue;
                }
                // Restore has no Caller; attention validates only the scope class.
                let scope = if entry.file_name() == "p-" {
                    ""
                } else {
                    "project"
                };
                let mut project = load(&dir, scope)?;
                if !project.leases.is_empty() {
                    project.leases.end_all();
                    persist(&dir, &project)?;
                }
            }
            write_lineage(&root, &lineage)
        })
        .await
    }
}

fn read_lineage(root: &Path) -> Result<String> {
    let path = root.join(LINEAGE);
    match std::fs::read_to_string(&path) {
        Ok(lineage) => Ok(lineage),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(FIRST_LINEAGE.to_owned()),
        Err(e) => Err(io_error("cannot read", &path, e)),
    }
}

fn write_lineage(root: &Path, lineage: &str) -> Result<()> {
    std::fs::create_dir_all(root).map_err(|e| io_error("cannot create", root, e))?;
    let mut temp =
        tempfile::NamedTempFile::new_in(root).map_err(|e| io_error("cannot write in", root, e))?;
    std::io::Write::write_all(&mut temp, lineage.as_bytes())
        .map_err(|e| io_error("cannot write", temp.path(), e))?;
    let path = root.join(LINEAGE);
    temp.persist(&path)
        .map_err(|e| io_error("cannot replace", &path, e.error))?;
    Ok(())
}

fn io_error(context: &str, path: &Path, source: std::io::Error) -> StoreError {
    StoreError::Backend(Error::Io {
        context: format!("{context} {}", path.display()),
        path: Some(path.to_path_buf()),
        source,
    })
}

fn unparsable(path: &Path, source: serde_json::Error) -> StoreError {
    StoreError::Backend(Error::serde(
        "cannot parse the storage document",
        path,
        source,
    ))
}

fn corrupt(path: &Path, detail: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(Error::other(format!(
        "{} is not a valid storage document: {detail}",
        path.display()
    )))
}

fn load(dir: &Path, scope: &str) -> Result<Project> {
    let path = dir.join(DOCUMENT);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Project::default()),
        Err(e) => return Err(io_error("cannot read", &path, e)),
    };
    let document: Document = serde_json::from_slice(&bytes).map_err(|e| unparsable(&path, e))?;
    let mut project = Project {
        rows: BTreeMap::new(),
        finish_usage: document.finish_usage,
        finish_results: document.finish_results,
        finish_totals: document.finish_totals,
        counters: document.counters,
        attention: document.attention,
        events: document.events,
        intents: document.intents,
        leases: document.leases,
        allocations: document.allocations,
        request_keys: document.request_keys,
        retries: document.retries,
    };
    project.attention.validate(scope)?;
    project
        .intents
        .validate()
        .map_err(|detail| corrupt(&path, detail))?;
    project
        .request_keys
        .validate()
        .map_err(|detail| corrupt(&path, detail))?;
    project
        .leases
        .validate()
        .map_err(|detail| corrupt(&path, detail))?;
    for stored in document.records {
        let record = stored.resolve(dir)?;
        let kind = record.entity.kind();
        let id = record.entity.id().to_owned();
        if record.position > project.counters.get(&kind).copied().unwrap_or(0) {
            return Err(corrupt(&path, format!("{kind:?} {id} is past its counter")));
        }
        if project.rows.insert((kind, id.clone()), record).is_some() {
            return Err(corrupt(&path, format!("{kind:?} {id} appears twice")));
        }
    }
    project
        .allocations
        .validate(&project.rows, &project.leases)
        .map_err(|detail| corrupt(&path, detail))?;
    Ok(project)
}

/// Replaces the document by a rename of a sibling file, which only this process
/// writes and which a failed run leaves behind at most as a stray temp file.
fn persist(dir: &Path, project: &Project) -> Result<()> {
    std::fs::create_dir_all(dir).map_err(|e| io_error("cannot create", dir, e))?;
    let document = Document {
        finish_usage: project.finish_usage.clone(),
        finish_results: project.finish_results.clone(),
        finish_totals: project.finish_totals.clone(),
        counters: project.counters.clone(),
        records: project
            .rows
            .values()
            .map(|row| text::StoredRecord::encode(dir, row))
            .collect::<Result<_>>()?,
        attention: project.attention.clone(),
        events: project.events.clone(),
        intents: project.intents.clone(),
        leases: project.leases.clone(),
        allocations: project.allocations.clone(),
        request_keys: project.request_keys.clone(),
        retries: project.retries.clone(),
    };
    let temp =
        tempfile::NamedTempFile::new_in(dir).map_err(|e| io_error("cannot write in", dir, e))?;
    // `Document` always serializes, so a failure here is the temp file's I/O.
    serde_json::to_writer_pretty(&temp, &document)
        .map_err(|e| io_error("cannot write", temp.path(), e.into()))?;
    temp.as_file()
        .sync_all()
        .map_err(|e| io_error("cannot sync", temp.path(), e))?;
    let path = dir.join(DOCUMENT);
    temp.persist(&path)
        .map_err(|e| io_error("cannot replace", &path, e.error))?;
    Ok(())
}

/// Runs blocking file work off the async threads. A panic in the work (a test
/// assertion in a callback) reaches the caller as that panic.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(_) => Err(StoreError::Backend(Error::other(
            "storage work was cancelled",
        ))),
    }
}

#[async_trait]
impl Storage for FileStorage {
    async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
        let dir = self.project_dir(&caller.project);
        let root = self.root.clone();
        let cursors = self.cursors.clone();
        let retry_blobs = self.retry_blobs.clone();
        let retry_admission = self.retry_admission.clone();
        let session = blocking(move || {
            Ok(Session {
                retry_admission,
                retry_text: text::RetryText {
                    dir: dir.clone(),
                    store: retry_blobs,
                },
                lineage: read_lineage(&root)?,
                project: load(&dir, &caller.project)?,
                caller,
                dirty: false,
                cursors,
            })
        })
        .await?;
        Ok(Box::new(session))
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        _evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> Result<()> {
        self.write(caller, lane, work).await
    }

    async fn write(&self, caller: Caller, _lane: Lane, work: WriteWork) -> Result<()> {
        let dir = self.project_dir(&caller.project);
        let root = self.root.clone();
        let cursors = self.cursors.clone();
        let retry_blobs = self.retry_blobs.clone();
        let retry_admission = self.retry_admission.clone();
        // The guard moves into the blocking work: a caller that stops waiting
        // does not release the gate while the work still runs.
        let gate = self.writer.clone().lock_owned().await;
        blocking(move || {
            let _gate = gate;
            let mut session = Session {
                retry_admission,
                retry_text: text::RetryText {
                    dir: dir.clone(),
                    store: retry_blobs,
                },
                lineage: read_lineage(&root)?,
                project: load(&dir, &caller.project)?,
                caller,
                dirty: false,
                cursors,
            };
            work(&mut session)?;
            if session.dirty {
                persist(&dir, &session.project)?;
            }
            Ok(())
        })
        .await
    }
}

/// One project as of one moment: a read's private snapshot, or a write's working
/// copy, which is dropped unless the work returned `Ok`.
struct Session {
    retry_admission: orch_core::store::retries::stream::RetryStreamAdmission,
    retry_text: text::RetryText,
    caller: Caller,
    /// The daemon's lineage as of this session's start.
    lineage: String,
    project: Project,
    dirty: bool,
    cursors: Arc<Mutex<Cursors>>,
}

impl Session {
    fn row(&self, kind: EntityKind, id: &str) -> Option<Record> {
        self.project.rows.get(&(kind, id.to_owned())).cloned()
    }

    /// The stored row, when `expected` is its revision.
    fn current(&self, kind: EntityKind, id: &str, expected: Revision) -> Result<Record> {
        match self.row(kind, id) {
            Some(row) if row.revision == expected => Ok(row),
            other => Err(StoreError::StaleRevision {
                kind,
                id: id.to_owned(),
                expected,
                actual: other.map(|row| row.revision),
            }),
        }
    }

    fn next_position(&self, kind: EntityKind) -> Result<u64> {
        let last = self.project.counters.get(&kind).copied().unwrap_or(0);
        last.checked_add(1).ok_or(StoreError::CounterExhausted)
    }

    fn put(&mut self, record: Record) -> Record {
        let kind = record.entity.kind();
        let counter = self.project.counters.entry(kind).or_default();
        *counter = (*counter).max(record.position);
        self.project
            .rows
            .insert((kind, record.entity.id().to_owned()), record.clone());
        self.dirty = true;
        record
    }

    fn page(&self, filter: &Filter, request: &PageRequest) -> Result<Page<Record>> {
        request.validate()?;
        check_sort(filter, request.sort)?;
        let after = match &request.cursor {
            Some(cursor) => Some(self.resume(cursor, filter, request.sort)?),
            None => None,
        };
        let mut rows: Vec<(Key, &Record)> = self
            .project
            .rows
            .values()
            .filter(|row| matches(&row.entity, filter))
            .map(|row| (key(row, request.sort, filter), row))
            .collect();
        let total = request.with_count.then_some(rows.len() as u64);
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        let start = after.map_or(0, |after| rows.partition_point(|(k, _)| *k <= after));
        let rest = &rows[start..];
        let shown = &rest[..rest.len().min(request.limit)];
        let next_cursor = match shown.last() {
            Some((last, _)) if rest.len() > shown.len() => {
                Some(self.bookmark(filter, request.sort, last.clone())?)
            }
            _ => None,
        };
        Ok(Page {
            items: shown.iter().map(|(_, row)| (*row).clone()).collect(),
            next_cursor,
            total,
        })
    }

    fn resume(&self, cursor: &Cursor, filter: &Filter, sort: Sort) -> Result<Key> {
        let cursors = self.cursors.lock().unwrap_or_else(PoisonError::into_inner);
        match cursors.entries.get(cursor.as_str()) {
            Some(b)
                if b.project == self.caller.project && b.filter == *filter && b.sort == sort =>
            {
                Ok(b.key.clone())
            }
            _ => Err(StoreError::InvalidCursor),
        }
    }

    fn bookmark(&self, filter: &Filter, sort: Sort, key: Key) -> Result<Cursor> {
        let mut cursors = self.cursors.lock().unwrap_or_else(PoisonError::into_inner);
        cursors.issued = cursors
            .issued
            .checked_add(1)
            .ok_or(StoreError::CounterExhausted)?;
        let token = format!("file-{}", cursors.issued);
        cursors.entries.insert(
            token.clone(),
            Bookmark {
                project: self.caller.project.clone(),
                filter: filter.clone(),
                sort,
                key,
            },
        );
        Cursor::new(token)
    }
}

#[async_trait]
impl ReadSnapshot for Session {
    fn caller(&self) -> &Caller {
        &self.caller
    }
    async fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        Ok(self.row(kind, id))
    }
    async fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        self.page(filter, page)
    }
}

impl UnitOfWork for Session {
    fn caller(&self) -> &Caller {
        &self.caller
    }
    fn get(&self, kind: EntityKind, id: &str) -> Result<Option<Record>> {
        Ok(self.row(kind, id))
    }
    fn list(&self, filter: &Filter, page: &PageRequest) -> Result<Page<Record>> {
        self.page(filter, page)
    }

    fn create(&mut self, entity: Entity) -> Result<Record> {
        let (kind, id) = (entity.kind(), entity.id());
        if self.row(kind, id).is_some() {
            return Err(StoreError::AlreadyExists {
                kind,
                id: id.to_owned(),
            });
        }
        // R117: task ids that differ only in ASCII case are one id. The ids are
        // compared and never rewritten.
        if kind == EntityKind::Task
            && let Some(existing) =
                self.project.rows.values().find(|row| {
                    row.entity.kind() == kind && row.entity.id().eq_ignore_ascii_case(id)
                })
        {
            return Err(StoreError::IdAlias {
                existing: existing.entity.id().to_owned(),
                requested: id.to_owned(),
            });
        }
        entity.validate_storage_input()?;
        if entity.kind() == EntityKind::Context {
            self.caller.validate_context_provenance()?;
        }
        let position = self.next_position(kind)?;
        Ok(self.put(Record {
            entity,
            revision: Revision::ONE,
            position,
        }))
    }

    fn update(&mut self, entity: Entity, expected: Revision) -> Result<Record> {
        let old = self.current(entity.kind(), entity.id(), expected)?;
        if let Entity::Run(run) = &entity {
            self.project.allocations.check_identity(run)?;
        }
        entity.validate_storage_input()?;
        let revision = old.revision.next()?;
        Ok(self.put(Record {
            entity,
            revision,
            position: old.position,
        }))
    }

    fn delete(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<()> {
        self.current(kind, id, expected)?;
        self.project.rows.remove(&(kind, id.to_owned()));
        if kind == EntityKind::Run {
            self.project.allocations.remove(id);
            self.project.finish_usage.remove(id);
        }
        self.dirty = true;
        Ok(())
    }

    fn move_to_end(&mut self, kind: EntityKind, id: &str, expected: Revision) -> Result<Record> {
        let old = self.current(kind, id, expected)?;
        let revision = old.revision.next()?;
        let position = self.next_position(kind)?;
        Ok(self.put(Record {
            revision,
            position,
            ..old
        }))
    }
}

#[async_trait]
impl LeaseRead for Session {
    async fn read_lease(&self, task: &str) -> Result<Option<Lease>> {
        Ok(self.project.leases.by_task(task))
    }
    async fn read_agent_lease(&self, agent: &str) -> Result<Option<Lease>> {
        Ok(self.project.leases.by_agent(agent))
    }
    async fn read_leases(&self) -> Result<Vec<Lease>> {
        Ok(self.project.leases.all())
    }
}

impl LeaseWrite for Session {
    fn allocate_claimed_run(
        &mut self,
        run: orch_domain::Run,
        now_ms: i64,
    ) -> Result<ClaimedRunOutcome> {
        let saved = self.project.clone();
        let was_dirty = self.dirty;
        let result = (|| {
            self.project
                .allocations
                .validate(&self.project.rows, &self.project.leases)
                .map_err(|detail| StoreError::Backend(Error::other(detail)))?;
            let new = NewLease {
                task: run.task_id.clone(),
                agent: run.agent_id.clone(),
                run: run.id.clone(),
            };
            let lease = match self.claim_lease(&new, now_ms)? {
                ClaimOutcome::Held(lease) => return Ok(ClaimedRunOutcome::Held(lease)),
                ClaimOutcome::Granted(lease) => lease,
            };
            self.project.leases.check(
                &self.caller,
                &self.lineage,
                By::Task(&new.task),
                &lease.lineage,
                lease.epoch,
            )?;
            let record = self.create(Entity::Run(Box::new(run.clone())))?;
            self.project.allocations.bind(&run, &lease)?;
            Ok(ClaimedRunOutcome::Granted { lease, record })
        })();
        if result.is_err() {
            self.project = saved;
            self.dirty = was_dirty;
        }
        result
    }
    fn claim_lease(&mut self, new: &NewLease, now_ms: i64) -> Result<ClaimOutcome> {
        let outcome = self.project.leases.claim(&self.lineage, new, now_ms)?;
        self.dirty |= matches!(outcome, ClaimOutcome::Granted(_));
        Ok(outcome)
    }

    fn renew_lease(&mut self, task: &str, lineage: &str, epoch: u64, now_ms: i64) -> Result<Lease> {
        let lease = self.project.leases.renew(
            &self.caller,
            &self.lineage,
            task,
            (lineage, epoch),
            now_ms,
        )?;
        self.dirty = true;
        Ok(lease)
    }

    fn release_lease(&mut self, task: &str, lineage: &str, epoch: u64) -> Result<Lease> {
        let lease =
            self.project
                .leases
                .release(&self.caller, &self.lineage, task, (lineage, epoch))?;
        self.dirty = true;
        Ok(lease)
    }

    fn get_lease(&self, task: &str) -> Result<Option<Lease>> {
        Ok(self.project.leases.by_task(task))
    }
    fn get_agent_lease(&self, agent: &str) -> Result<Option<Lease>> {
        Ok(self.project.leases.by_agent(agent))
    }
    fn list_leases(&self) -> Result<Vec<Lease>> {
        Ok(self.project.leases.all())
    }
}

#[async_trait]
impl EventRead for Session {
    async fn read_events(
        &self,
        run: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<SequencedEvent>> {
        self.project.events.read(run, after_seq, limit)
    }
    async fn read_events_tail(&self, run: &str, count: usize) -> Result<Vec<SequencedEvent>> {
        self.project.events.tail(run, count)
    }
    async fn read_event_gaps(&self, run: &str) -> Result<Vec<EventGap>> {
        Ok(self.project.events.gaps(run))
    }
}

impl EventWrite for Session {
    fn append_events(
        &mut self,
        run: &str,
        lineage: &str,
        epoch: u64,
        batch: &[SequencedEvent],
    ) -> Result<AppendResult> {
        // The fence comes first, so an empty or duplicate batch is refused too.
        self.project
            .leases
            .check(&self.caller, &self.lineage, By::Run(run), lineage, epoch)?;
        let result = self.project.events.append(run, batch)?;
        self.dirty |= result.stored > 0;
        Ok(result)
    }

    fn record_event_gap(&mut self, run: &str, after_seq: u64, dropped: u64) -> Result<()> {
        self.dirty |= self.project.events.gap(run, after_seq, dropped)?;
        Ok(())
    }

    fn prune_events(&mut self, run: &str, max_rows: usize) -> Result<PruneResult> {
        let result = self.project.events.prune(run, max_rows)?;
        self.dirty |= result.deleted > 0;
        Ok(result)
    }
}

#[async_trait]
impl IntentRead for Session {
    async fn read_intent(&self, id: u64) -> Result<Option<Intent>> {
        Ok(self.project.intents.get(id))
    }
    async fn read_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>> {
        self.project.intents.pending(after, limit)
    }
}

impl IntentWrite for Session {
    fn add_intent(&mut self, payload: &IntentPayload, now_ms: i64) -> Result<Intent> {
        payload.validate()?;
        if let Some(run) = payload.run() {
            // The lease of that run as this unit of work sees it, under the
            // current lineage; a task principal must be its holder.
            let lease = self
                .project
                .leases
                .all()
                .into_iter()
                .find(|lease| lease.run == run)
                .ok_or(StoreError::StaleEpoch)?;
            self.project.leases.check(
                &self.caller,
                &self.lineage,
                By::Task(&lease.task),
                &lease.lineage,
                lease.epoch,
            )?;
        }
        let added = self.project.intents.add(payload, now_ms)?;
        self.dirty = true;
        Ok(added)
    }

    fn finish_intent(&mut self, id: u64, now_ms: i64) -> Result<FinishOutcome> {
        let outcome = self.project.intents.finish(id, now_ms)?;
        self.dirty |= outcome == FinishOutcome::Finished;
        Ok(outcome)
    }

    fn delete_finished_intents(&mut self, now_ms: i64, max_rows: usize) -> Result<usize> {
        let deleted = self.project.intents.delete_finished(now_ms, max_rows)?;
        self.dirty |= deleted > 0;
        Ok(deleted)
    }

    fn get_intent(&self, id: u64) -> Result<Option<Intent>> {
        Ok(self.project.intents.get(id))
    }
    fn list_pending_intents(&self, after: u64, limit: usize) -> Result<Vec<Intent>> {
        self.project.intents.pending(after, limit)
    }
}

impl RequestKeyWrite for Session {
    fn check_request_key(
        &self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        now_ms: i64,
    ) -> Result<KeyCheck> {
        scope.check_caller(&self.caller)?;
        self.project
            .request_keys
            .check(scope, op, req_sha256, now_ms)
    }

    fn store_request_key(
        &mut self,
        scope: &RequestScope,
        op: &str,
        req_sha256: &str,
        result: &str,
        now_ms: i64,
    ) -> Result<()> {
        scope.check_caller(&self.caller)?;
        self.project
            .request_keys
            .store(scope, op, req_sha256, result, now_ms)?;
        self.dirty = true;
        Ok(())
    }

    fn delete_expired_request_keys(&mut self, now_ms: i64, max_rows: usize) -> Result<usize> {
        let deleted = self.project.request_keys.delete_expired(now_ms, max_rows)?;
        self.dirty |= deleted > 0;
        Ok(deleted)
    }
}

#[async_trait]
impl RetryRead for Session {
    async fn read_retry(&self, task: &str) -> Result<Option<Retry>> {
        let rows = self.project.retries.clone();
        let text = self.retry_text.clone();
        let task = task.to_owned();
        blocking(move || rows.get(&text, &task)).await
    }
    async fn read_due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>> {
        let rows = self.project.retries.clone();
        let text = self.retry_text.clone();
        blocking(move || rows.due(&text, now_ms, limit)).await
    }
    async fn read_retries(&self, after: Option<&RetryCursor>, limit: usize) -> Result<RetryPage> {
        let rows = self.project.retries.clone();
        let text = self.retry_text.clone();
        let after = after.cloned();
        blocking(move || rows.page(&text, after.as_ref(), limit)).await
    }
}

impl RetryWrite for Session {
    fn put_retry(&mut self, retry: &Retry) -> Result<()> {
        self.project.retries.put(&self.retry_text, retry)?;
        self.dirty = true;
        Ok(())
    }
    fn delete_retry(&mut self, task: &str) -> Result<bool> {
        let existed = self.project.retries.delete(task);
        self.dirty |= existed;
        Ok(existed)
    }
    fn get_retry(&self, task: &str) -> Result<Option<Retry>> {
        self.project.retries.get(&self.retry_text, task)
    }
    fn due_retries(&self, now_ms: i64, limit: usize) -> Result<Vec<Retry>> {
        self.project.retries.due(&self.retry_text, now_ms, limit)
    }
    fn list_retries(&self, after: Option<&RetryCursor>, limit: usize) -> Result<RetryPage> {
        self.project.retries.page(&self.retry_text, after, limit)
    }
}

#[async_trait]
impl AttentionRead for Session {
    async fn read_attention(&self, id: u64) -> Result<Option<Attention>> {
        Ok(self.project.attention.get(id))
    }
    async fn read_attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        self.project
            .attention
            .page(&self.caller.project, filter, after, limit)
    }
}
impl AttentionWrite for Session {
    fn get_attention(&self, id: u64) -> Result<Option<Attention>> {
        Ok(self.project.attention.get(id))
    }
    fn attention_page(
        &self,
        filter: AttentionFilter,
        after: Option<&AttentionCursor>,
        limit: usize,
    ) -> Result<AttentionPage> {
        self.project
            .attention
            .page(&self.caller.project, filter, after, limit)
    }
    fn open_attention(&mut self, facts: &AttentionFacts, at: i64) -> Result<Attention> {
        let (row, written) = self
            .project
            .attention
            .open(&self.caller.project, facts, at)?;
        self.dirty |= written;
        Ok(row)
    }
    fn ack_attention(&mut self, id: u64, expected: Revision, at: i64) -> Result<Attention> {
        let identity = match &self.caller.principal {
            orch_core::store::Principal::Owner { identity }
            | orch_core::store::Principal::Worker { identity }
            | orch_core::store::Principal::Task { identity, .. } => identity,
        };
        let (row, written) = self.project.attention.ack(id, expected, identity, at)?;
        self.dirty |= written;
        Ok(row)
    }
    fn resolve_attention(
        &mut self,
        id: u64,
        expected: Revision,
        reason: ResolutionReason,
        at: i64,
    ) -> Result<Attention> {
        let (row, written) = self.project.attention.resolve(id, expected, reason, at)?;
        self.dirty |= written;
        Ok(row)
    }
    fn expire_attention(&mut self, cutoff: i64, limit: usize) -> Result<usize> {
        let count = self.project.attention.expire(cutoff, limit)?;
        self.dirty |= count > 0;
        Ok(count)
    }
}

#[async_trait]
impl orch_core::store::retries::stream::RetryTextRead for Session {
    async fn read_retry_text(
        &self,
        after: Option<&RetryCursor>,
        limit: usize,
        mut sink: Box<dyn orch_core::store::retries::stream::RetryTextSink>,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> orch_core::store::retries::stream::Result<orch_core::store::retries::stream::RetryTextPage>
    {
        use orch_core::store::retries::stream::*;
        let cancel = cancellation.child_token();
        let _guard = cancel.clone().drop_guard();
        check_cancel(&cancel)?;
        let admission = self.retry_admission.clone();
        let permit = admission.reserve(
            1024usize
                .checked_add(after.map_or(0, |c| c.task.len()))
                .and_then(|n| n.checked_add(self.retry_text.dir.as_os_str().len()))
                .ok_or(RetryStreamError::Resource)?,
        )?;
        let after = after
            .map(|c| {
                Ok::<_, RetryStreamError>(RetryCursor {
                    task: copy_text(&c.task)?,
                    due_at: c.due_at,
                })
            })
            .transpose()?;
        let retries = self.project.retries.clone();
        let text = self.retry_text.clone();
        let worker_cancel = cancel.clone();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            retries.stream_page(
                &text,
                after.as_ref(),
                limit,
                &admission,
                sink.as_mut(),
                &worker_cancel,
            )
        })
        .await
        .map_err(|_| {
            RetryStreamError::Store(StoreError::Backend(Error::other(
                "retry stream worker failed",
            )))
        })?;
        check_cancel(&cancel)?;
        result
    }
}

#[cfg(test)]
mod permanent_input_tests {
    use super::*;
    use orch_core::store::{Principal, StorageExt};
    use orch_core::test_support::make_task;

    #[tokio::test]
    async fn permanent_input_refusal_preserves_operations_and_transaction() {
        let directory = tempfile::tempdir().unwrap();
        let storage = FileStorage::new(directory.path());
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        };
        let mut task = make_task();
        task.created_at = "2026-01-01T00:00:00.000Z".into();
        task.updated_at = task.created_at.clone();
        task.id = "first".into();
        let saved = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let first = unit.create(Entity::Task(Box::new(task.clone())))?;
                task.id = "refused".into();
                task.assignee = Some("secret".repeat(10923));
                assert!(matches!(
                    unit.create(Entity::Task(Box::new(task.clone()))),
                    Err(StoreError::Unrepresentable)
                ));
                task.id = "first".into();
                assert!(matches!(
                    unit.update(Entity::Task(Box::new(task.clone())), first.revision),
                    Err(StoreError::Unrepresentable)
                ));
                assert_eq!(unit.get(EntityKind::Task, "first")?, Some(first.clone()));
                task.id = "second".into();
                task.assignee = None;
                let second = unit.create(Entity::Task(Box::new(task)))?;
                assert_eq!(second.position, first.position + 1);
                Ok(first)
            })
            .await
            .unwrap();
        let snapshot = storage.read(caller.clone()).await.unwrap();
        assert_eq!(
            snapshot.get(EntityKind::Task, "first").await.unwrap(),
            Some(saved.clone())
        );
        assert!(
            snapshot
                .get(EntityKind::Task, "refused")
                .await
                .unwrap()
                .is_none()
        );
        let result: Result<()> = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let Entity::Task(mut task) = saved.entity else {
                    panic!("task expected")
                };
                task.id = "rolled-back".into();
                unit.create(Entity::Task(task.clone()))?;
                task.id = "invalid".into();
                task.updated_at = "private-input".into();
                unit.create(Entity::Task(task))?;
                Ok(())
            })
            .await;
        assert!(matches!(result, Err(StoreError::Unrepresentable)));
        assert!(
            storage
                .read(caller)
                .await
                .unwrap()
                .get(EntityKind::Task, "rolled-back")
                .await
                .unwrap()
                .is_none()
        );
    }
    #[tokio::test]
    async fn backend_fault_is_distinct_from_permanent_input() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("not-a-directory");
        std::fs::write(&root, b"synthetic canary").unwrap();
        let storage = FileStorage::new(&root);
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        };
        let error = match storage.read(caller).await {
            Ok(_) => panic!("file used as storage directory"),
            Err(error) => error,
        };
        assert!(matches!(error, StoreError::Backend(_)));
        assert_eq!(std::fs::read(root).unwrap(), b"synthetic canary");
    }
}

#[cfg(test)]
mod claimed_run_tests {
    use super::*;
    use orch_core::store::{StorageExt, leases::ClaimedRunOutcome};
    use serde_json::{Value, json};

    fn caller() -> Caller {
        Caller {
            project: "p".into(),
            principal: orch_core::store::Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }
    fn run(id: &str) -> orch_domain::Run {
        serde_json::from_value(json!({"id":id,"task_id":"t","agent_id":"a","attempt":10,"status":"running","started_at":"opaque","workspace_path":"synthetic","prompt":""})).unwrap()
    }
    async fn allocate(storage: &FileStorage, run: orch_domain::Run) -> (Lease, Record) {
        match storage
            .transaction(caller(), Lane::Claims, move |u| {
                u.allocate_claimed_run(run, 0)
            })
            .await
            .unwrap()
        {
            ClaimedRunOutcome::Granted { lease, record } => (lease, record),
            ClaimedRunOutcome::Held(_) => panic!("held"),
        }
    }
    async fn release(storage: &FileStorage, lease: &Lease) {
        let lease = lease.clone();
        storage
            .transaction(caller(), Lane::Claims, move |u| {
                u.release_lease(&lease.task, &lease.lineage, lease.epoch)
            })
            .await
            .unwrap();
    }
    fn document(storage: &FileStorage) -> Value {
        serde_json::from_slice(&std::fs::read(storage.project_dir("p").join(DOCUMENT)).unwrap())
            .unwrap()
    }
    fn replace(storage: &FileStorage, value: &Value) {
        std::fs::write(
            storage.project_dir("p").join(DOCUMENT),
            serde_json::to_vec(value).unwrap(),
        )
        .unwrap();
    }
    async fn imported(storage: &FileStorage) {
        storage
            .transaction(caller(), Lane::Claims, |u| {
                for number in 1..=4 {
                    let run = run(&format!("imported-{number}"));
                    u.create(Entity::Run(Box::new(run.clone())))?;
                    let ClaimOutcome::Granted(lease) = u.claim_lease(
                        &NewLease {
                            task: "t".into(),
                            agent: "a".into(),
                            run: run.id,
                        },
                        0,
                    )?
                    else {
                        panic!("held")
                    };
                    u.release_lease("t", &lease.lineage, lease.epoch)?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let mut value = document(storage);
        let mut bindings = serde_json::Map::new();
        for (number, counted, attempt) in [
            (1, true, Some(1)),
            (2, true, Some(2)),
            (3, false, None),
            (4, true, Some(5)),
        ] {
            bindings.insert(format!("imported-{number}"),json!({"task":"t","agent":"a","run_no":number,"counted":counted,"epoch":number,"attempt_no":attempt}));
        }
        value["allocations"] =
            json!({"watermarks":{"t":{"run_no":4,"attempt_no":5}},"bindings":bindings});
        replace(storage, &value);
    }

    #[tokio::test]
    async fn claimed_run_tuple_and_counters_follow_the_grant() {
        let root = tempfile::tempdir().unwrap();
        let storage = FileStorage::new(root.path());
        for field in 0..4 {
            let mut bad = caller();
            bad.principal = orch_core::store::Principal::Task {
                identity: "synthetic".into(),
                task: if field == 0 { "other" } else { "t" }.into(),
                run: if field == 1 { "other" } else { "first" }.into(),
                lineage: if field == 2 { "other" } else { FIRST_LINEAGE }.into(),
                epoch: if field == 3 { 0 } else { 1 },
            };
            storage
                .transaction(bad, Lane::Claims, |u| {
                    assert!(matches!(
                        u.allocate_claimed_run(run("first"), 0),
                        Err(StoreError::StaleEpoch)
                    ));
                    assert!(u.get(EntityKind::Run, "first")?.is_none());
                    assert!(u.get_lease("t")?.is_none());
                    Ok(())
                })
                .await
                .unwrap();
        }
        let (lease, record) = allocate(&storage, run("first")).await;
        assert_eq!(record.entity, Entity::Run(Box::new(run("first"))));
        let value = document(&storage);
        assert_eq!(
            value["allocations"]["bindings"]["first"],
            json!({"task":"t","agent":"a","run_no":1,"counted":true,"epoch":1,"attempt_no":1})
        );
        release(&storage, &lease).await;
        storage
            .transaction(caller(), Lane::Entities, |u| {
                u.delete(EntityKind::Run, "first", Revision::ONE)
            })
            .await
            .unwrap();
        assert_eq!(
            document(&storage)["allocations"]["watermarks"]["t"],
            json!({"run_no":1,"attempt_no":1})
        );
        assert_eq!(document(&storage)["allocations"]["bindings"], json!({}));
        allocate(&storage, run("second")).await;
        assert_eq!(
            document(&storage)["allocations"]["bindings"]["second"]["run_no"],
            2
        );
        let mut other = run("other");
        other.task_id = "other".into();
        other.agent_id = "other".into();
        allocate(&storage, other).await;
        assert_eq!(
            document(&storage)["allocations"]["watermarks"]["other"],
            json!({"run_no":1,"attempt_no":1})
        );
    }

    #[tokio::test]
    async fn claimed_run_bootstrap_seeds_the_counters_from_the_largest_imported_values() {
        for (retained, expected) in [(false, (5, 6)), (true, (11, 13))] {
            let root = tempfile::tempdir().unwrap();
            let storage = FileStorage::new(root.path());
            imported(&storage).await;
            if retained {
                let mut value = document(&storage);
                value["allocations"]["watermarks"]["t"] = json!({"run_no":10,"attempt_no":12});
                replace(&storage, &value);
            }
            let (lease, record) = allocate(&storage, run("next")).await;
            assert_eq!((lease.epoch, record.position), (5, 5));
            assert_eq!(record.entity, Entity::Run(Box::new(run("next"))));
            let value = document(&storage);
            assert_eq!(
                value["allocations"]["bindings"]["next"],
                json!({"task":"t","agent":"a","run_no":expected.0,"counted":true,"epoch":5,"attempt_no":expected.1})
            );
            assert_eq!(
                value["allocations"]["bindings"]["imported-3"]["attempt_no"],
                Value::Null
            );
        }
    }

    #[tokio::test]
    async fn claimed_run_an_exhausted_counter_restores_everything() {
        for kind in ["run_no", "attempt_no"] {
            let root = tempfile::tempdir().unwrap();
            let storage = FileStorage::new(root.path());
            imported(&storage).await;
            let mut value = document(&storage);
            value["allocations"]["watermarks"]["t"][kind] = json!(i64::MAX);
            replace(&storage, &value);
            let before = std::fs::read(storage.project_dir("p").join(DOCUMENT)).unwrap();
            storage
                .transaction(caller(), Lane::Claims, |u| {
                    assert!(matches!(
                        u.allocate_claimed_run(run("refused"), 0),
                        Err(StoreError::CounterExhausted)
                    ));
                    Ok(())
                })
                .await
                .unwrap();
            assert_eq!(
                std::fs::read(storage.project_dir("p").join(DOCUMENT)).unwrap(),
                before
            );
            let original = document(&storage);
            assert_eq!(original, value);
        }
    }

    #[tokio::test]
    async fn claimed_run_damaged_allocation_state_is_refused_and_never_repaired() {
        for damage in 0..13 {
            let root = tempfile::tempdir().unwrap();
            let storage = FileStorage::new(root.path());
            imported(&storage).await;
            let mut value = document(&storage);
            match damage {
                0 => {
                    value["allocations"]["watermarks"] = json!({});
                }
                1 => value["allocations"]["watermarks"]["t"]["run_no"] = json!(-1),
                2 => value["allocations"]["watermarks"]["t"]["run_no"] = json!(3),
                3 => value["allocations"]["watermarks"]["t"]["attempt_no"] = json!(4),
                4 => value["allocations"]["bindings"]["imported-1"]["task"] = json!("other"),
                5 => value["allocations"]["bindings"]["imported-1"]["agent"] = json!("other"),
                6 => {
                    value["allocations"]["bindings"]["ghost"] =
                        value["allocations"]["bindings"]["imported-1"].clone();
                }
                7 => value["allocations"]["bindings"]["imported-2"]["run_no"] = json!(1),
                8 => value["allocations"]["bindings"]["imported-2"]["attempt_no"] = json!(1),
                9 => value["allocations"]["bindings"]["imported-2"]["epoch"] = json!(1),
                10 => value["allocations"]["bindings"]["imported-2"]["counted"] = json!(false),
                11 => {
                    value["allocations"]["bindings"]["imported-3"]
                        .as_object_mut()
                        .unwrap()
                        .remove("attempt_no");
                }
                _ => value["allocations"]["bindings"]["imported-2"]["epoch"] = json!(10),
            }
            replace(&storage, &value);
            let path = storage.project_dir("p").join(DOCUMENT);
            let before = std::fs::read(&path).unwrap();
            let result = storage
                .transaction(caller(), Lane::Claims, |u| {
                    u.allocate_claimed_run(run("refused"), 0)
                })
                .await;
            assert!(
                matches!(result, Err(StoreError::Backend(_))),
                "damage {damage}"
            );
            assert_eq!(std::fs::read(path).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn file_claimed_run_legacy_document_reads_as_unclaimed() {
        let root = tempfile::tempdir().unwrap();
        let storage = FileStorage::new(root.path());
        storage
            .transaction(caller(), Lane::Entities, |u| {
                u.create(Entity::Run(Box::new(run("old"))))
            })
            .await
            .unwrap();
        let mut value = document(&storage);
        value.as_object_mut().unwrap().remove("allocations");
        replace(&storage, &value);
        let storage = FileStorage::new(root.path());
        storage
            .transaction(caller(), Lane::Entities, |u| {
                let mut run = run("old");
                run.agent_id = "other".into();
                u.update(Entity::Run(Box::new(run)), Revision::ONE)
            })
            .await
            .unwrap();
        allocate(&storage, run("first")).await;
        assert_eq!(
            document(&storage)["allocations"]["watermarks"]["t"],
            json!({"run_no":1,"attempt_no":1})
        );
    }

    #[tokio::test]
    async fn file_claimed_run_guard_and_counters_survive_release_and_reopen() {
        let root = tempfile::tempdir().unwrap();
        let storage = FileStorage::new(root.path());
        let (lease, mut record) = allocate(&storage, run("bound")).await;
        for released in [false, true] {
            if released {
                release(&storage, &lease).await;
            }
            let reopened = FileStorage::new(root.path());
            for field in ["task", "agent"] {
                let mut changed = run("bound");
                if field == "task" {
                    changed.task_id = "other".into();
                } else {
                    changed.agent_id = "other".into();
                }
                let expected = record.clone();
                reopened
                    .transaction(caller(), Lane::Entities, move |u| {
                        let error = u
                            .update(Entity::Run(Box::new(changed)), expected.revision)
                            .unwrap_err();
                        assert!(matches!(error, StoreError::Unrepresentable));
                        assert_eq!(error.to_string(), "input cannot be represented by storage");
                        assert_eq!(format!("{error:?}"), "Unrepresentable");
                        assert_eq!(u.get(EntityKind::Run, "bound")?.unwrap(), expected);
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            let revision = record.revision;
            record = reopened
                .transaction(caller(), Lane::Entities, move |u| {
                    u.update(Entity::Run(Box::new(run("bound"))), revision)
                })
                .await
                .unwrap();
        }
        let (next, _) = allocate(&FileStorage::new(root.path()), run("next")).await;
        assert_eq!(next.epoch, 2);
        assert_eq!(
            document(&storage)["allocations"]["watermarks"]["t"],
            json!({"run_no":2,"attempt_no":2})
        );
    }
}
